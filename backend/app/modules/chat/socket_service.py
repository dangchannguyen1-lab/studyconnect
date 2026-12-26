from collections import OrderedDict
from datetime import datetime, timezone
import logging
import threading
import time
from typing import Any
from urllib.parse import urlparse
import uuid

import anyio
from fastapi.concurrency import run_in_threadpool
import jwt
from psycopg_pool import ConnectionPool
import socketio
from socketio.exceptions import ConnectionRefusedError

from app.config.db import get_db_pool
from app.config.env import settings
from app.exceptions import AppError
from app.modules.auth import service as auth_service
from app.modules.chat import service as chat_service
from app.modules.chat.schemas import (
    DeleteMessageInput,
    ListMessagesInput,
    MAX_MESSAGE_CONTENT_LENGTH,
    SendMessageInput,
)

logger = logging.getLogger(__name__)

# [SRS/FR-CHAT] Bộ nhớ đệm LRU có khóa đa luồng (nguồn sự thật là PostgreSQL)
MAX_ROOMS_IN_MEMORY = 200
MAX_HISTORY_PER_ROOM = 50
MAX_SENDER_LENGTH = 100
MAX_CONTENT_LENGTH = MAX_MESSAGE_CONTENT_LENGTH
MAX_FILE_URL_LENGTH = 2048
MAX_TIMESTAMP_LENGTH = 64
MIN_VALID_SIGNAL_MESSAGE_LEN = 5
CHAT_SIGNAL_COOLDOWN_SECONDS = 5.0
MAX_SIGNAL_TRACKED_MEMBERS = 1000

_state_lock = threading.Lock()
_room_messages: OrderedDict[str, list[dict[str, object]]] = OrderedDict()
_room_user_sids: dict[tuple[str, str], set[str]] = {}
_sid_room_users: dict[str, set[tuple[str, str]]] = {}
# Giữ lại _last_chat_signal_state chỉ để tương thích test_contributions.py (luồng chat dùng DB)
_last_chat_signal_state: OrderedDict[tuple[str, str], tuple[float, str]] = OrderedDict()

_cors_origins = settings.get_cors_origins()
sio = socketio.AsyncServer(
    async_mode="asgi",
    cors_allowed_origins="*" if "*" in _cors_origins else _cors_origins,
    cors_credentials=("*" not in _cors_origins),
)


def _room_key(room_id: str) -> str:
    """Thêm tiền tố nội bộ để roomId không bao giờ đụng với sid của socket."""
    return f"chat:{room_id}"


def _now_iso_utc() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _normalize_uuid(value: object) -> str:
    """Chuẩn hóa UUID về dạng chuỗi chữ thường chuẩn RFC 4122; trả rỗng nếu không hợp lệ."""
    if isinstance(value, uuid.UUID):
        return str(value)
    if not isinstance(value, str):
        return ""
    cleaned = value.strip()
    if not cleaned:
        return ""
    try:
        return str(uuid.UUID(cleaned))
    except ValueError:
        return ""


def _extract_room_id(payload: object) -> str:
    if isinstance(payload, str):
        return _normalize_uuid(payload)
    if isinstance(payload, dict):
        return _normalize_uuid(payload.get("roomId") or payload.get("groupId"))
    return ""


def _extract_message_id(payload: object) -> str:
    if isinstance(payload, dict):
        return _normalize_uuid(payload.get("messageId") or payload.get("message_id"))
    return ""


def _is_safe_http_url(url: str) -> bool:
    """Chặn các URL nguy hiểm như javascript:alert(1) bằng cách chỉ nhận http/https."""
    if len(url) > MAX_FILE_URL_LENGTH:
        return False
    parsed = urlparse(url)
    return parsed.scheme in {"http", "https"} and bool(parsed.netloc)


def _resolve_db_pool() -> ConnectionPool | None:
    """Lấy DB pool hiện hành (ưu tiên dependency_overrides khi test, tránh circular import)."""
    from app.main import fastapi_app

    override = fastapi_app.dependency_overrides.get(get_db_pool)
    if callable(override):
        try:
            return override()
        except TypeError:
            return override(None)
    return getattr(fastapi_app.state, "db_pool", None)


def _extract_bearer_token(environ: dict[str, object], auth: object) -> str:
    raw_token: object = None
    if isinstance(auth, dict):
        raw_token = (
            auth.get("token")
            or auth.get("accessToken")
            or auth.get("authorization")
        )
    if not raw_token and isinstance(environ, dict):
        raw_token = environ.get("HTTP_AUTHORIZATION")
    if not isinstance(raw_token, str):
        return ""
    cleaned = raw_token.strip()
    if cleaned.lower().startswith("bearer "):
        return cleaned[7:].strip()
    return cleaned


def _verify_socket_user(token: str) -> dict[str, Any]:
    """[NFR-SEC-02] Fail-closed: giải mã JWT và xác minh tài khoản đang Active trong DB."""
    if not token:
        raise AppError(401, "UNAUTHORIZED", "Thiếu hoặc sai định dạng token xác thực.")
    pool = _resolve_db_pool()
    if pool is None:
        raise AppError(503, "DATABASE_UNAVAILABLE", "Cơ sở dữ liệu hiện không khả dụng.")
    try:
        decoded = jwt.decode(
            token,
            settings.jwt_secret_key,
            algorithms=[settings.jwt_algorithm],
            options={"require": ["exp", "sub"]},
        )
    except jwt.ExpiredSignatureError as error:
        raise AppError(401, "TOKEN_EXPIRED", "Phiên đăng nhập đã hết hạn.") from error
    except jwt.PyJWTError as error:
        raise AppError(401, "INVALID_TOKEN", "Token xác thực không hợp lệ.") from error

    user_id = _normalize_uuid(decoded.get("sub"))
    if not user_id:
        raise AppError(401, "INVALID_TOKEN", "Token xác thực không hợp lệ.")
    return auth_service.get_active_user_by_id(pool, user_id)


def _check_active_group_access(room_id: str, user_id: str) -> bool:
    """[OPEN-05] Fail-closed: xác minh user Active, là thành viên Active & phòng Active/Full."""
    pool = _resolve_db_pool()
    if pool is None:
        return False
    group_uuid = uuid.UUID(room_id)
    user_uuid = uuid.UUID(user_id)
    with pool.connection() as connection:
        row = connection.execute(
            """
            SELECT 1
            FROM group_memberships gm
            JOIN users u ON u.user_id = gm.user_id
            JOIN study_groups sg ON sg.group_id = gm.group_id
            WHERE gm.group_id = %s
              AND gm.user_id = %s
              AND gm.is_active = TRUE
              AND u.status = 'Active'::account_status
              AND sg.status IN ('Active'::group_status, 'Full'::group_status)
            """,
            (group_uuid, user_uuid),
        ).fetchone()
    return row is not None


def _should_record_chat_signal(
    room_id: str,
    user_id: str,
    raw_content: object,
) -> bool:
    """Helper chống spam RAM giữ lại cho tương thích tests/test_contributions.py."""
    if not isinstance(raw_content, str):
        return False
    normalized = " ".join(raw_content.strip().split())
    if len(normalized) < MIN_VALID_SIGNAL_MESSAGE_LEN:
        return False

    norm_lower = normalized.lower()
    now_mono = time.monotonic()
    key = (room_id, user_id)
    with _state_lock:
        prev = _last_chat_signal_state.get(key)
        if prev is not None:
            prev_ts, prev_text = prev
            if norm_lower == prev_text or (now_mono - prev_ts) < CHAT_SIGNAL_COOLDOWN_SECONDS:
                return False
            _last_chat_signal_state.move_to_end(key)
        elif len(_last_chat_signal_state) >= MAX_SIGNAL_TRACKED_MEMBERS:
            _last_chat_signal_state.popitem(last=False)
        _last_chat_signal_state[key] = (now_mono, norm_lower)
    return True


async def _get_session_identity(sid: str) -> tuple[str, str | None]:
    session = await sio.get_session(sid)
    if not isinstance(session, dict):
        return "", None
    user_id = _normalize_uuid(session.get("user_id"))
    raw_name = session.get("full_name")
    full_name = (
        raw_name.strip()[:MAX_SENDER_LENGTH]
        if isinstance(raw_name, str) and raw_name.strip()
        else None
    )
    return user_id, full_name


def _save_message_to_memory(room_id: str, message: dict[str, object]) -> None:
    """Lưu bản sao vào bộ nhớ tạm LRU có khóa an toàn đa luồng."""
    with _state_lock:
        if room_id in _room_messages:
            history = _room_messages[room_id]
            _room_messages.move_to_end(room_id)
        else:
            if len(_room_messages) >= MAX_ROOMS_IN_MEMORY:
                _room_messages.popitem(last=False)
            history = []
            _room_messages[room_id] = history

        history.append(message)
        if len(history) > MAX_HISTORY_PER_ROOM:
            history.pop(0)


def _mark_memory_message_deleted(
    room_id: str,
    message_id: str,
    deleted_at: object,
) -> None:
    with _state_lock:
        history = _room_messages.get(room_id)
        if not history:
            return
        for item in history:
            if item.get("messageId") == message_id:
                item["content"] = None
                item["isDeleted"] = True
                item["deletedAt"] = deleted_at
                item["canDelete"] = False


def _has_active_room_sockets(room_id: str) -> bool:
    with _state_lock:
        return any(r == room_id for r, _ in _room_user_sids)


def purge_message_from_memory(
    message_id: str,
    room_id: str | None = None,
) -> list[str]:
    """Xóa tin nhắn đã bị ẩn/kiểm duyệt khỏi bộ nhớ tạm LRU (thread-safe)."""
    cleaned_msg_id = _normalize_uuid(message_id)
    if not cleaned_msg_id:
        return []

    cleaned_room_id = _normalize_uuid(room_id) if room_id else ""
    affected_rooms: list[str] = []
    with _state_lock:
        if cleaned_room_id:
            candidate_rooms = [cleaned_room_id] if cleaned_room_id in _room_messages else []
        else:
            candidate_rooms = list(_room_messages.keys())
        for r_id in candidate_rooms:
            history = _room_messages.get(r_id)
            if not history:
                continue
            filtered = [
                msg
                for msg in history
                if _normalize_uuid(msg.get("messageId")) != cleaned_msg_id
            ]
            if len(filtered) != len(history):
                _room_messages[r_id] = filtered
                affected_rooms.append(r_id)

        if cleaned_room_id and cleaned_room_id not in affected_rooms:
            if any(r == cleaned_room_id for r, _ in _room_user_sids):
                affected_rooms.append(cleaned_room_id)
    return affected_rooms


async def notify_message_moderated(room_id: str, message_id: str) -> bool:
    """Phát sự kiện thu hồi tin nhắn vi phạm đồng bộ shape với broadcast_message_deleted."""
    cleaned_room_id = _normalize_uuid(room_id)
    cleaned_msg_id = _normalize_uuid(message_id)
    if not cleaned_room_id or not cleaned_msg_id:
        return False
    if not _has_active_room_sockets(cleaned_room_id):
        return False

    await sio.emit(
        "message_deleted",
        {
            "roomId": cleaned_room_id,
            "groupId": cleaned_room_id,
            "messageId": cleaned_msg_id,
            "content": None,
            "isDeleted": True,
            "deletedAt": _now_iso_utc(),
            "reason": "MODERATED",
        },
        room=_room_key(cleaned_room_id),
    )
    return True


def purge_and_notify_moderated_message(
    message_id: str,
    room_id: str | None = None,
) -> bool:
    """Dọn cache RAM đồng bộ và phát sự kiện thu hồi trên phòng đang mở socket."""
    affected_rooms = purge_message_from_memory(message_id, room_id)
    cleaned_msg_id = _normalize_uuid(message_id)
    if not cleaned_msg_id:
        return False

    for target_room in affected_rooms:
        if not _has_active_room_sockets(target_room):
            continue
        try:
            anyio.from_thread.run(notify_message_moderated, target_room, cleaned_msg_id)
        except RuntimeError:
            logger.warning(
                "Bỏ qua phát sự kiện kiểm duyệt ngoài AnyIO worker thread cho tin %s tại phòng %s",
                cleaned_msg_id,
                target_room,
            )
        except Exception:
            logger.exception(
                "Không thể phát sự kiện thu hồi tin nhắn %s tại phòng %s",
                cleaned_msg_id,
                target_room,
            )
    return bool(affected_rooms)


def _validate_file_url(raw_file_url: object) -> tuple[str | None, str | None]:
    if raw_file_url is None:
        return None, None
    if not isinstance(raw_file_url, str):
        return None, "fileUrl phải là đường dẫn http/https hợp lệ."
    cleaned_url = raw_file_url.strip()
    if not cleaned_url:
        return None, None
    if not _is_safe_http_url(cleaned_url):
        return None, "fileUrl phải là đường dẫn http/https hợp lệ."
    return cleaned_url, None


def _validate_message_fields(
    payload: dict[str, object],
) -> tuple[tuple[str, str, str | None] | None, str | None]:
    room_id = _extract_room_id(payload)
    if not room_id:
        return None, "roomId không hợp lệ (cần định dạng UUID)."

    raw_content = payload.get("content")
    if raw_content is not None and not isinstance(raw_content, str):
        return None, "Nội dung tin nhắn (content) phải là chuỗi."
    content = raw_content.strip() if isinstance(raw_content, str) else ""
    if len(content) > MAX_CONTENT_LENGTH:
        return None, f"Nội dung tin nhắn tối đa {MAX_CONTENT_LENGTH} ký tự."

    file_url, url_error = _validate_file_url(payload.get("fileUrl"))
    if url_error:
        return None, url_error
    if not content and not file_url:
        return None, "Tin nhắn phải có nội dung văn bản (content) hoặc fileUrl."

    raw_ts = payload.get("timestamp")
    if raw_ts is not None and not isinstance(raw_ts, str):
        return None, "Thời gian tin nhắn (timestamp) phải là chuỗi."
    if isinstance(raw_ts, str) and len(raw_ts.strip()) > MAX_TIMESTAMP_LENGTH:
        return None, f"timestamp tối đa {MAX_TIMESTAMP_LENGTH} ký tự."
    return (room_id, content, file_url), None


def _track_room_member(room_id: str, sender_id: str, sid: str) -> None:
    norm_room = _normalize_uuid(room_id)
    norm_user = _normalize_uuid(sender_id)
    if not norm_room or not norm_user:
        return
    key = (norm_room, norm_user)
    with _state_lock:
        _room_user_sids.setdefault(key, set()).add(sid)
        _sid_room_users.setdefault(sid, set()).add(key)


def _untrack_sid_from_room(sid: str, room_id: str) -> None:
    norm_room = _normalize_uuid(room_id)
    if not norm_room:
        return
    with _state_lock:
        keys = _sid_room_users.get(sid)
        if not keys:
            return
        for key in [item for item in keys if item[0] == norm_room]:
            keys.discard(key)
            sids = _room_user_sids.get(key)
            if sids is not None:
                sids.discard(sid)
                if not sids:
                    _room_user_sids.pop(key, None)
        if not keys:
            _sid_room_users.pop(sid, None)


def _untrack_sid_all(sid: str) -> None:
    with _state_lock:
        keys = _sid_room_users.pop(sid, None)
        if not keys:
            return
        for key in keys:
            sids = _room_user_sids.get(key)
            if sids is not None:
                sids.discard(sid)
                if not sids:
                    _room_user_sids.pop(key, None)


def _strip_viewer_specific_fields(message_data: dict[str, Any]) -> dict[str, Any]:
    """Loại bỏ trường phụ thuộc người xem (canDelete) trước khi phát chung cả phòng."""
    return {key: value for key, value in message_data.items() if key != "canDelete"}


async def broadcast_new_message(room_id: str, message_data: dict[str, Any]) -> None:
    """[FR-CHAT-01] Đồng bộ phát tin nhắn mới tới mọi client Socket.IO đang ở trong phòng."""
    cleaned_room_id = _normalize_uuid(room_id)
    if not cleaned_room_id:
        return
    broadcast_payload = _strip_viewer_specific_fields(message_data)
    _save_message_to_memory(cleaned_room_id, broadcast_payload)
    try:
        await sio.emit("receive_message", broadcast_payload, room=_room_key(cleaned_room_id))
    except Exception:
        logger.exception("Không thể phát tin nhắn mới qua Socket.IO cho phòng %s", cleaned_room_id)


async def broadcast_message_deleted(room_id: str, deleted_data: dict[str, Any]) -> None:
    """[FR-CHAT-04] Thông báo thu hồi tin nhắn theo thời gian thực tới cả phòng."""
    cleaned_room_id = _normalize_uuid(room_id)
    if not cleaned_room_id:
        return
    message_id = str(deleted_data.get("messageId") or "")
    if message_id:
        _mark_memory_message_deleted(cleaned_room_id, message_id, deleted_data.get("deletedAt"))
    try:
        await sio.emit("message_deleted", deleted_data, room=_room_key(cleaned_room_id))
    except Exception:
        logger.exception("Không thể phát sự kiện xóa tin nhắn cho phòng %s", cleaned_room_id)


async def evict_user_from_room(room_id: str, user_id: str) -> int:
    """[OPEN-05] Ngắt các socket của người vừa rời nhóm khỏi phòng chat ngay lập tức."""
    cleaned_room_id = _normalize_uuid(room_id)
    cleaned_user_id = _normalize_uuid(user_id)
    if not cleaned_room_id or not cleaned_user_id:
        return 0

    key = (cleaned_room_id, cleaned_user_id)
    with _state_lock:
        sids = list(_room_user_sids.pop(key, set()))
        for sid in sids:
            keys = _sid_room_users.get(sid)
            if keys is not None:
                keys.discard(key)
                if not keys:
                    _sid_room_users.pop(sid, None)
    if not sids:
        return 0

    room_key = _room_key(cleaned_room_id)
    evicted = 0
    for sid in sids:
        try:
            await sio.leave_room(sid, room_key)
            await sio.emit(
                "room_access_revoked",
                {"roomId": cleaned_room_id, "userId": cleaned_user_id, "reason": "LEFT_GROUP"},
                to=sid,
            )
            evicted += 1
        except Exception:
            logger.exception("Không thể ngắt socket %s khỏi phòng %s", sid, cleaned_room_id)
    return evicted


def _require_pool() -> ConnectionPool:
    pool = _resolve_db_pool()
    if pool is None:
        raise AppError(503, "DATABASE_UNAVAILABLE", "Cơ sở dữ liệu hiện không khả dụng.")
    return pool


def _load_socket_history(room_id: str, user_id: str) -> list[dict[str, Any]]:
    return chat_service.list_recent_messages_for_socket(
        _require_pool(),
        ListMessagesInput(
            group_id=uuid.UUID(room_id),
            viewer_id=uuid.UUID(user_id),
            limit=MAX_HISTORY_PER_ROOM,
        ),
    )


def _persist_socket_message(payload: SendMessageInput) -> dict[str, Any]:
    return chat_service.send_group_message(_require_pool(), payload)


def _delete_socket_message(payload: DeleteMessageInput) -> dict[str, Any]:
    return chat_service.delete_group_message(_require_pool(), payload)


async def _emit_socket_app_error(
    sid: str,
    room_id: str,
    error: AppError,
) -> None:
    if error.error_code in ("NOT_GROUP_MEMBER", "GROUP_NOT_ACCESSIBLE"):
        _untrack_sid_from_room(sid, room_id)
        await sio.leave_room(sid, _room_key(room_id))
    await sio.emit(
        "chat_error",
        {"errorCode": error.error_code, "message": error.message},
        to=sid,
    )


@sio.event
async def connect(
    sid: str,
    environ: dict[str, object],
    auth: object = None,
) -> None:
    """[NFR-SEC-02] Bắt buộc JWT hợp lệ + tài khoản Active (Fail-Closed khi thiếu DB)."""
    token = _extract_bearer_token(environ, auth)
    try:
        user = await run_in_threadpool(_verify_socket_user, token)
    except AppError as error:
        logger.warning("[Socket.IO] Từ chối kết nối %s: %s", sid, error.error_code)
        raise ConnectionRefusedError(error.message) from error
    except Exception as error:
        logger.exception("[Socket.IO] Lỗi xác thực kết nối %s", sid)
        raise ConnectionRefusedError("Không thể xác thực phiên kết nối.") from error

    user_id = _normalize_uuid(user["id"])
    raw_name = user.get("full_name")
    full_name = (
        raw_name.strip()[:MAX_SENDER_LENGTH]
        if isinstance(raw_name, str) and raw_name.strip()
        else None
    )
    await sio.save_session(sid, {"user_id": user_id, "full_name": full_name})
    logger.info("[Socket.IO] Thiết bị kết nối: %s (user=%s)", sid, user_id)


@sio.event
async def disconnect(sid: str) -> None:
    _untrack_sid_all(sid)
    logger.info("[Socket.IO] Thiết bị ngắt kết nối: %s", sid)


@sio.on("join_room")
async def handle_join_room(sid: str, payload: object) -> None:
    """[SRS/FR-CHAT, OPEN-05] Kiểm tra tư cách thành viên Active & tải lịch sử chat từ DB."""
    user_id, full_name = await _get_session_identity(sid)
    if not user_id:
        await sio.emit("chat_error", {"message": "Phiên đăng nhập không hợp lệ."}, to=sid)
        return

    room_id = _extract_room_id(payload)
    if not room_id:
        await sio.emit("chat_error", {"message": "roomId không hợp lệ (cần định dạng UUID)."}, to=sid)
        return

    try:
        history = await run_in_threadpool(_load_socket_history, room_id, user_id)
    except AppError as error:
        await sio.emit("chat_error", {"errorCode": error.error_code, "message": error.message}, to=sid)
        return
    except Exception:
        logger.exception("[Socket.IO] Lỗi tải lịch sử phòng %s", room_id)
        await sio.emit("chat_error", {"errorCode": "INTERNAL_ERROR", "message": "Không thể tải lịch sử phòng học lúc này."}, to=sid)
        return

    room_key = _room_key(room_id)
    await sio.enter_room(sid, room_key)
    _track_room_member(room_id, user_id, sid)
    await sio.emit("joined_room", {"roomId": room_id, "history": history}, to=sid)
    await sio.emit(
        "user_joined",
        {"roomId": room_id, "senderId": user_id, "senderName": full_name, "timestamp": _now_iso_utc()},
        room=room_key,
        skip_sid=sid,
    )


@sio.on("send_message")
async def handle_send_message(sid: str, payload: object) -> None:
    """[SRS/FR-CHAT, BR-12, OPEN-05] Lưu tin nhắn vào PostgreSQL & phát realtime cả phòng."""
    user_id, _ = await _get_session_identity(sid)
    if not user_id:
        await sio.emit("chat_error", {"message": "Phiên đăng nhập không hợp lệ."}, to=sid)
        return
    if not isinstance(payload, dict):
        await sio.emit("chat_error", {"message": "Dữ liệu tin nhắn không hợp lệ."}, to=sid)
        return

    fields, error_message = _validate_message_fields(payload)
    if error_message or fields is None:
        await sio.emit("chat_error", {"message": error_message}, to=sid)
        return

    room_id, content, file_url = fields
    if _room_key(room_id) not in sio.rooms(sid):
        await sio.emit("chat_error", {"message": "Bạn chưa tham gia phòng học này."}, to=sid)
        return

    send_input = SendMessageInput(
        group_id=uuid.UUID(room_id),
        sender_id=uuid.UUID(user_id),
        content=content,
        file_url=file_url,
    )
    try:
        saved_message = await run_in_threadpool(_persist_socket_message, send_input)
    except AppError as error:
        await _emit_socket_app_error(sid, room_id, error)
        return
    except Exception:
        logger.exception("[Socket.IO] Lỗi lưu tin nhắn phòng %s", room_id)
        await sio.emit("chat_error", {"errorCode": "INTERNAL_ERROR", "message": "Không thể gửi tin nhắn lúc này."}, to=sid)
        return

    await broadcast_new_message(room_id, saved_message)


@sio.on("delete_message")
async def handle_delete_message(sid: str, payload: object) -> None:
    """[BR-11, FR-CHAT-04] Xóa mềm tin nhắn của chính mình trong 15 phút qua Socket.IO."""
    user_id, _ = await _get_session_identity(sid)
    if not user_id:
        await sio.emit("chat_error", {"message": "Phiên đăng nhập không hợp lệ."}, to=sid)
        return

    room_id = _extract_room_id(payload)
    message_id = _extract_message_id(payload)
    if not room_id or not message_id:
        await sio.emit("chat_error", {"message": "roomId và messageId phải đúng định dạng UUID."}, to=sid)
        return
    if _room_key(room_id) not in sio.rooms(sid):
        await sio.emit("chat_error", {"message": "Bạn chưa tham gia phòng học này."}, to=sid)
        return

    delete_input = DeleteMessageInput(
        group_id=uuid.UUID(room_id),
        message_id=uuid.UUID(message_id),
        actor_id=uuid.UUID(user_id),
    )
    try:
        deleted_data = await run_in_threadpool(_delete_socket_message, delete_input)
    except AppError as error:
        await _emit_socket_app_error(sid, room_id, error)
        return
    except Exception:
        logger.exception("[Socket.IO] Lỗi thu hồi tin nhắn %s tại phòng %s", message_id, room_id)
        await sio.emit("chat_error", {"errorCode": "INTERNAL_ERROR", "message": "Không thể thu hồi tin nhắn lúc này."}, to=sid)
        return

    await broadcast_message_deleted(room_id, deleted_data)


@sio.on("typing")
async def handle_typing(sid: str, payload: object) -> None:
    """Phát trạng thái đang gõ sau khi xác minh lại tư cách thành viên & trạng thái phòng."""
    if not isinstance(payload, dict):
        return
    user_id, full_name = await _get_session_identity(sid)
    room_id = _extract_room_id(payload)
    if not user_id or not room_id or _room_key(room_id) not in sio.rooms(sid):
        return

    is_typing = payload.get("isTyping")
    if is_typing is None:
        typing_state = True
    elif isinstance(is_typing, bool):
        typing_state = is_typing
    else:
        return

    try:
        has_access = await run_in_threadpool(_check_active_group_access, room_id, user_id)
    except Exception:
        logger.warning("[Socket.IO] Lỗi kiểm tra quyền typing cho user=%s phòng %s", user_id, room_id)
        return
    if not has_access:
        _untrack_sid_from_room(sid, room_id)
        await sio.leave_room(sid, _room_key(room_id))
        return

    await sio.emit(
        "typing",
        {"roomId": room_id, "senderId": user_id, "senderName": full_name, "isTyping": typing_state},
        room=_room_key(room_id),
        skip_sid=sid,
    )


@sio.on("leave_room")
async def handle_leave_room(sid: str, payload: object) -> None:
    """Cho phép người dùng rời phòng học nhóm mà không ảnh hưởng room sid nội bộ."""
    room_id = _extract_room_id(payload)
    if room_id:
        _untrack_sid_from_room(sid, room_id)
        await sio.leave_room(sid, _room_key(room_id))
