from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from psycopg_pool import ConnectionPool

from app.exceptions import AppError
from app.modules.chat import repository
from app.modules.chat.schemas import (
    ActiveSenderInfo,
    AuditLogInput,
    DEFAULT_DELETE_WINDOW_MINUTES,
    DEFAULT_MESSAGE_LIMIT,
    DeleteMessageInput,
    GroupInfo,
    ListMessagesInput,
    MAX_MESSAGE_CONTENT_LENGTH,
    MAX_MESSAGE_LIMIT,
    MAX_MODERATION_CONTEXT_SIZE,
    MessageCursor,
    MessageQueryParams,
    MessageRecord,
    ModerationContextInput,
    RECALLED_MESSAGE_PLACEHOLDER,
    SendMessageInput,
)

_ACCESSIBLE_GROUP_STATUSES = ("Active", "Full")


def _format_iso_utc(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _require_accessible_group(connection: Any, group_id: UUID) -> GroupInfo:
    group = repository.fetch_group_info(connection, group_id)
    if group is None:
        raise AppError(404, "GROUP_NOT_FOUND", "Không tìm thấy phòng học.")
    if group.status not in _ACCESSIBLE_GROUP_STATUSES:
        raise AppError(
            403,
            "GROUP_NOT_ACCESSIBLE",
            "Phòng học hiện không khả dụng để truy cập khung chat.",
        )
    return group


def _require_active_member(
    connection: Any,
    group_id: UUID,
    user_id: UUID,
) -> ActiveSenderInfo:
    """[OPEN-05] Thu hồi quyền ngay lập tức với người đã rời nhóm hoặc không phải thành viên."""
    member = repository.fetch_active_member_info(connection, group_id, user_id)
    if member is None:
        raise AppError(
            403,
            "NOT_GROUP_MEMBER",
            "Bạn không phải thành viên đang hoạt động của phòng học này.",
        )
    return member


def _serialize_member_message(
    record: MessageRecord,
    viewer_id: UUID | None = None,
) -> dict[str, Any]:
    """[FR-CHAT-02, FR-CHAT-04] Ẩn nội dung gốc khi tin đã soft-delete trên giao diện thành viên."""
    created_iso = _format_iso_utc(record.created_at)
    can_delete = (
        viewer_id is not None
        and record.sender_id == viewer_id
        and not record.is_deleted
        and record.within_delete_window
    )
    return {
        "messageId": str(record.message_id),
        "roomId": str(record.group_id),
        "groupId": str(record.group_id),
        "senderId": str(record.sender_id),
        "senderName": record.sender_name,
        "senderAvatarUrl": record.sender_avatar_url,
        "senderGroupRole": record.sender_group_role,
        "senderIsActiveMember": record.sender_is_active_member,
        "content": (
            RECALLED_MESSAGE_PLACEHOLDER if record.is_deleted else record.content
        ),
        "isDeleted": record.is_deleted,
        "deletedAt": _format_iso_utc(record.deleted_at),
        "createdAt": created_iso,
        "timestamp": created_iso,
        "canDelete": can_delete,
    }


def _serialize_moderation_message(record: MessageRecord) -> dict[str, Any]:
    """[FR-CHAT-05] Trả đầy đủ nội dung gốc (kể cả tin đã soft-delete) cho kiểm duyệt."""
    payload = _serialize_member_message(record, viewer_id=None)
    payload["originalContent"] = record.content
    return payload


def _resolve_list_query(
    connection: Any,
    payload: ListMessagesInput,
    window_minutes: int,
) -> MessageQueryParams:
    if payload.before_id is not None and payload.after_id is not None:
        raise AppError(
            400,
            "INVALID_CURSOR_COMBINATION",
            "Không thể truyền đồng thời hai tham số before và after.",
        )
    bounded_limit = max(1, min(payload.limit, MAX_MESSAGE_LIMIT))

    if payload.before_id is not None:
        cursor = repository.fetch_message_cursor(
            connection,
            payload.group_id,
            payload.before_id,
        )
        if cursor is None:
            raise AppError(
                404,
                "CURSOR_MESSAGE_NOT_FOUND",
                "Không tìm thấy tin nhắn mốc phân trang trong phòng này.",
            )
        return MessageQueryParams(
            group_id=payload.group_id,
            window_minutes=window_minutes,
            limit=bounded_limit,
            cursor=cursor,
            direction="before",
        )

    if payload.after_id is not None:
        cursor = repository.fetch_message_cursor(
            connection,
            payload.group_id,
            payload.after_id,
        )
        if cursor is None:
            raise AppError(
                404,
                "CURSOR_MESSAGE_NOT_FOUND",
                "Không tìm thấy tin nhắn mốc đồng bộ trong phòng này.",
            )
        return MessageQueryParams(
            group_id=payload.group_id,
            window_minutes=window_minutes,
            limit=bounded_limit,
            cursor=cursor,
            direction="after",
        )

    return MessageQueryParams(
        group_id=payload.group_id,
        window_minutes=window_minutes,
        limit=bounded_limit,
        cursor=None,
        direction="latest",
    )


def list_group_messages(
    pool: ConnectionPool,
    payload: ListMessagesInput,
) -> dict[str, Any]:
    """[FR-CHAT-01..04, OPEN-05] Lấy lịch sử tin nhắn phòng theo cursor (scroll & polling)."""
    with pool.connection() as connection:
        _require_accessible_group(connection, payload.group_id)
        _require_active_member(connection, payload.group_id, payload.viewer_id)
        window_minutes = repository.get_int_config(
            connection,
            "message_delete_window_minutes",
            DEFAULT_DELETE_WINDOW_MINUTES,
        )
        query_params = _resolve_list_query(connection, payload, window_minutes)
        rows = repository.fetch_group_messages(connection, query_params)

    has_more = len(rows) > query_params.limit
    page_rows = rows[: query_params.limit]
    if query_params.direction in ("latest", "before"):
        page_rows.reverse()

    items = [
        _serialize_member_message(record, viewer_id=payload.viewer_id)
        for record in page_rows
    ]
    oldest_id = items[0]["messageId"] if items else None
    latest_id = items[-1]["messageId"] if items else None
    return {
        "groupId": str(payload.group_id),
        "deleteWindowMinutes": window_minutes,
        "hasMore": has_more,
        "nextBeforeCursor": oldest_id if has_more and query_params.direction != "after" else None,
        "latestMessageId": latest_id,
        "items": items,
    }


def list_recent_messages_for_socket(
    pool: ConnectionPool,
    group_id: UUID,
    viewer_id: UUID,
    limit: int = DEFAULT_MESSAGE_LIMIT,
) -> list[dict[str, Any]]:
    """Tải nhanh lịch sử tin nhắn gần nhất từ PostgreSQL khi Socket.IO join_room."""
    result = list_group_messages(
        pool,
        ListMessagesInput(
            group_id=group_id,
            viewer_id=viewer_id,
            limit=limit,
        ),
    )
    return list(result["items"])


def _normalize_message_content(content: str, file_url: str | None) -> str:
    cleaned = content.strip()
    if len(cleaned) > MAX_MESSAGE_CONTENT_LENGTH:
        raise AppError(
            400,
            "MESSAGE_TOO_LONG",
            f"Nội dung tin nhắn tối đa {MAX_MESSAGE_CONTENT_LENGTH} ký tự.",
        )
    if cleaned:
        return cleaned
    if file_url:
        return file_url
    raise AppError(400, "EMPTY_MESSAGE", "Nội dung tin nhắn không được để trống.")


def send_group_message(
    pool: ConnectionPool,
    payload: SendMessageInput,
    *,
    counts_as_valid_activity: bool = True,
) -> dict[str, Any]:
    """[FR-CHAT-01..02, BR-12] Lưu tin nhắn DB & reset mốc 14 ngày khi là tương tác hợp lệ."""
    stored_content = _normalize_message_content(payload.content, payload.file_url)
    display_content = payload.content.strip()

    with pool.connection() as connection:
        with connection.transaction():
            _require_accessible_group(connection, payload.group_id)
            sender = _require_active_member(
                connection,
                payload.group_id,
                payload.sender_id,
            )
            message_id, created_at = repository.insert_group_message(
                connection,
                payload.group_id,
                payload.sender_id,
                stored_content,
            )
            # [BR-12, OPEN-11] Không reset mốc 14 ngày với spam ngắn/lặp;
            # không tăng thủ công contribution_metrics.valid_messages_cnt vì T-23 tự tính từ group_messages.
            if counts_as_valid_activity:
                repository.touch_group_valid_activity(connection, payload.group_id)

    created_iso = _format_iso_utc(created_at)
    response: dict[str, Any] = {
        "messageId": str(message_id),
        "roomId": str(payload.group_id),
        "groupId": str(payload.group_id),
        "senderId": str(sender.user_id),
        "senderName": sender.full_name,
        "senderAvatarUrl": sender.avatar_url,
        "senderGroupRole": sender.group_role,
        "senderIsActiveMember": True,
        "content": display_content,
        "fileUrl": payload.file_url,
        "isDeleted": False,
        "deletedAt": None,
        "createdAt": created_iso,
        "timestamp": created_iso,
        "canDelete": True,
    }
    return response


def delete_group_message(
    pool: ConnectionPool,
    payload: DeleteMessageInput,
) -> dict[str, Any]:
    """[BR-11, FR-CHAT-04, OPEN-01] Xóa mềm tin nhắn của chính mình trong 15 phút đầu."""
    with pool.connection() as connection:
        with connection.transaction():
            _require_accessible_group(connection, payload.group_id)
            _require_active_member(connection, payload.group_id, payload.actor_id)
            window_minutes = repository.get_int_config(
                connection,
                "message_delete_window_minutes",
                DEFAULT_DELETE_WINDOW_MINUTES,
            )
            locked = repository.lock_message_for_delete(
                connection,
                payload.group_id,
                payload.message_id,
                window_minutes,
            )
            if locked is None:
                raise AppError(
                    404,
                    "MESSAGE_NOT_FOUND",
                    "Không tìm thấy tin nhắn trong phòng học này.",
                )
            if locked.sender_id != payload.actor_id:
                raise AppError(
                    403,
                    "MESSAGE_DELETE_FORBIDDEN",
                    "Bạn chỉ có thể thu hồi tin nhắn do chính mình gửi.",
                )
            if locked.is_deleted:
                raise AppError(
                    409,
                    "MESSAGE_ALREADY_DELETED",
                    "Tin nhắn này đã được thu hồi trước đó.",
                )
            if not locked.within_delete_window:
                raise AppError(
                    409,
                    "MESSAGE_DELETE_WINDOW_EXPIRED",
                    f"Chỉ được thu hồi tin nhắn trong vòng {window_minutes} phút sau khi gửi.",
                )

            deleted_at = repository.soft_delete_message(connection, locked.message_id)
            repository.insert_audit_log(
                connection,
                AuditLogInput(
                    actor_id=payload.actor_id,
                    action="SOFT_DELETE_MESSAGE",
                    entity_type="group_message",
                    entity_id=locked.message_id,
                    metadata={
                        "group_id": str(payload.group_id),
                        "window_minutes": window_minutes,
                    },
                ),
            )

    return {
        "messageId": str(locked.message_id),
        "roomId": str(payload.group_id),
        "groupId": str(payload.group_id),
        "content": RECALLED_MESSAGE_PLACEHOLDER,
        "isDeleted": True,
        "deletedAt": _format_iso_utc(deleted_at),
        "canDelete": False,
    }


def _authorize_moderation_viewer(
    connection: Any,
    group: GroupInfo,
    actor_id: UUID,
    message_id: UUID,
) -> tuple[str, list[UUID]]:
    """[FR-CHAT-05, OPEN-08, OPEN-09] Kiểm tra thẩm quyền truy xuất ngữ cảnh kiểm duyệt."""
    assignments = repository.fetch_user_role_assignments(connection, actor_id)
    roles = {role for role, _ in assignments}
    report_ids = repository.list_related_report_ids(connection, group.group_id, message_id)

    if "SchoolAdmin" in roles:
        return "SchoolAdmin", report_ids

    if "DepartmentAdmin" in roles:
        managed_depts = {dept for role, dept in assignments if role == "DepartmentAdmin"}
        if group.department_id is not None and group.department_id in managed_depts:
            return "DepartmentAdmin", report_ids
        if "Moderator" not in roles:
            raise AppError(
                403,
                "DEPARTMENT_SCOPE_FORBIDDEN",
                "Bạn không có quyền truy xuất tin nhắn của phòng thuộc khoa khác.",
            )

    if "Moderator" in roles:
        mod_depts = {dept for role, dept in assignments if role == "Moderator"}
        in_scope = (None in mod_depts) or (
            group.department_id is not None and group.department_id in mod_depts
        )
        if not in_scope:
            raise AppError(
                403,
                "DEPARTMENT_SCOPE_FORBIDDEN",
                "Bạn không có quyền kiểm duyệt tin nhắn ngoài phạm vi khoa được giao.",
            )
        if not report_ids:
            raise AppError(
                403,
                "REPORT_REQUIRED_FOR_MODERATION",
                "Người kiểm duyệt chỉ được truy xuất ngữ cảnh khi tin nhắn hoặc phòng học có báo cáo vi phạm.",
            )
        return "Moderator", report_ids

    raise AppError(
        403,
        "FORBIDDEN",
        "Bạn không có quyền truy xuất ngữ cảnh kiểm duyệt tin nhắn.",
    )


def get_moderation_message_context(
    pool: ConnectionPool,
    payload: ModerationContextInput,
) -> dict[str, Any]:
    """[FR-CHAT-05] Truy xuất tin nhắn bị báo cáo + ngữ cảnh xung quanh (kể cả đã soft-delete)."""
    bounded_context = max(0, min(payload.context_size, MAX_MODERATION_CONTEXT_SIZE))

    with pool.connection() as connection:
        with connection.transaction():
            group = repository.fetch_group_info(connection, payload.group_id)
            if group is None:
                raise AppError(404, "GROUP_NOT_FOUND", "Không tìm thấy phòng học.")

            actor_role, report_ids = _authorize_moderation_viewer(
                connection,
                group,
                payload.actor_id,
                payload.message_id,
            )
            window_minutes = repository.get_int_config(
                connection,
                "message_delete_window_minutes",
                DEFAULT_DELETE_WINDOW_MINUTES,
            )
            target = repository.fetch_message_record_by_id(
                connection,
                payload.group_id,
                payload.message_id,
                window_minutes,
            )
            if target is None:
                raise AppError(
                    404,
                    "MESSAGE_NOT_FOUND",
                    "Không tìm thấy tin nhắn trong phòng học này.",
                )

            cursor = MessageCursor(
                message_id=target.message_id,
                created_at=target.created_at,
            )
            before_rows: list[MessageRecord] = []
            after_rows: list[MessageRecord] = []
            if bounded_context > 0:
                before_rows = repository.fetch_group_messages(
                    connection,
                    MessageQueryParams(
                        group_id=payload.group_id,
                        window_minutes=window_minutes,
                        limit=bounded_context,
                        cursor=cursor,
                        direction="before",
                    ),
                )[:bounded_context]
                before_rows.reverse()

                after_rows = repository.fetch_group_messages(
                    connection,
                    MessageQueryParams(
                        group_id=payload.group_id,
                        window_minutes=window_minutes,
                        limit=bounded_context,
                        cursor=cursor,
                        direction="after",
                    ),
                )[:bounded_context]

            repository.insert_audit_log(
                connection,
                AuditLogInput(
                    actor_id=payload.actor_id,
                    action="MODERATOR_VIEW_MESSAGE_CONTEXT",
                    entity_type="group_message",
                    entity_id=target.message_id,
                    metadata={
                        "group_id": str(payload.group_id),
                        "actor_role": actor_role,
                        "report_ids": [str(rid) for rid in report_ids],
                        "context_size": bounded_context,
                    },
                ),
            )

    context_records = [*before_rows, target, *after_rows]
    return {
        "groupId": str(payload.group_id),
        "groupStatus": group.status,
        "targetMessageId": str(target.message_id),
        "viewerRole": actor_role,
        "reportIds": [str(rid) for rid in report_ids],
        "targetMessage": _serialize_moderation_message(target),
        "contextMessages": [
            _serialize_moderation_message(item) for item in context_records
        ],
    }
