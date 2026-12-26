from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse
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
    InsertMessageParams,
    ListMessagesInput,
    LockMessageParams,
    LockedMessage,
    MAX_MESSAGE_CONTENT_LENGTH,
    MAX_MESSAGE_LIMIT,
    MAX_MODERATION_CONTEXT_SIZE,
    MIN_VALID_ACTIVITY_LENGTH,
    MessageCursor,
    MessageQueryParams,
    MessageRecord,
    ModerationAuthContext,
    ModerationContextInput,
    OPEN_MODERATION_REPORT_STATUSES,
    RelatedReportRecord,
    RoleAssignmentRecord,
    SendMessageInput,
)

_ACCESSIBLE_GROUP_STATUSES = ("Active", "Full")


def _format_iso_utc(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _require_accessible_group(
    connection: Any,
    group_id: UUID,
    *,
    lock_mode: str | None = None,
) -> GroupInfo:
    group = repository.fetch_group_info(connection, group_id, lock_mode=lock_mode)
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
    *,
    for_share: bool = False,
) -> ActiveSenderInfo:
    """[OPEN-05] Thu hồi quyền ngay lập tức với người đã rời nhóm hoặc không phải thành viên."""
    member = repository.fetch_active_member_info(
        connection,
        group_id,
        user_id,
        for_share=for_share,
    )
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
    """[FR-CHAT-02, FR-CHAT-04, Contract C3] Tin đã soft-delete trả content=None để FE tự render."""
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
        "groupRole": record.sender_group_role,
        "senderIsActiveMember": record.sender_is_active_member,
        "content": None if record.is_deleted else record.content,
        "isDeleted": record.is_deleted,
        "deletedAt": _format_iso_utc(record.deleted_at),
        "createdAt": created_iso,
        "timestamp": created_iso,
        "canDelete": can_delete,
    }


def _serialize_moderation_message(record: MessageRecord) -> dict[str, Any]:
    """[FR-CHAT-05] Trả đầy đủ originalContent (kể cả tin đã soft-delete) cho kiểm duyệt."""
    payload = _serialize_member_message(record, viewer_id=None)
    payload["originalContent"] = record.content
    return payload


def _lookup_cursor_or_404(
    connection: Any,
    group_id: UUID,
    cursor_id: UUID,
) -> MessageCursor:
    cursor = repository.fetch_message_cursor(connection, group_id, cursor_id)
    if cursor is None:
        raise AppError(
            404,
            "CURSOR_MESSAGE_NOT_FOUND",
            "Không tìm thấy tin nhắn mốc phân trang trong phòng này.",
        )
    return cursor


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
        cursor = _lookup_cursor_or_404(connection, payload.group_id, payload.before_id)
        return MessageQueryParams(payload.group_id, window_minutes, bounded_limit, cursor, "before")
    if payload.after_id is not None:
        cursor = _lookup_cursor_or_404(connection, payload.group_id, payload.after_id)
        return MessageQueryParams(payload.group_id, window_minutes, bounded_limit, cursor, "after")
    return MessageQueryParams(payload.group_id, window_minutes, bounded_limit, None, "latest")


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

    items = [_serialize_member_message(rec, payload.viewer_id) for rec in page_rows]
    oldest_id = items[0]["messageId"] if items else None
    latest_id = items[-1]["messageId"] if items else (
        str(payload.after_id) if payload.after_id is not None else None
    )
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
    payload: ListMessagesInput,
) -> list[dict[str, Any]]:
    """Tải nhanh lịch sử tin nhắn gần nhất từ PostgreSQL khi Socket.IO join_room."""
    return list(list_group_messages(pool, payload)["items"])


def _validate_safe_file_url(file_url: str | None) -> str | None:
    if not isinstance(file_url, str) or not file_url.strip():
        return None
    cleaned = file_url.strip()
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise AppError(400, "INVALID_FILE_URL", "fileUrl phải là đường dẫn http/https hợp lệ.")
    return cleaned


def _normalize_message_content(content: str, file_url: str | None) -> str:
    """[P1-2] Validate fileUrl và ghép vào content sao cho tổng độ dài <= 2000 ký tự."""
    cleaned = content.strip()
    cleaned_url = _validate_safe_file_url(file_url)
    if cleaned and cleaned_url:
        merged = f"{cleaned}\n{cleaned_url}"
    elif cleaned:
        merged = cleaned
    elif cleaned_url:
        merged = cleaned_url
    else:
        raise AppError(400, "EMPTY_MESSAGE", "Nội dung tin nhắn không được để trống.")

    if len(merged) > MAX_MESSAGE_CONTENT_LENGTH:
        raise AppError(
            400,
            "MESSAGE_TOO_LONG",
            f"Nội dung tin nhắn tối đa {MAX_MESSAGE_CONTENT_LENGTH} ký tự.",
        )
    return merged


def _normalize_for_spam_check(text: str) -> str:
    return " ".join(text.strip().split()).lower()


def _should_touch_group_activity(
    connection: Any,
    payload: SendMessageInput,
    stored_content: str,
) -> bool:
    """[BR-12, OPEN-11] Kiểm tra tương tác hợp lệ trong DB transaction (chống spam & đa worker)."""
    normalized = _normalize_for_spam_check(stored_content)
    if len(normalized) < MIN_VALID_ACTIVITY_LENGTH:
        return False

    previous = repository.fetch_last_sender_message(
        connection,
        payload.group_id,
        payload.sender_id,
    )
    if previous is None:
        return True
    if previous.within_burst_cooldown:
        return False
    if previous.within_duplicate_window and _normalize_for_spam_check(previous.content) == normalized:
        return False
    return True


def send_group_message(
    pool: ConnectionPool,
    payload: SendMessageInput,
) -> dict[str, Any]:
    """[FR-CHAT-01..02, BR-12] Lưu tin nhắn DB & reset mốc 14 ngày khi là tương tác hợp lệ."""
    stored_content = _normalize_message_content(payload.content, payload.file_url)

    with pool.connection() as connection:
        with connection.transaction():
            # Khóa FOR NO KEY UPDATE để tránh lock-upgrade deadlock (40P01) khi UPDATE study_groups
            _require_accessible_group(connection, payload.group_id, lock_mode="FOR NO KEY UPDATE")
            sender = _require_active_member(
                connection,
                payload.group_id,
                payload.sender_id,
                for_share=True,
            )
            counts_as_valid = _should_touch_group_activity(connection, payload, stored_content)
            message_id, created_at = repository.insert_group_message(
                connection,
                InsertMessageParams(payload.group_id, payload.sender_id, stored_content),
            )
            # Không tăng thủ công contribution_metrics.valid_messages_cnt vì T-23 tự tính từ group_messages.
            if counts_as_valid:
                repository.touch_group_valid_activity(connection, payload.group_id)

    created_iso = _format_iso_utc(created_at)
    return {
        "messageId": str(message_id),
        "roomId": str(payload.group_id),
        "groupId": str(payload.group_id),
        "senderId": str(sender.user_id),
        "senderName": sender.full_name,
        "senderAvatarUrl": sender.avatar_url,
        "senderGroupRole": sender.group_role,
        "groupRole": sender.group_role,
        "senderIsActiveMember": True,
        "content": stored_content,
        "isDeleted": False,
        "deletedAt": None,
        "createdAt": created_iso,
        "timestamp": created_iso,
        "canDelete": True,
    }


def _validate_deletable_message(
    locked: LockedMessage | None,
    actor_id: UUID,
    window_minutes: int,
) -> LockedMessage:
    if locked is None:
        raise AppError(404, "MESSAGE_NOT_FOUND", "Không tìm thấy tin nhắn trong phòng học này.")
    if locked.sender_id != actor_id:
        raise AppError(403, "NOT_MESSAGE_AUTHOR", "Bạn chỉ có thể thu hồi tin nhắn do chính mình gửi.")
    if locked.is_deleted:
        raise AppError(409, "MESSAGE_ALREADY_DELETED", "Tin nhắn này đã được thu hồi trước đó.")
    if not locked.within_delete_window:
        raise AppError(
            403,
            "MESSAGE_DELETE_WINDOW_EXPIRED",
            f"Chỉ được thu hồi tin nhắn trong vòng {window_minutes} phút sau khi gửi.",
        )
    return locked


def delete_group_message(
    pool: ConnectionPool,
    payload: DeleteMessageInput,
) -> dict[str, Any]:
    """[BR-11, FR-CHAT-04, OPEN-01] Xóa mềm tin nhắn chính chủ trong 15 phút đầu."""
    with pool.connection() as connection:
        with connection.transaction():
            _require_accessible_group(connection, payload.group_id, lock_mode="FOR SHARE")
            _require_active_member(connection, payload.group_id, payload.actor_id, for_share=True)
            window_minutes = repository.get_int_config(
                connection,
                "message_delete_window_minutes",
                DEFAULT_DELETE_WINDOW_MINUTES,
            )
            locked = repository.lock_message_for_delete(
                connection,
                LockMessageParams(payload.group_id, payload.message_id, window_minutes),
            )
            verified = _validate_deletable_message(locked, payload.actor_id, window_minutes)
            deleted_at = repository.soft_delete_message(connection, verified.message_id)
            repository.insert_audit_log(
                connection,
                AuditLogInput(
                    actor_id=payload.actor_id,
                    action="SOFT_DELETE_MESSAGE",
                    entity_type="group_messages",
                    entity_id=verified.message_id,
                    metadata={"group_id": str(payload.group_id), "window_minutes": window_minutes},
                ),
            )

    return {
        "messageId": str(verified.message_id),
        "roomId": str(payload.group_id),
        "groupId": str(payload.group_id),
        "content": None,
        "isDeleted": True,
        "deletedAt": _format_iso_utc(deleted_at),
        "canDelete": False,
    }


def _normalize_category(raw_category: str | None) -> str | None:
    if not raw_category:
        return None
    cleaned = raw_category.strip()
    if not cleaned or cleaned.lower() == "general":
        return None
    return cleaned.lower()


def _matches_category(raw_category: str | None, report: RelatedReportRecord) -> bool:
    category = _normalize_category(raw_category)
    if category is None:
        return True
    return category in report.reason.lower() or category in report.target_type.lower()


def _authorize_moderator_reports(
    mod_assignments: list[RoleAssignmentRecord],
    reports: list[RelatedReportRecord],
    context: ModerationAuthContext,
) -> list[UUID]:
    in_dept = [
        a
        for a in mod_assignments
        if a.department_id is None
        or (context.group.department_id is not None and a.department_id == context.group.department_id)
    ]
    if not in_dept:
        raise AppError(
            403,
            "DEPARTMENT_SCOPE_FORBIDDEN",
            "Bạn không có quyền kiểm duyệt tin nhắn ngoài phạm vi khoa được giao.",
        )

    open_reports = [r for r in reports if r.status in OPEN_MODERATION_REPORT_STATUSES]
    if not open_reports:
        raise AppError(
            403,
            "REPORT_REQUIRED_FOR_MODERATION",
            "Người kiểm duyệt chỉ được truy xuất ngữ cảnh khi có báo cáo vi phạm đang mở.",
        )

    matched = [r for r in open_reports if any(_matches_category(a.assigned_category, r) for a in in_dept)]
    if not matched:
        raise AppError(
            403,
            "MODERATION_CATEGORY_FORBIDDEN",
            "Báo cáo không thuộc danh mục kiểm duyệt được phân công cho bạn.",
        )

    if context.target.sender_id == context.actor_id:
        raise AppError(
            403,
            "CONFLICT_OF_INTEREST",
            "Không thể tự kiểm duyệt ngữ cảnh tin nhắn do chính bạn gửi.",
        )
    non_self_reports = [r for r in matched if r.reporter_id != context.actor_id]
    if not non_self_reports:
        raise AppError(
            403,
            "CONFLICT_OF_INTEREST",
            "Không thể tự kiểm duyệt báo cáo vi phạm do chính bạn gửi.",
        )
    return [r.report_id for r in non_self_reports]


def _authorize_department_admin(
    reports: list[RelatedReportRecord],
    context: ModerationAuthContext,
) -> list[UUID]:
    if context.target.sender_id == context.actor_id:
        raise AppError(
            403,
            "CONFLICT_OF_INTEREST",
            "Không thể tự kiểm duyệt ngữ cảnh tin nhắn do chính bạn gửi.",
        )
    open_reports = [r for r in reports if r.status in OPEN_MODERATION_REPORT_STATUSES]
    if open_reports and all(r.reporter_id == context.actor_id for r in open_reports):
        raise AppError(
            403,
            "CONFLICT_OF_INTEREST",
            "Không thể tự kiểm duyệt báo cáo vi phạm do chính bạn gửi.",
        )
    return [r.report_id for r in reports]


def _authorize_moderation_viewer(
    connection: Any,
    context: ModerationAuthContext,
) -> tuple[str, list[UUID]]:
    """[FR-CHAT-05, OPEN-08, OPEN-09] Kiểm tra thẩm quyền, phạm vi, danh mục & xung đột lợi ích."""
    assignments = list(context.assignments) or repository.fetch_user_role_assignments(
        connection,
        context.actor_id,
    )
    roles = {item.role for item in assignments}
    reports = repository.list_related_reports(
        connection,
        context.group.group_id,
        context.target.message_id,
    )

    if "SchoolAdmin" in roles:
        return "SchoolAdmin", [r.report_id for r in reports]

    if "DepartmentAdmin" in roles:
        managed = {item.department_id for item in assignments if item.role == "DepartmentAdmin"}
        if context.group.department_id is not None and context.group.department_id in managed:
            return "DepartmentAdmin", _authorize_department_admin(reports, context)
        if "Moderator" not in roles:
            raise AppError(
                403,
                "DEPARTMENT_SCOPE_FORBIDDEN",
                "Bạn không có quyền truy xuất tin nhắn của phòng thuộc khoa khác.",
            )

    if "Moderator" in roles:
        mod_assignments = [item for item in assignments if item.role == "Moderator"]
        return "Moderator", _authorize_moderator_reports(mod_assignments, reports, context)

    raise AppError(403, "FORBIDDEN", "Bạn không có quyền truy xuất ngữ cảnh kiểm duyệt tin nhắn.")


_MODERATION_ROLES = frozenset({"SchoolAdmin", "DepartmentAdmin", "Moderator"})


def _fetch_surrounding_messages(
    connection: Any,
    target: MessageRecord,
    query_cfg: tuple[int, int],
) -> list[MessageRecord]:
    window_minutes, context_size = query_cfg
    if context_size <= 0:
        return [target]
    cursor = MessageCursor(message_id=target.message_id, created_at=target.created_at)
    before_rows = repository.fetch_group_messages(
        connection,
        MessageQueryParams(target.group_id, window_minutes, context_size, cursor, "before"),
    )[:context_size]
    before_rows.reverse()
    after_rows = repository.fetch_group_messages(
        connection,
        MessageQueryParams(target.group_id, window_minutes, context_size, cursor, "after"),
    )[:context_size]
    return [*before_rows, target, *after_rows]


def _load_moderation_bundle(
    connection: Any,
    payload: ModerationContextInput,
    bounded_context: int,
) -> tuple[GroupInfo, MessageRecord, str, list[UUID], list[MessageRecord]]:
    assignments = repository.fetch_user_role_assignments(connection, payload.actor_id)
    if not any(item.role in _MODERATION_ROLES for item in assignments):
        raise AppError(403, "FORBIDDEN", "Bạn không có quyền truy xuất ngữ cảnh kiểm duyệt tin nhắn.")

    group = repository.fetch_group_info(connection, payload.group_id)
    if group is None:
        raise AppError(404, "GROUP_NOT_FOUND", "Không tìm thấy phòng học.")
    window_minutes = repository.get_int_config(
        connection,
        "message_delete_window_minutes",
        DEFAULT_DELETE_WINDOW_MINUTES,
    )
    msg_params = LockMessageParams(payload.group_id, payload.message_id, window_minutes)
    target = repository.fetch_message_record_by_id(connection, msg_params)
    if target is None:
        raise AppError(404, "MESSAGE_NOT_FOUND", "Không tìm thấy tin nhắn trong phòng học này.")

    actor_role, report_ids = _authorize_moderation_viewer(
        connection,
        ModerationAuthContext(
            group=group,
            target=target,
            actor_id=payload.actor_id,
            assignments=tuple(assignments),
        ),
    )
    context_records = _fetch_surrounding_messages(
        connection,
        target,
        (window_minutes, bounded_context),
    )
    return group, target, actor_role, report_ids, context_records


def get_moderation_message_context(
    pool: ConnectionPool,
    payload: ModerationContextInput,
) -> dict[str, Any]:
    """[FR-CHAT-05] Truy xuất tin nhắn bị báo cáo + ngữ cảnh xung quanh (kể cả đã soft-delete)."""
    bounded_context = max(0, min(payload.context_size, MAX_MODERATION_CONTEXT_SIZE))

    with pool.connection() as connection:
        with connection.transaction():
            group, target, actor_role, report_ids, context_records = _load_moderation_bundle(
                connection,
                payload,
                bounded_context,
            )
            repository.insert_audit_log(
                connection,
                AuditLogInput(
                    actor_id=payload.actor_id,
                    action="MODERATOR_VIEW_MESSAGE_CONTEXT",
                    entity_type="group_messages",
                    entity_id=target.message_id,
                    metadata={
                        "group_id": str(payload.group_id),
                        "actor_role": actor_role,
                        "report_ids": [str(rid) for rid in report_ids],
                        "context_size": bounded_context,
                    },
                ),
            )

    return {
        "groupId": str(payload.group_id),
        "groupStatus": group.status,
        "targetMessageId": str(target.message_id),
        "viewerRole": actor_role,
        "reportIds": [str(rid) for rid in report_ids],
        "targetMessage": _serialize_moderation_message(target),
        "contextMessages": [_serialize_moderation_message(item) for item in context_records],
    }
