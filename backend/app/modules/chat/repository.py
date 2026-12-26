import json
from datetime import datetime
from typing import Any
from uuid import UUID

from app.modules.chat.schemas import (
    ActiveSenderInfo,
    AuditLogInput,
    GroupInfo,
    InsertMessageParams,
    LockMessageParams,
    LockedMessage,
    MessageCursor,
    MessageQueryParams,
    MessageRecord,
    RecentSenderMessage,
    RelatedReportRecord,
    RoleAssignmentRecord,
    VALID_ACTIVITY_COOLDOWN_SECONDS,
    VALID_ACTIVITY_DUPLICATE_WINDOW_MINUTES,
)

_BASE_MESSAGE_SELECT = """
    SELECT
        m.message_id,
        m.group_id,
        m.sender_id,
        u.full_name,
        u.avatar_url,
        CASE WHEN gm.is_active THEN gm.group_role::text ELSE NULL END AS sender_group_role,
        COALESCE(gm.is_active, FALSE) AS sender_is_active_member,
        m.content,
        m.is_deleted,
        m.deleted_at,
        m.created_at,
        (NOW() - m.created_at) <= make_interval(mins => %s) AS within_delete_window
    FROM group_messages m
    JOIN users u ON u.user_id = m.sender_id
    LEFT JOIN group_memberships gm
           ON gm.group_id = m.group_id
          AND gm.user_id = m.sender_id
    WHERE m.group_id = %s
"""


def get_int_config(connection: Any, config_key: str, default_value: int) -> int:
    """Đọc tham số nghiệp vụ số nguyên từ system_configs (không hard-code)."""
    row = connection.execute(
        "SELECT config_value FROM system_configs WHERE config_key = %s",
        (config_key,),
    ).fetchone()
    if row is None or not str(row[0]).strip().isdigit():
        return default_value
    parsed = int(str(row[0]).strip())
    return parsed if parsed >= 1 else default_value


_ALLOWED_GROUP_LOCK_MODES = frozenset({"FOR SHARE", "FOR NO KEY UPDATE"})


def fetch_group_info(
    connection: Any,
    group_id: UUID,
    *,
    lock_mode: str | None = None,
) -> GroupInfo | None:
    lock_clause = f" {lock_mode}" if lock_mode in _ALLOWED_GROUP_LOCK_MODES else ""
    row = connection.execute(
        f"""
        SELECT group_id, status::text, department_id
        FROM study_groups
        WHERE group_id = %s{lock_clause}
        """,
        (group_id,),
    ).fetchone()
    if row is None:
        return None
    return GroupInfo(group_id=row[0], status=str(row[1]), department_id=row[2])


def fetch_active_member_info(
    connection: Any,
    group_id: UUID,
    user_id: UUID,
    *,
    for_share: bool = False,
) -> ActiveSenderInfo | None:
    """[OPEN-05] Xác minh user Active là thành viên đang hoạt động của phòng."""
    lock_clause = " FOR SHARE OF gm" if for_share else ""
    row = connection.execute(
        f"""
        SELECT u.user_id, u.full_name, u.avatar_url, gm.group_role::text
        FROM group_memberships gm
        JOIN users u ON u.user_id = gm.user_id
        WHERE gm.group_id = %s
          AND gm.user_id = %s
          AND gm.is_active = TRUE
          AND u.status = 'Active'::account_status{lock_clause}
        """,
        (group_id, user_id),
    ).fetchone()
    if row is None:
        return None
    return ActiveSenderInfo(
        user_id=row[0],
        full_name=str(row[1]),
        avatar_url=row[2],
        group_role=str(row[3]),
    )


def fetch_message_cursor(
    connection: Any,
    group_id: UUID,
    message_id: UUID,
) -> MessageCursor | None:
    row = connection.execute(
        """
        SELECT message_id, created_at
        FROM group_messages
        WHERE group_id = %s
          AND message_id = %s
        """,
        (group_id, message_id),
    ).fetchone()
    if row is None:
        return None
    return MessageCursor(message_id=row[0], created_at=row[1])


def _row_to_message_record(row: tuple[Any, ...]) -> MessageRecord:
    return MessageRecord(
        message_id=row[0],
        group_id=row[1],
        sender_id=row[2],
        sender_name=str(row[3]),
        sender_avatar_url=row[4],
        sender_group_role=str(row[5]) if row[5] is not None else None,
        sender_is_active_member=bool(row[6]),
        content=str(row[7]),
        is_deleted=bool(row[8]),
        deleted_at=row[9],
        created_at=row[10],
        within_delete_window=bool(row[11]),
    )


def _fetch_messages_before(
    connection: Any,
    params: MessageQueryParams,
) -> list[tuple[Any, ...]]:
    assert params.cursor is not None
    return connection.execute(
        _BASE_MESSAGE_SELECT
        + """
          AND (m.created_at, m.message_id) < (%s, %s)
        ORDER BY m.created_at DESC, m.message_id DESC
        LIMIT %s
        """,
        (
            params.window_minutes,
            params.group_id,
            params.cursor.created_at,
            params.cursor.message_id,
            params.limit + 1,
        ),
    ).fetchall()


def _fetch_messages_after(
    connection: Any,
    params: MessageQueryParams,
) -> list[tuple[Any, ...]]:
    assert params.cursor is not None
    return connection.execute(
        _BASE_MESSAGE_SELECT
        + """
          AND (m.created_at, m.message_id) > (%s, %s)
        ORDER BY m.created_at ASC, m.message_id ASC
        LIMIT %s
        """,
        (
            params.window_minutes,
            params.group_id,
            params.cursor.created_at,
            params.cursor.message_id,
            params.limit + 1,
        ),
    ).fetchall()


def _fetch_messages_latest(
    connection: Any,
    params: MessageQueryParams,
) -> list[tuple[Any, ...]]:
    return connection.execute(
        _BASE_MESSAGE_SELECT
        + """
        ORDER BY m.created_at DESC, m.message_id DESC
        LIMIT %s
        """,
        (params.window_minutes, params.group_id, params.limit + 1),
    ).fetchall()


def fetch_group_messages(
    connection: Any,
    query_params: MessageQueryParams,
) -> list[MessageRecord]:
    """[FR-CHAT-02, FR-CHAT-03] Truy vấn lịch sử chat theo cursor before/after/latest."""
    if query_params.direction == "before" and query_params.cursor is not None:
        rows = _fetch_messages_before(connection, query_params)
    elif query_params.direction == "after" and query_params.cursor is not None:
        rows = _fetch_messages_after(connection, query_params)
    else:
        rows = _fetch_messages_latest(connection, query_params)
    return [_row_to_message_record(row) for row in rows]


def fetch_last_sender_message(
    connection: Any,
    group_id: UUID,
    sender_id: UUID,
) -> RecentSenderMessage | None:
    """[BR-12, OPEN-11] Kiểm tra tin gần nhất trong DB (an toàn đa worker, tận dụng idx_messages_group_time)."""
    row = connection.execute(
        """
        SELECT
            content,
            (NOW() - created_at) < make_interval(secs => %s) AS within_burst_cooldown,
            (NOW() - created_at) <= make_interval(mins => %s) AS within_duplicate_window
        FROM group_messages
        WHERE group_id = %s
          AND sender_id = %s
          AND is_deleted = FALSE
        ORDER BY created_at DESC, message_id DESC
        LIMIT 1
        """,
        (
            VALID_ACTIVITY_COOLDOWN_SECONDS,
            VALID_ACTIVITY_DUPLICATE_WINDOW_MINUTES,
            group_id,
            sender_id,
        ),
    ).fetchone()
    if row is None:
        return None
    return RecentSenderMessage(
        content=str(row[0]),
        within_burst_cooldown=bool(row[1]),
        within_duplicate_window=bool(row[2]),
    )


def insert_group_message(
    connection: Any,
    params: InsertMessageParams,
) -> tuple[UUID, datetime]:
    row = connection.execute(
        """
        INSERT INTO group_messages (group_id, sender_id, content)
        VALUES (%s, %s, %s)
        RETURNING message_id, created_at
        """,
        (params.group_id, params.sender_id, params.content),
    ).fetchone()
    return row[0], row[1]


def touch_group_valid_activity(connection: Any, group_id: UUID) -> None:
    """[BR-12, FR-LIFE-01, AD-08] Cập nhật last_activity_at và xóa cờ cảnh báo 14 ngày."""
    connection.execute(
        """
        UPDATE study_groups
        SET last_activity_at = NOW(),
            inactivity_warned_at = NULL,
            updated_at = NOW()
        WHERE group_id = %s
          AND status IN ('Active'::group_status, 'Full'::group_status)
        """,
        (group_id,),
    )


def lock_message_for_delete(
    connection: Any,
    params: LockMessageParams,
) -> LockedMessage | None:
    """[BR-11, OPEN-01] Khóa dòng tin nhắn và kiểm tra hạn 15 phút theo giờ DB."""
    row = connection.execute(
        """
        SELECT
            message_id,
            group_id,
            sender_id,
            content,
            is_deleted,
            deleted_at,
            created_at,
            (NOW() - created_at) <= make_interval(mins => %s) AS within_delete_window
        FROM group_messages
        WHERE message_id = %s
          AND group_id = %s
        FOR UPDATE
        """,
        (params.window_minutes, params.message_id, params.group_id),
    ).fetchone()
    if row is None:
        return None
    return LockedMessage(
        message_id=row[0],
        group_id=row[1],
        sender_id=row[2],
        content=str(row[3]),
        is_deleted=bool(row[4]),
        deleted_at=row[5],
        created_at=row[6],
        within_delete_window=bool(row[7]),
    )


def soft_delete_message(connection: Any, message_id: UUID) -> datetime:
    """[BR-11, FR-CHAT-04] Soft-delete: giữ nguyên nội dung gốc trong DB cho kiểm duyệt."""
    row = connection.execute(
        """
        UPDATE group_messages
        SET is_deleted = TRUE,
            deleted_at = NOW()
        WHERE message_id = %s
        RETURNING deleted_at
        """,
        (message_id,),
    ).fetchone()
    return row[0]


def fetch_user_role_assignments(
    connection: Any,
    user_id: UUID,
) -> list[RoleAssignmentRecord]:
    rows = connection.execute(
        """
        SELECT role::text, department_id, assigned_category
        FROM user_role_assignments
        WHERE user_id = %s
        """,
        (user_id,),
    ).fetchall()
    return [
        RoleAssignmentRecord(
            role=str(row[0]),
            department_id=row[1],
            assigned_category=str(row[2]) if row[2] is not None else None,
        )
        for row in rows
    ]


def list_related_reports(
    connection: Any,
    group_id: UUID,
    message_id: UUID,
) -> list[RelatedReportRecord]:
    """[FR-CHAT-05] Truy xuất danh sách báo cáo vi phạm gắn với tin nhắn hoặc phòng học."""
    rows = connection.execute(
        """
        SELECT report_id, reporter_id, target_type::text, target_id, reason, status::text
        FROM reports
        WHERE (target_type = 'Message'::report_target_type AND target_id = %s)
           OR (target_type = 'Group'::report_target_type AND target_id = %s)
        ORDER BY created_at DESC
        """,
        (message_id, group_id),
    ).fetchall()
    return [
        RelatedReportRecord(
            report_id=row[0],
            reporter_id=row[1],
            target_type=str(row[2]),
            target_id=row[3],
            reason=str(row[4]),
            status=str(row[5]),
        )
        for row in rows
    ]


def fetch_message_record_by_id(
    connection: Any,
    params: LockMessageParams,
) -> MessageRecord | None:
    row = connection.execute(
        _BASE_MESSAGE_SELECT
        + """
          AND m.message_id = %s
        """,
        (params.window_minutes, params.group_id, params.message_id),
    ).fetchone()
    if row is None:
        return None
    return _row_to_message_record(row)


def insert_audit_log(connection: Any, entry: AuditLogInput) -> None:
    metadata_json = json.dumps(entry.metadata) if entry.metadata is not None else None
    connection.execute(
        """
        INSERT INTO audit_logs (actor_id, action, entity_type, entity_id, reason, metadata)
        VALUES (%s, %s, %s, %s, %s, %s::jsonb)
        """,
        (
            entry.actor_id,
            entry.action,
            entry.entity_type,
            entry.entity_id,
            entry.reason,
            metadata_json,
        ),
    )
