from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator

MAX_MESSAGE_CONTENT_LENGTH = 2000
DEFAULT_MESSAGE_LIMIT = 30
MAX_MESSAGE_LIMIT = 100
DEFAULT_DELETE_WINDOW_MINUTES = 15
DEFAULT_MODERATION_CONTEXT_SIZE = 5
MAX_MODERATION_CONTEXT_SIZE = 20
MIN_VALID_ACTIVITY_LENGTH = 5
VALID_ACTIVITY_COOLDOWN_SECONDS = 5
VALID_ACTIVITY_DUPLICATE_WINDOW_MINUTES = 5
OPEN_MODERATION_REPORT_STATUSES = ("New", "In Review", "Escalated")


class SendMessageRequest(BaseModel):
    """[FR-CHAT-01] Payload gửi tin nhắn văn bản vào phòng học."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    content: str = Field(
        validation_alias=AliasChoices("content", "message"),
    )

    @field_validator("content", mode="before")
    @classmethod
    def validate_content(cls, value: object) -> str:
        if not isinstance(value, str):
            raise ValueError("Nội dung tin nhắn (content) phải là chuỗi.")
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Nội dung tin nhắn không được để trống.")
        if len(cleaned) > MAX_MESSAGE_CONTENT_LENGTH:
            raise ValueError(
                f"Nội dung tin nhắn tối đa {MAX_MESSAGE_CONTENT_LENGTH} ký tự."
            )
        return cleaned


@dataclass(frozen=True)
class GroupInfo:
    group_id: UUID
    status: str
    department_id: UUID | None


@dataclass(frozen=True)
class ActiveSenderInfo:
    user_id: UUID
    full_name: str
    avatar_url: str | None
    group_role: str


@dataclass(frozen=True)
class RoleAssignmentRecord:
    role: str
    department_id: UUID | None
    assigned_category: str | None


@dataclass(frozen=True)
class RelatedReportRecord:
    report_id: UUID
    reporter_id: UUID
    target_type: str
    target_id: UUID
    reason: str
    status: str


@dataclass(frozen=True)
class RecentSenderMessage:
    content: str
    within_burst_cooldown: bool
    within_duplicate_window: bool


@dataclass(frozen=True)
class MessageCursor:
    message_id: UUID
    created_at: datetime


@dataclass(frozen=True)
class MessageRecord:
    message_id: UUID
    group_id: UUID
    sender_id: UUID
    sender_name: str
    sender_avatar_url: str | None
    sender_group_role: str | None
    sender_is_active_member: bool
    content: str
    is_deleted: bool
    deleted_at: datetime | None
    created_at: datetime
    within_delete_window: bool


@dataclass(frozen=True)
class LockedMessage:
    message_id: UUID
    group_id: UUID
    sender_id: UUID
    content: str
    is_deleted: bool
    deleted_at: datetime | None
    created_at: datetime
    within_delete_window: bool


@dataclass(frozen=True)
class ListMessagesInput:
    group_id: UUID
    viewer_id: UUID
    limit: int = DEFAULT_MESSAGE_LIMIT
    before_id: UUID | None = None
    after_id: UUID | None = None


@dataclass(frozen=True)
class SendMessageInput:
    group_id: UUID
    sender_id: UUID
    content: str
    file_url: str | None = None


@dataclass(frozen=True)
class InsertMessageParams:
    group_id: UUID
    sender_id: UUID
    content: str


@dataclass(frozen=True)
class DeleteMessageInput:
    group_id: UUID
    message_id: UUID
    actor_id: UUID


@dataclass(frozen=True)
class LockMessageParams:
    group_id: UUID
    message_id: UUID
    window_minutes: int


@dataclass(frozen=True)
class ModerationContextInput:
    group_id: UUID
    message_id: UUID
    actor_id: UUID
    context_size: int = DEFAULT_MODERATION_CONTEXT_SIZE


@dataclass(frozen=True)
class MessageQueryParams:
    group_id: UUID
    window_minutes: int
    limit: int
    cursor: MessageCursor | None = None
    direction: str = "latest"


@dataclass(frozen=True)
class ModerationAuthContext:
    group: GroupInfo
    target: MessageRecord
    actor_id: UUID
    assignments: tuple[RoleAssignmentRecord, ...] = ()


@dataclass(frozen=True)
class AuditLogInput:
    actor_id: UUID
    action: str
    entity_type: str
    entity_id: UUID
    reason: str | None = None
    metadata: dict[str, Any] | None = None
