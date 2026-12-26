from dataclasses import dataclass
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status
from fastapi.concurrency import run_in_threadpool
from psycopg_pool import ConnectionPool

from app.config.db import get_db_pool
from app.modules.auth.dependencies import get_current_user
from app.modules.chat import service
from app.modules.chat.schemas import (
    DEFAULT_MESSAGE_LIMIT,
    DEFAULT_MODERATION_CONTEXT_SIZE,
    DeleteMessageInput,
    ListMessagesInput,
    MAX_MESSAGE_LIMIT,
    MAX_MODERATION_CONTEXT_SIZE,
    ModerationContextInput,
    SendMessageInput,
    SendMessageRequest,
)
from app.modules.chat.socket_service import (
    broadcast_message_deleted,
    broadcast_new_message,
)

router = APIRouter(tags=["Group Chat"])


@dataclass(frozen=True)
class ChatActorContext:
    actor_id: UUID
    pool: ConnectionPool


@dataclass(frozen=True)
class MessagePaginationQuery:
    limit: int
    before: UUID | None
    after: UUID | None


def _get_chat_context(
    current_user: dict[str, Any] = Depends(get_current_user),
    pool: ConnectionPool = Depends(get_db_pool),
) -> ChatActorContext:
    return ChatActorContext(actor_id=UUID(str(current_user["id"])), pool=pool)


def _get_pagination_query(
    limit: int = Query(default=DEFAULT_MESSAGE_LIMIT, ge=1, le=MAX_MESSAGE_LIMIT),
    before: UUID | None = Query(default=None),
    after: UUID | None = Query(default=None),
) -> MessagePaginationQuery:
    return MessagePaginationQuery(limit=limit, before=before, after=after)


@router.get("/{group_id}/messages", status_code=status.HTTP_200_OK)
def get_group_messages(
    group_id: UUID,
    query: MessagePaginationQuery = Depends(_get_pagination_query),
    ctx: ChatActorContext = Depends(_get_chat_context),
) -> dict[str, object]:
    """[FR-CHAT-01..04, OPEN-05] Lấy lịch sử tin nhắn nhóm (hỗ trợ scroll & polling)."""
    data = service.list_group_messages(
        ctx.pool,
        ListMessagesInput(
            group_id=group_id,
            viewer_id=ctx.actor_id,
            limit=query.limit,
            before_id=query.before,
            after_id=query.after,
        ),
    )
    return {
        "success": True,
        "message": "Lấy lịch sử tin nhắn nhóm thành công.",
        "data": data,
    }


@router.post("/{group_id}/messages", status_code=status.HTTP_201_CREATED)
async def send_group_message(
    group_id: UUID,
    payload: SendMessageRequest,
    ctx: ChatActorContext = Depends(_get_chat_context),
) -> dict[str, object]:
    """[FR-CHAT-01..02, BR-12] Gửi tin nhắn văn bản, lưu DB & phát realtime Socket.IO."""
    send_input = SendMessageInput(
        group_id=group_id,
        sender_id=ctx.actor_id,
        content=payload.content,
    )
    data = await run_in_threadpool(service.send_group_message, ctx.pool, send_input)
    await broadcast_new_message(str(group_id), data)
    return {
        "success": True,
        "message": "Gửi tin nhắn thành công.",
        "data": data,
    }


@router.delete("/{group_id}/messages/{message_id}", status_code=status.HTTP_200_OK)
async def delete_group_message(
    group_id: UUID,
    message_id: UUID,
    ctx: ChatActorContext = Depends(_get_chat_context),
) -> dict[str, object]:
    """[BR-11, FR-CHAT-04, OPEN-01] Xóa mềm tin nhắn chính chủ trong 15 phút đầu."""
    delete_input = DeleteMessageInput(
        group_id=group_id,
        message_id=message_id,
        actor_id=ctx.actor_id,
    )
    data = await run_in_threadpool(service.delete_group_message, ctx.pool, delete_input)
    await broadcast_message_deleted(str(group_id), data)
    return {
        "success": True,
        "message": "Thu hồi tin nhắn thành công.",
        "data": data,
    }


@dataclass(frozen=True)
class ModerationRequestContext:
    actor_id: UUID
    pool: ConnectionPool
    context_size: int


def _get_moderation_context(
    context_size: int = Query(
        default=DEFAULT_MODERATION_CONTEXT_SIZE,
        ge=0,
        le=MAX_MODERATION_CONTEXT_SIZE,
    ),
    ctx: ChatActorContext = Depends(_get_chat_context),
) -> ModerationRequestContext:
    return ModerationRequestContext(
        actor_id=ctx.actor_id,
        pool=ctx.pool,
        context_size=context_size,
    )


@router.get(
    "/{group_id}/messages/{message_id}/moderation-context",
    status_code=status.HTTP_200_OK,
)
def get_moderation_message_context(
    group_id: UUID,
    message_id: UUID,
    mod_ctx: ModerationRequestContext = Depends(_get_moderation_context),
) -> dict[str, object]:
    """[FR-CHAT-05] Truy xuất ngữ cảnh tin nhắn bị báo cáo (kể cả đã soft-delete)."""
    data = service.get_moderation_message_context(
        mod_ctx.pool,
        ModerationContextInput(
            group_id=group_id,
            message_id=message_id,
            actor_id=mod_ctx.actor_id,
            context_size=mod_ctx.context_size,
        ),
    )
    return {
        "success": True,
        "message": "Lấy ngữ cảnh tin nhắn phục vụ kiểm duyệt thành công.",
        "data": data,
    }
