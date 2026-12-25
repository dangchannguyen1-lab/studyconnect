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
    _should_record_chat_signal,
    broadcast_message_deleted,
    broadcast_new_message,
)

router = APIRouter(tags=["Group Chat"])


@router.get("/{group_id}/messages", status_code=status.HTTP_200_OK)
def get_group_messages(
    group_id: UUID,
    limit: int = Query(default=DEFAULT_MESSAGE_LIMIT, ge=1, le=MAX_MESSAGE_LIMIT),
    before: UUID | None = Query(default=None),
    after: UUID | None = Query(default=None),
    current_user: dict[str, Any] = Depends(get_current_user),
    pool: ConnectionPool = Depends(get_db_pool),
) -> dict[str, object]:
    """[FR-CHAT-01..04, OPEN-05] Lấy lịch sử tin nhắn nhóm (hỗ trợ scroll & polling)."""
    data = service.list_group_messages(
        pool,
        ListMessagesInput(
            group_id=group_id,
            viewer_id=UUID(str(current_user["id"])),
            limit=limit,
            before_id=before,
            after_id=after,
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
    current_user: dict[str, Any] = Depends(get_current_user),
    pool: ConnectionPool = Depends(get_db_pool),
) -> dict[str, object]:
    """[FR-CHAT-01..02, BR-12] Gửi tin nhắn văn bản, lưu DB & phát realtime Socket.IO."""
    send_input = SendMessageInput(
        group_id=group_id,
        sender_id=UUID(str(current_user["id"])),
        content=payload.content,
    )
    is_valid_activity = _should_record_chat_signal(
        str(group_id),
        str(send_input.sender_id),
        payload.content,
    )
    data = await run_in_threadpool(
        lambda: service.send_group_message(
            pool,
            send_input,
            counts_as_valid_activity=is_valid_activity,
        )
    )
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
    current_user: dict[str, Any] = Depends(get_current_user),
    pool: ConnectionPool = Depends(get_db_pool),
) -> dict[str, object]:
    """[BR-11, FR-CHAT-04, OPEN-01] Xóa mềm tin nhắn của chính mình trong 15 phút đầu."""
    delete_input = DeleteMessageInput(
        group_id=group_id,
        message_id=message_id,
        actor_id=UUID(str(current_user["id"])),
    )
    data = await run_in_threadpool(service.delete_group_message, pool, delete_input)
    await broadcast_message_deleted(str(group_id), data)
    return {
        "success": True,
        "message": "Thu hồi tin nhắn thành công.",
        "data": data,
    }


@router.get(
    "/{group_id}/messages/{message_id}/moderation-context",
    status_code=status.HTTP_200_OK,
)
def get_moderation_message_context(
    group_id: UUID,
    message_id: UUID,
    context_size: int = Query(
        default=DEFAULT_MODERATION_CONTEXT_SIZE,
        ge=0,
        le=MAX_MODERATION_CONTEXT_SIZE,
    ),
    current_user: dict[str, Any] = Depends(get_current_user),
    pool: ConnectionPool = Depends(get_db_pool),
) -> dict[str, object]:
    """[FR-CHAT-05] Truy xuất ngữ cảnh tin nhắn bị báo cáo (kể cả đã soft-delete)."""
    data = service.get_moderation_message_context(
        pool,
        ModerationContextInput(
            group_id=group_id,
            message_id=message_id,
            actor_id=UUID(str(current_user["id"])),
            context_size=context_size,
        ),
    )
    return {
        "success": True,
        "message": "Lấy ngữ cảnh tin nhắn phục vụ kiểm duyệt thành công.",
        "data": data,
    }
