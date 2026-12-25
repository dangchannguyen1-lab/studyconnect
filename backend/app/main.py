import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
import logging

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import psycopg
from psycopg_pool import ConnectionPool
import socketio

from app.config.db import check_database_connection, create_pool
from app.config.env import settings
from app.middlewares.error_handler import register_error_handlers
from app.modules.admin_groups.controller import router as admin_groups_router
from app.modules.admin_users.routes import router as admin_users_router
from app.modules.auth.routes import router as auth_router
from app.modules.chat.routes import router as chat_router
from app.modules.chat.socket_service import sio
from app.modules.contributions.routes import router as contributions_router
from app.modules.group_members.routes import router as group_members_router
from app.modules.notifications.controller import router as notifications_router
from app.modules.reports.routes import moderation_router, reports_router
from app.modules.storage.routes import router as storage_router
from app.modules.students.routes import router as students_router
from app.modules.study_groups.routes import router as study_groups_router
from app.modules.waitlist.controller import router as internal_cron_router
from app.modules.waitlist.cron import run_waitlist_cron_loop

logger = logging.getLogger(__name__)


def _start_waitlist_cron(
    pool: ConnectionPool | None,
) -> tuple[asyncio.Event, asyncio.Task[None]] | None:
    if pool is None or not settings.waitlist_cron_enabled or settings.app_env == "test":
        return None
    stop_event = asyncio.Event()
    task = asyncio.create_task(
        run_waitlist_cron_loop(pool, settings.waitlist_cron_interval_seconds, stop_event)
    )
    return stop_event, task


async def _stop_waitlist_cron(
    cron_handle: tuple[asyncio.Event, asyncio.Task[None]] | None,
) -> None:
    if cron_handle is None:
        return
    stop_event, task = cron_handle
    stop_event.set()
    try:
        await asyncio.wait_for(task, timeout=5.0)
    except (asyncio.TimeoutError, asyncio.CancelledError):
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


def _init_db_pool() -> ConnectionPool | None:
    pool: ConnectionPool | None = None
    try:
        if settings.db_optional_on_startup and settings.app_env != "production":
            # Thử kết nối nhanh (2s) để tránh create_pool() retry 30s khi dev/test chưa bật PostgreSQL
            with psycopg.connect(settings.database_url, connect_timeout=2) as probe_conn:
                probe_conn.execute("SELECT 1")
        pool = create_pool()
        check_database_connection(pool)
        return pool
    except Exception as exc:
        if pool is not None:
            pool.close()
        if settings.db_optional_on_startup and settings.app_env != "production":
            logger.warning(
                "Không thể kết nối PostgreSQL khi khởi động (%s). "
                "Các API phụ thuộc DB sẽ báo 503 cho đến khi bật DB.",
                exc,
            )
            return None
        raise


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    pool = _init_db_pool()
    app.state.db_pool = pool
    cron_handle = _start_waitlist_cron(pool)
    try:
        yield
    finally:
        try:
            await _stop_waitlist_cron(cron_handle)
        finally:
            if pool is not None:
                pool.close()


fastapi_app = FastAPI(title="StudyConnect API", lifespan=lifespan)

cors_origins = settings.get_cors_origins()
# Không bật allow_credentials=True khi origin là wildcard ["*"] (theo chuẩn CORS)
fastapi_app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials=("*" not in cors_origins),
    allow_methods=["*"],
    allow_headers=["*"],
)

register_error_handlers(fastapi_app)
fastapi_app.include_router(auth_router, prefix="/api/auth")
fastapi_app.include_router(admin_groups_router, prefix="/api/admin/study-groups")
fastapi_app.include_router(admin_users_router, prefix="/api/admin/users")
fastapi_app.include_router(internal_cron_router, prefix="/api/internal/cron")
fastapi_app.include_router(notifications_router, prefix="/api/notifications")
fastapi_app.include_router(reports_router, prefix="/api/reports")
fastapi_app.include_router(moderation_router, prefix="/api/moderation/reports")
fastapi_app.include_router(storage_router, prefix="/api/upload")
fastapi_app.include_router(students_router, prefix="/api/students")
fastapi_app.include_router(study_groups_router, prefix="/api/study-groups")
fastapi_app.include_router(group_members_router, prefix="/api/study-groups")
fastapi_app.include_router(chat_router, prefix="/api/study-groups")
fastapi_app.include_router(contributions_router, prefix="/api/study-groups")


@fastapi_app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


# Bọc FastAPI bên trong ASGIApp của Socket.IO để HTTP API và WebSocket chạy chung một cổng
app = socketio.ASGIApp(sio, other_asgi_app=fastapi_app)
