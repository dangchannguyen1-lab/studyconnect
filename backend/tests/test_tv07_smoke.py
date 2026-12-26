import asyncio
from datetime import datetime, timedelta, timezone
import io
import os
import socket
import threading
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4
import zipfile

os.environ.setdefault("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/studyconnect")
os.environ.setdefault("DB_OPTIONAL_ON_STARTUP", "true")
os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret-key-at-least-32-chars-for-tv07")

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.testclient import TestClient
import httpx
import jwt
import psycopg
from psycopg import errors as pg_errors
from pydantic import ValidationError
import socketio
import uvicorn

from app.config.db import get_db_pool
from app.config.env import Settings, settings
from app.main import app, fastapi_app
from app.middlewares.upload_security import has_valid_magic_bytes
from app.modules.chat import socket_service


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _build_minimal_docx() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", "<Types/>")
        archive.writestr("word/document.xml", "<w:document/>")
    return buf.getvalue()


def _build_plain_zip() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("readme.txt", "not a docx")
    return buf.getvalue()


class _FakeResult:
    def __init__(
        self,
        row: tuple[object, ...] | None = None,
        rows: list[tuple[object, ...]] | None = None,
    ) -> None:
        self._row = row
        self._rows = rows

    def fetchone(self) -> tuple[object, ...] | None:
        if self._rows is not None:
            return self._rows[0] if self._rows else None
        return self._row

    def fetchall(self) -> list[tuple[object, ...]]:
        if self._rows is not None:
            return list(self._rows)
        return [self._row] if self._row is not None else []


class _FakeTransaction:
    def __enter__(self) -> "_FakeTransaction":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        return None


class _FakeConnection:
    def __init__(self, handler) -> None:
        self._handler = handler
        self.calls: list[tuple[str, object]] = []

    def __enter__(self) -> "_FakeConnection":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        return None

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction()

    def execute(self, query: str, params: object = None) -> _FakeResult:
        self.calls.append((query, params))
        result = self._handler(query, params)
        if isinstance(result, list):
            return _FakeResult(rows=result)
        return _FakeResult(row=result)


class _FakePool:
    def __init__(self, handler) -> None:
        self.connection_obj = _FakeConnection(handler)

    def connection(self) -> _FakeConnection:
        return self.connection_obj


class TestConfigAndCors(unittest.TestCase):
    def test_production_blocks_wildcard_cors(self) -> None:
        for origin in ("*", "http://localhost:5173,*"):
            with self.assertRaises(ValidationError):
                Settings(
                    _env_file=None,
                    app_env="production",
                    database_url="postgresql://user:pass@localhost:5432/db",
                    jwt_secret_key="test-jwt-secret-key-at-least-32-chars",
                    otp_delivery="smtp",
                    smtp_host="smtp.example.com",
                    smtp_from="no-reply@example.com",
                    cors_origin=origin,
                )

    def test_cors_wildcard_disables_credentials(self) -> None:
        mixed_settings = Settings(
            _env_file=None,
            app_env="development",
            database_url="postgresql://user:pass@localhost:5432/db",
            jwt_secret_key="test-jwt-secret-key-at-least-32-chars",
            cors_origin="http://localhost:5173,*",
        )
        origins = mixed_settings.get_cors_origins()
        self.assertEqual(origins, ["*"])

        probe_app = FastAPI()
        probe_app.add_middleware(
            CORSMiddleware,
            allow_origins=origins,
            allow_credentials=("*" not in origins),
            allow_methods=["*"],
            allow_headers=["*"],
        )

        @probe_app.get("/ping")
        def _ping() -> dict[str, bool]:
            return {"ok": True}

        with TestClient(probe_app) as client:
            res = client.get("/ping", headers={"Origin": "https://evil.example"})
            self.assertEqual(res.status_code, 200)
            self.assertEqual(res.headers.get("access-control-allow-origin"), "*")
            self.assertIsNone(res.headers.get("access-control-allow-credentials"))

    def test_optional_db_startup_probes_fast_without_create_pool(self) -> None:
        with (
            patch("app.main.psycopg.connect", side_effect=psycopg.OperationalError("db down")),
            patch("app.main.create_pool") as mock_create_pool,
        ):
            with TestClient(fastapi_app) as client:
                res = client.get("/health")
                self.assertEqual(res.status_code, 200)
                mock_create_pool.assert_not_called()
                self.assertIsNone(fastapi_app.state.db_pool)


class TestUploadAndStorage(unittest.TestCase):
    def setUp(self) -> None:
        self._connect_patch = patch(
            "app.main.psycopg.connect",
            side_effect=psycopg.OperationalError("db down"),
        )
        self._pool_patch = patch("app.main.create_pool")
        self._connect_patch.start()
        self._pool_patch.start()

    def tearDown(self) -> None:
        self._pool_patch.stop()
        self._connect_patch.stop()
    def test_rejects_invalid_and_spoofed_files(self) -> None:
        with TestClient(fastapi_app) as client:
            txt_res = client.post(
                "/api/upload",
                files={"file": ("note.txt", b"hello", "text/plain")},
            )
            self.assertEqual(txt_res.status_code, 400)

            spoof_jpg = client.post(
                "/api/upload",
                files={"file": ("fake.jpg", b"#!/bin/sh\nrm -rf", "image/jpeg")},
            )
            self.assertEqual(spoof_jpg.status_code, 400)

            docx_mime = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            fake_docx = client.post(
                "/api/upload",
                files={"file": ("fake.docx", _build_plain_zip(), docx_mime)},
            )
            self.assertEqual(fake_docx.status_code, 400)

            big_png = b"\x89PNG\r\n\x1a\n" + b"\x00" * (5 * 1024 * 1024)
            big_res = client.post(
                "/api/upload",
                files={"file": ("big.png", big_png, "image/png")},
            )
            self.assertEqual(big_res.status_code, 413)

    def test_magic_bytes_helpers(self) -> None:
        self.assertTrue(has_valid_magic_bytes(b"\xff\xd8\xff\xe0", ".jpg"))
        self.assertTrue(has_valid_magic_bytes(b"\x89PNG\r\n\x1a\n", ".png"))
        self.assertFalse(has_valid_magic_bytes(b"\x89PNG\x00\x00\x00\x00", ".png"))
        self.assertTrue(has_valid_magic_bytes(b"RIFF1234WEBP", ".webp"))
        self.assertTrue(has_valid_magic_bytes(b"%PDF-1.7", ".pdf"))
        self.assertTrue(has_valid_magic_bytes(_build_minimal_docx(), ".docx"))
        self.assertFalse(has_valid_magic_bytes(_build_plain_zip(), ".docx"))

    def test_cloudinary_503_when_unconfigured(self) -> None:
        with patch("app.modules.storage.service.is_cloudinary_configured", return_value=False):
            with TestClient(fastapi_app) as client:
                res = client.post(
                    "/api/upload",
                    files={"file": ("avatar.png", b"\x89PNG\r\n\x1a\n1234", "image/png")},
                )
                self.assertEqual(res.status_code, 503)
                self.assertEqual(res.json()["errorCode"], "STORAGE_NOT_CONFIGURED")

    def test_cloudinary_201_sanitizes_name_strips_charset_and_sets_timeout(self) -> None:
        captured_kwargs: dict[str, object] = {}

        def fake_upload(_stream: object, **kwargs: object) -> dict[str, object]:
            captured_kwargs.update(kwargs)
            return {
                "secure_url": "https://res.cloudinary.com/demo/image/upload/avatar.png",
                "public_id": "studyconnect/uploads/uuid",
                "resource_type": "image",
            }

        with (
            patch("app.modules.storage.service.is_cloudinary_configured", return_value=True),
            patch("app.modules.storage.service.configure_cloudinary"),
            patch("app.modules.storage.service.cloudinary.uploader.upload", side_effect=fake_upload),
        ):
            with TestClient(fastapi_app) as client:
                res = client.post(
                    "/api/upload",
                    files={
                        "file": (
                            "../../secret/avatar.png",
                            b"\x89PNG\r\n\x1a\n1234",
                            "image/png; charset=utf-8",
                        )
                    },
                )
                self.assertEqual(res.status_code, 201)
                self.assertEqual(res.json()["data"]["originalName"], "avatar.png")
                self.assertEqual(captured_kwargs.get("timeout"), 15)

    def test_cloudinary_502_hides_internal_exception_and_missing_url(self) -> None:
        with (
            patch("app.modules.storage.service.is_cloudinary_configured", return_value=True),
            patch("app.modules.storage.service.configure_cloudinary"),
            patch(
                "app.modules.storage.service.cloudinary.uploader.upload",
                side_effect=RuntimeError("internal-api-secret-leak"),
            ),
        ):
            with TestClient(fastapi_app) as client:
                res = client.post(
                    "/api/upload",
                    files={"file": ("avatar.png", b"\x89PNG\r\n\x1a\n1234", "image/png")},
                )
                self.assertEqual(res.status_code, 502)
                self.assertEqual(res.json()["errorCode"], "UPLOAD_FAILED")
                self.assertNotIn("internal-api-secret-leak", res.text)

        with (
            patch("app.modules.storage.service.is_cloudinary_configured", return_value=True),
            patch("app.modules.storage.service.configure_cloudinary"),
            patch("app.modules.storage.service.cloudinary.uploader.upload", return_value={}),
        ):
            with TestClient(fastapi_app) as client:
                res = client.post(
                    "/api/upload",
                    files={"file": ("avatar.png", b"\x89PNG\r\n\x1a\n1234", "image/png")},
                )
                self.assertEqual(res.status_code, 502)


class TestStudentProfilesPostgreSQL(unittest.TestCase):
    def setUp(self) -> None:
        self._connect_patch = patch(
            "app.main.psycopg.connect",
            side_effect=psycopg.OperationalError("db down"),
        )
        self._pool_patch = patch("app.main.create_pool")
        self._connect_patch.start()
        self._pool_patch.start()

    def tearDown(self) -> None:
        fastapi_app.dependency_overrides.clear()
        self._pool_patch.stop()
        self._connect_patch.stop()

    def test_get_profile_200_404_and_invalid_uuid(self) -> None:
        uid = uuid4()
        dept_id = uuid4()
        now = datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc)

        def handler(query: str, params: object) -> tuple[object, ...] | None:
            if "FROM users u" in query and params == (uid,):
                return (
                    uid,
                    "sv@student.hcmus.edu.vn",
                    "Nguyễn Minh Tuấn",
                    "https://example.com/a.png",
                    "25120001",
                    dept_id,
                    "Công nghệ thông tin",
                    2025,
                    "Sinh viên năm nhất",
                    {"show_student_code": True, "show_bio": True},
                    now,
                )
            return None

        fastapi_app.dependency_overrides[get_db_pool] = lambda: _FakePool(handler)

        with TestClient(fastapi_app) as client:
            ok_res = client.get(f"/api/students/profile/{uid}")
            self.assertEqual(ok_res.status_code, 200)
            body = ok_res.json()
            self.assertEqual(body["message"], "Lấy thông tin hồ sơ sinh viên thành công.")
            self.assertEqual(body["data"]["departmentId"], str(dept_id))
            self.assertEqual(body["data"]["cohortYear"], 2025)
            self.assertEqual(
                body["data"]["privacySettings"],
                {"showStudentCode": True, "showBio": True},
            )

            missing_res = client.get(f"/api/students/profile/{uuid4()}")
            self.assertEqual(missing_res.status_code, 404)
            self.assertEqual(missing_res.json()["errorCode"], "STUDENT_NOT_FOUND")

            bad_uuid = client.get("/api/students/profile/not-a-uuid")
            self.assertEqual(bad_uuid.status_code, 400)

    def test_put_profile_validation_and_db_constraints(self) -> None:
        uid = uuid4()
        dept_id = uuid4()
        now = datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc)
        fake_pool = _FakePool(lambda *_args: None)
        fastapi_app.dependency_overrides[get_db_pool] = lambda: fake_pool

        with TestClient(fastapi_app) as client:
            self.assertEqual(
                client.put(f"/api/students/profile/{uid}", json={"fullName": "   "}).status_code,
                400,
            )
            self.assertEqual(
                client.put(
                    f"/api/students/profile/{uid}",
                    json={"fullName": "A", "avatarUrl": "javascript:alert(1)"},
                ).status_code,
                400,
            )
            self.assertEqual(
                client.put(
                    f"/api/students/profile/{uid}",
                    json={"fullName": "A", "studentCode": "X" * 31},
                ).status_code,
                400,
            )

        def ok_handler(query: str, _params: object) -> tuple[object, ...] | None:
            if "FROM users" in query:
                return (uid, "sv@student.hcmus.edu.vn", None)
            if "FROM student_profiles" in query:
                return None
            if "INSERT INTO student_profiles" in query:
                return (now,)
            return None

        ok_pool = _FakePool(ok_handler)
        fastapi_app.dependency_overrides[get_db_pool] = lambda: ok_pool
        with TestClient(fastapi_app) as client:
            res = client.put(
                f"/api/students/profile/{uid}",
                json={
                    "fullName": "Nguyễn Minh Tuấn",
                    "studentCode": "   ",
                    "departmentId": str(dept_id),
                    "cohortYear": 2025,
                    "privacySettings": {"showStudentCode": True, "showBio": False},
                },
            )
            self.assertEqual(res.status_code, 200)
            self.assertIsNone(res.json()["data"]["studentCode"])
            insert_calls = [
                params for query, params in ok_pool.connection_obj.calls if "INSERT INTO student_profiles" in query
            ]
            self.assertEqual(len(insert_calls), 1)
            self.assertIsNone(insert_calls[0][1])

        def unique_err_handler(query: str, _params: object) -> tuple[object, ...] | None:
            if "FROM users" in query:
                return (uid, "sv@student.hcmus.edu.vn", None)
            if "INSERT INTO student_profiles" in query:
                raise pg_errors.UniqueViolation("duplicate key")
            return None

        fastapi_app.dependency_overrides[get_db_pool] = lambda: _FakePool(unique_err_handler)
        with TestClient(fastapi_app) as client:
            dup_res = client.put(
                f"/api/students/profile/{uid}",
                json={"fullName": "Nguyễn Minh Tuấn", "studentCode": "25120001"},
            )
            self.assertEqual(dup_res.status_code, 409)
            self.assertEqual(dup_res.json()["errorCode"], "STUDENT_CODE_ALREADY_EXISTS")

        def fk_err_handler(query: str, _params: object) -> tuple[object, ...] | None:
            if "FROM users" in query:
                return (uid, "sv@student.hcmus.edu.vn", None)
            if "INSERT INTO student_profiles" in query:
                raise pg_errors.ForeignKeyViolation("invalid department")
            return None

        fastapi_app.dependency_overrides[get_db_pool] = lambda: _FakePool(fk_err_handler)
        with TestClient(fastapi_app) as client:
            fk_res = client.put(
                f"/api/students/profile/{uid}",
                json={"fullName": "Nguyễn Minh Tuấn", "departmentId": str(uuid4())},
            )
            self.assertEqual(fk_res.status_code, 400)
            self.assertEqual(fk_res.json()["errorCode"], "INVALID_DEPARTMENT")

    def test_put_profile_partial_privacy_settings_preserves_existing_keys(self) -> None:
        uid = uuid4()
        now = datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc)

        def partial_handler(query: str, _params: object) -> tuple[object, ...] | None:
            if "FROM users" in query:
                return (uid, "sv@student.hcmus.edu.vn", None)
            if "FROM student_profiles" in query:
                return (
                    "25120001",
                    None,
                    "CNTT",
                    2025,
                    "Bio cũ",
                    {"show_student_code": True, "show_bio": True},
                )
            if "INSERT INTO student_profiles" in query:
                return (now,)
            return None

        partial_pool = _FakePool(partial_handler)
        fastapi_app.dependency_overrides[get_db_pool] = lambda: partial_pool
        with TestClient(fastapi_app) as client:
            res = client.put(
                f"/api/students/profile/{uid}",
                json={
                    "fullName": "Nguyễn Minh Tuấn",
                    "privacySettings": {"showBio": False},
                },
            )
            self.assertEqual(res.status_code, 200)
            self.assertEqual(
                res.json()["data"]["privacySettings"],
                {"showStudentCode": True, "showBio": False},
            )
            insert_calls = [
                params
                for query, params in partial_pool.connection_obj.calls
                if "INSERT INTO student_profiles" in query
            ]
            self.assertEqual(
                insert_calls[0][6].obj,
                {"show_student_code": True, "show_bio": False},
            )


def _sign_smoke_jwt(user_id: UUID, email: str) -> str:
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            "sub": str(user_id),
            "email": email,
            "role": "Student",
            "iat": int(now.timestamp()),
            "exp": int((now + timedelta(minutes=30)).timestamp()),
        },
        settings.jwt_secret_key,
        algorithm=settings.jwt_algorithm,
    )


class TestSocketIOAndASGIApp(unittest.IsolatedAsyncioTestCase):
    async def test_health_when_db_down_and_socket_fails_closed(self) -> None:
        socket_service._room_messages.clear()
        fastapi_app.dependency_overrides.clear()
        port = _find_free_port()
        with (
            patch("app.main.psycopg.connect", side_effect=psycopg.OperationalError("db down")),
            patch("app.main.create_pool"),
        ):
            config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
            server = uvicorn.Server(config)
            thread = threading.Thread(target=server.run, daemon=True)
            thread.start()

            for _ in range(50):
                if server.started:
                    break
                await asyncio.sleep(0.1)
            self.assertTrue(server.started)

            base_url = f"http://127.0.0.1:{port}"
            client = socketio.AsyncClient()
            try:
                async with httpx.AsyncClient() as http_client:
                    health_res = await http_client.get(f"{base_url}/health")
                    self.assertEqual(health_res.status_code, 200)

                token = _sign_smoke_jwt(uuid4(), "sv1@student.hcmus.edu.vn")
                with self.assertRaises(socketio.exceptions.ConnectionError):
                    await client.connect(
                        base_url,
                        transports=["websocket"],
                        auth={"token": token},
                    )
            finally:
                if client.connected:
                    await client.disconnect()
                server.should_exit = True
                thread.join(timeout=5)

    async def test_realtime_security_and_chat_flow(self) -> None:
        socket_service._room_messages.clear()
        socket_service._room_user_sids.clear()
        socket_service._sid_room_users.clear()

        user_a = uuid4()
        user_b = uuid4()
        user_poll = uuid4()
        outsider = uuid4()
        room_math = uuid4()
        room_poll = uuid4()
        room_other = uuid4()

        users = {
            user_a: (user_a, "sv1@student.hcmus.edu.vn", "Minh Tuấn", "Active"),
            user_b: (user_b, "sv2@student.hcmus.edu.vn", "Thảo Vy", "Active"),
            user_poll: (user_poll, "sv3@student.hcmus.edu.vn", "Polling User", "Active"),
            outsider: (outsider, "outsider@student.hcmus.edu.vn", "Người Ngoài", "Active"),
        }
        memberships = {
            (room_math, user_a),
            (room_math, user_b),
            (room_poll, user_poll),
        }

        def _handler(query: str, params: object) -> object:
            sql = " ".join(query.split())
            args = tuple(params) if isinstance(params, (tuple, list)) else ()
            if "FROM users WHERE user_id = %s" in sql:
                return users.get(args[0])
            if "FROM user_role_assignments" in sql:
                return ("Student", None)
            if "FROM student_profiles WHERE user_id = %s" in sql:
                return (None,)
            if "FROM study_groups WHERE group_id = %s" in sql:
                return (args[0], "Active", None)
            if "SELECT u.user_id, u.full_name, u.avatar_url, gm.group_role::text FROM group_memberships gm" in sql:
                if (args[0], args[1]) in memberships and args[1] in users:
                    user = users[args[1]]
                    return (user[0], user[2], None, "Member")
                return None
            if "FROM group_memberships gm JOIN users u" in sql:
                return (1,) if (args[0], args[1]) in memberships else None
            if "FROM system_configs WHERE config_key = %s" in sql:
                return ("15",)
            if "FROM group_messages m JOIN users u" in sql:
                return []
            if "INSERT INTO group_messages" in sql:
                return (uuid4(), datetime.now(timezone.utc))
            return None

        fake_pool = _FakePool(_handler)
        fastapi_app.dependency_overrides[get_db_pool] = lambda: fake_pool
        port = _find_free_port()

        with (
            patch("app.main.psycopg.connect", side_effect=psycopg.OperationalError("db down")),
            patch("app.main.create_pool"),
        ):
            config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
            server = uvicorn.Server(config)
            thread = threading.Thread(target=server.run, daemon=True)
            thread.start()

            for _ in range(50):
                if server.started:
                    break
                await asyncio.sleep(0.1)
            self.assertTrue(server.started)

            base_url = f"http://127.0.0.1:{port}"
            client_unauth = socketio.AsyncClient()
            client_a = socketio.AsyncClient()
            client_b = socketio.AsyncClient()
            client_outsider = socketio.AsyncClient()
            client_poll = socketio.AsyncClient()

            joined_a = asyncio.Event()
            joined_b = asyncio.Event()
            joined_poll = asyncio.Event()
            error_events_a: list[dict[str, object]] = []
            error_event_a = asyncio.Event()
            error_events_outsider: list[dict[str, object]] = []
            error_event_outsider = asyncio.Event()
            typing_events_b: list[dict[str, object]] = []
            typing_event_b = asyncio.Event()
            received_a: dict[str, object] = {}
            received_b: dict[str, object] = {}
            received_poll: dict[str, object] = {}
            msg_event_a = asyncio.Event()
            msg_event_b = asyncio.Event()
            msg_event_poll = asyncio.Event()

            @client_a.on("joined_room")
            async def _on_joined_a(_data: object) -> None:
                joined_a.set()

            @client_b.on("joined_room")
            async def _on_joined_b(_data: object) -> None:
                joined_b.set()

            @client_poll.on("joined_room")
            async def _on_joined_poll(_data: object) -> None:
                joined_poll.set()

            @client_a.on("chat_error")
            async def _on_err_a(data: dict[str, object]) -> None:
                error_events_a.append(data)
                error_event_a.set()

            @client_outsider.on("chat_error")
            async def _on_err_outsider(data: dict[str, object]) -> None:
                error_events_outsider.append(data)
                error_event_outsider.set()

            @client_b.on("typing")
            async def _on_typing_b(data: dict[str, object]) -> None:
                typing_events_b.append(data)
                typing_event_b.set()

            @client_a.on("receive_message")
            async def _on_msg_a(data: dict[str, object]) -> None:
                received_a.update(data)
                msg_event_a.set()

            @client_b.on("receive_message")
            async def _on_msg_b(data: dict[str, object]) -> None:
                received_b.update(data)
                msg_event_b.set()

            @client_poll.on("receive_message")
            async def _on_msg_poll(data: dict[str, object]) -> None:
                received_poll.update(data)
                msg_event_poll.set()

            try:
                # 0. Chặn kết nối thiếu JWT hoặc JWT sai chữ ký (Fail-Closed)
                with self.assertRaises(socketio.exceptions.ConnectionError):
                    await client_unauth.connect(base_url, transports=["websocket"])
                with self.assertRaises(socketio.exceptions.ConnectionError):
                    await client_unauth.connect(
                        base_url,
                        transports=["websocket"],
                        auth={"token": "invalid.jwt.token"},
                    )

                token_a = _sign_smoke_jwt(user_a, "sv1@student.hcmus.edu.vn")
                token_b = _sign_smoke_jwt(user_b, "sv2@student.hcmus.edu.vn")
                token_outsider = _sign_smoke_jwt(outsider, "outsider@student.hcmus.edu.vn")
                token_poll = _sign_smoke_jwt(user_poll, "sv3@student.hcmus.edu.vn")

                await client_a.connect(base_url, transports=["websocket"], auth={"token": token_a})
                await client_b.connect(
                    base_url,
                    transports=["websocket"],
                    headers={"Authorization": f"Bearer {token_b}"},
                )
                await client_outsider.connect(
                    base_url,
                    transports=["websocket"],
                    auth={"token": token_outsider},
                )

                # 1. Chưa join_room thì không thể gửi tin nhắn vào phòng
                await client_a.emit(
                    "send_message",
                    {"roomId": str(room_math), "content": "Inject!"},
                )
                await asyncio.wait_for(error_event_a.wait(), timeout=5)
                self.assertIn("chưa tham gia", str(error_events_a[-1]["message"]))
                error_event_a.clear()

                # 2. Người không phải thành viên bị chặn join_room
                await client_outsider.emit("join_room", str(room_math))
                await asyncio.wait_for(error_event_outsider.wait(), timeout=5)
                self.assertEqual(error_events_outsider[-1].get("errorCode"), "NOT_GROUP_MEMBER")
                self.assertIn("không phải thành viên", str(error_events_outsider[-1]["message"]))

                # 3. Join phòng hợp lệ (hỗ trợ cả chuỗi str UUID viết hoa)
                await client_a.emit("join_room", str(room_math).upper())
                await client_b.emit("join_room", {"roomId": str(room_math)})
                await asyncio.wait_for(asyncio.gather(joined_a.wait(), joined_b.wait()), timeout=5)

                # 4. Chặn XSS javascript: URL và timestamp quá dài
                await client_a.emit(
                    "send_message",
                    {"roomId": str(room_math), "fileUrl": "javascript:alert(1)"},
                )
                await asyncio.wait_for(error_event_a.wait(), timeout=5)
                self.assertIn("http/https", str(error_events_a[-1]["message"]))
                error_event_a.clear()

                await client_a.emit(
                    "send_message",
                    {"roomId": str(room_math), "content": "Valid text", "timestamp": "2" * 65},
                )
                await asyncio.wait_for(error_event_a.wait(), timeout=5)
                self.assertIn("timestamp", str(error_events_a[-1]["message"]))
                error_event_a.clear()

                # 5. Bỏ qua isTyping="false", phát isTyping=True với danh tính từ JWT session (chống spoof)
                await client_a.emit(
                    "typing",
                    {"roomId": str(room_math), "isTyping": "false"},
                )
                await client_a.emit(
                    "typing",
                    {
                        "roomId": str(room_math),
                        "senderId": str(user_b),
                        "senderName": "Kẻ Giả Mạo",
                        "isTyping": True,
                    },
                )
                await asyncio.wait_for(typing_event_b.wait(), timeout=5)
                self.assertEqual(len(typing_events_b), 1)
                self.assertEqual(typing_events_b[0]["senderId"], str(user_a))
                self.assertEqual(typing_events_b[0]["senderName"], "Minh Tuấn")

                # 6. Chuẩn hóa fileUrl="   " -> bỏ qua & ghép fileUrl vào content nhất quán với DB reload
                await client_a.emit(
                    "send_message",
                    {
                        "senderId": str(user_b),
                        "senderName": "Kẻ Giả Mạo",
                        "roomId": str(room_math).upper(),
                        "content": "Tin nhắn không đính kèm file",
                        "fileUrl": "   ",
                    },
                )
                await asyncio.wait_for(asyncio.gather(msg_event_a.wait(), msg_event_b.wait()), timeout=5)
                self.assertEqual(received_b["content"], "Tin nhắn không đính kèm file")
                self.assertNotIn("fileUrl", received_b)
                self.assertEqual(received_b["senderId"], str(user_a))
                self.assertEqual(received_b["senderName"], "Minh Tuấn")
                msg_event_a.clear()
                msg_event_b.clear()

                await client_a.emit(
                    "send_message",
                    {
                        "roomId": str(room_math),
                        "content": "Chào mọi người!",
                        "fileUrl": "https://res.cloudinary.com/demo/raw/upload/test.pdf",
                    },
                )
                await asyncio.wait_for(asyncio.gather(msg_event_a.wait(), msg_event_b.wait()), timeout=5)
                self.assertEqual(
                    received_a["content"],
                    "Chào mọi người!\nhttps://res.cloudinary.com/demo/raw/upload/test.pdf",
                )
                self.assertEqual(
                    received_b["content"],
                    "Chào mọi người!\nhttps://res.cloudinary.com/demo/raw/upload/test.pdf",
                )

                # 7. leave_room không ảnh hưởng room nội bộ của phòng khác
                await client_a.emit("leave_room", {"roomId": str(room_other)})

                # 8. Kiểm tra fallback transport polling với JWT hợp lệ
                await client_poll.connect(
                    base_url,
                    transports=["polling"],
                    auth={"token": token_poll},
                )
                await client_poll.emit("join_room", {"roomId": str(room_poll)})
                await asyncio.wait_for(joined_poll.wait(), timeout=5)
                await client_poll.emit(
                    "send_message",
                    {"roomId": str(room_poll), "content": "Hello via polling!"},
                )
                await asyncio.wait_for(msg_event_poll.wait(), timeout=5)
                self.assertEqual(received_poll["content"], "Hello via polling!")
                self.assertEqual(received_poll["senderId"], str(user_poll))
            finally:
                fastapi_app.dependency_overrides.clear()
                for cli in (client_unauth, client_poll, client_outsider, client_a, client_b):
                    if cli.connected:
                        await cli.disconnect()
                socket_service._room_messages.clear()
                socket_service._room_user_sids.clear()
                socket_service._sid_room_users.clear()
                server.should_exit = True
                thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
