import asyncio
import copy
from datetime import datetime, timedelta, timezone
import json
import os
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4

os.environ.setdefault(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5432/studyconnect",
)
os.environ.setdefault("DB_OPTIONAL_ON_STARTUP", "true")
os.environ.setdefault(
    "JWT_SECRET_KEY",
    "test-jwt-secret-key-at-least-32-chars-for-tv07-chat",
)

from fastapi.testclient import TestClient
import jwt

from app.config.db import get_db_pool
from app.config.env import settings
from app.main import fastapi_app
from app.modules.auth.dependencies import get_current_user
from app.modules.chat import socket_service
from app.modules.chat.schemas import RECALLED_MESSAGE_PLACEHOLDER


def _sign_jwt(user_id: UUID, email: str, role: str = "Student") -> str:
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            "sub": str(user_id),
            "email": email,
            "role": role,
            "iat": int(now.timestamp()),
            "exp": int((now + timedelta(minutes=30)).timestamp()),
        },
        settings.jwt_secret_key,
        algorithm=settings.jwt_algorithm,
    )


class _FakeResult:
    def __init__(self, rows: list[tuple[object, ...]] | None = None) -> None:
        self._rows = list(rows or [])

    def fetchone(self) -> tuple[object, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[object, ...]]:
        return list(self._rows)


class _ChatMemoryState:
    def __init__(self) -> None:
        self.now_fn = lambda: datetime.now(timezone.utc)
        self.system_configs: dict[str, str] = {
            "message_delete_window_minutes": "15",
        }
        self.users: dict[UUID, dict[str, object]] = {}
        self.role_assignments: list[dict[str, object]] = []
        self.study_groups: dict[UUID, dict[str, object]] = {}
        self.memberships: list[dict[str, object]] = []
        self.group_messages: list[dict[str, object]] = []
        self.contribution_metrics: dict[tuple[UUID, UUID], int] = {}
        self.reports: list[dict[str, object]] = []
        self.audit_logs: list[dict[str, object]] = []


class _FakeTransaction:
    def __init__(self, state: _ChatMemoryState) -> None:
        self._state = state
        self._snapshot: dict[str, object] | None = None

    def __enter__(self) -> "_FakeTransaction":
        now_fn = self._state.now_fn
        raw = {k: v for k, v in self._state.__dict__.items() if k != "now_fn"}
        self._snapshot = copy.deepcopy(raw)
        self._saved_now_fn = now_fn
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        if exc_type is not None and self._snapshot is not None:
            self._state.__dict__.clear()
            self._state.__dict__.update(self._snapshot)
            self._state.now_fn = self._saved_now_fn
        return None


class _FakeConnection:
    def __init__(self, state: _ChatMemoryState) -> None:
        self.state = state

    def __enter__(self) -> "_FakeConnection":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        return None

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction(self.state)

    def _build_message_row(
        self,
        msg: dict[str, object],
        window_minutes: int,
    ) -> tuple[object, ...]:
        now = self.state.now_fn()
        sender = self.state.users[msg["sender_id"]]
        active_mem = next(
            (
                m
                for m in self.state.memberships
                if m["group_id"] == msg["group_id"]
                and m["user_id"] == msg["sender_id"]
                and m["is_active"]
            ),
            None,
        )
        created_at = msg["created_at"]
        assert isinstance(created_at, datetime)
        within_window = (now - created_at) <= timedelta(minutes=window_minutes)
        return (
            msg["message_id"],
            msg["group_id"],
            msg["sender_id"],
            sender["full_name"],
            sender.get("avatar_url"),
            active_mem["group_role"] if active_mem else None,
            active_mem is not None,
            msg["content"],
            msg["is_deleted"],
            msg["deleted_at"],
            created_at,
            within_window,
        )

    def execute(self, query: str, params: object = None) -> _FakeResult:
        sql = " ".join(query.split())
        args = tuple(params) if isinstance(params, (tuple, list)) else ()
        now = self.state.now_fn()

        if "SELECT user_id, email, full_name, status::text FROM users WHERE user_id = %s" in sql:
            uid = args[0]
            user = self.state.users.get(uid)
            if user is None:
                return _FakeResult([])
            return _FakeResult([(uid, user["email"], user["full_name"], user["status"])])

        if "SELECT role::text, department_id FROM user_role_assignments WHERE user_id = %s ORDER BY" in sql:
            uid = args[0]
            roles = [
                (r["role"], r.get("department_id"))
                for r in self.state.role_assignments
                if r["user_id"] == uid
            ]
            return _FakeResult(roles[:1])

        if "SELECT department_id FROM student_profiles WHERE user_id = %s" in sql:
            return _FakeResult([])

        if "SELECT config_value FROM system_configs WHERE config_key = %s" in sql:
            val = self.state.system_configs.get(str(args[0]))
            return _FakeResult([(val,)] if val is not None else [])

        if "SELECT group_id, status::text, department_id FROM study_groups WHERE group_id = %s" in sql:
            gid = args[0]
            grp = self.state.study_groups.get(gid)
            if grp is None:
                return _FakeResult([])
            return _FakeResult([(gid, grp["status"], grp.get("department_id"))])

        if "SELECT u.user_id, u.full_name, u.avatar_url, gm.group_role::text FROM group_memberships gm" in sql:
            gid, uid = args
            user = self.state.users.get(uid)
            if user is None or user.get("status") != "Active":
                return _FakeResult([])
            mem = next(
                (
                    m
                    for m in self.state.memberships
                    if m["group_id"] == gid and m["user_id"] == uid and m["is_active"]
                ),
                None,
            )
            if mem is None:
                return _FakeResult([])
            return _FakeResult([(uid, user["full_name"], user.get("avatar_url"), mem["group_role"])])

        if "SELECT message_id, created_at FROM group_messages WHERE group_id = %s AND message_id = %s" in sql:
            gid, mid = args
            msg = next(
                (
                    m
                    for m in self.state.group_messages
                    if m["group_id"] == gid and m["message_id"] == mid
                ),
                None,
            )
            return _FakeResult([(msg["message_id"], msg["created_at"])] if msg else [])

        if "FROM group_messages m JOIN users u ON u.user_id = m.sender_id" in sql:
            window_minutes = int(args[0])
            gid = args[1]

            if "AND m.message_id = %s" in sql:
                mid = args[2]
                msg = next(
                    (
                        m
                        for m in self.state.group_messages
                        if m["group_id"] == gid and m["message_id"] == mid
                    ),
                    None,
                )
                return _FakeResult(
                    [self._build_message_row(msg, window_minutes)] if msg else []
                )

            matching = [m for m in self.state.group_messages if m["group_id"] == gid]
            if "AND (m.created_at, m.message_id) < (%s, %s)" in sql:
                cur_ts, cur_id, limit = args[2], args[3], int(args[4])
                filtered = [
                    m
                    for m in matching
                    if (m["created_at"], str(m["message_id"])) < (cur_ts, str(cur_id))
                ]
                filtered.sort(
                    key=lambda item: (item["created_at"], str(item["message_id"])),
                    reverse=True,
                )
                return _FakeResult(
                    [self._build_message_row(m, window_minutes) for m in filtered[:limit]]
                )

            if "AND (m.created_at, m.message_id) > (%s, %s)" in sql:
                cur_ts, cur_id, limit = args[2], args[3], int(args[4])
                filtered = [
                    m
                    for m in matching
                    if (m["created_at"], str(m["message_id"])) > (cur_ts, str(cur_id))
                ]
                filtered.sort(
                    key=lambda item: (item["created_at"], str(item["message_id"]))
                )
                return _FakeResult(
                    [self._build_message_row(m, window_minutes) for m in filtered[:limit]]
                )

            limit = int(args[2])
            matching.sort(
                key=lambda item: (item["created_at"], str(item["message_id"])),
                reverse=True,
            )
            return _FakeResult(
                [self._build_message_row(m, window_minutes) for m in matching[:limit]]
            )

        if "INSERT INTO group_messages" in sql:
            gid, uid, content = args
            mid = uuid4()
            self.state.group_messages.append(
                {
                    "message_id": mid,
                    "group_id": gid,
                    "sender_id": uid,
                    "content": content,
                    "is_deleted": False,
                    "deleted_at": None,
                    "created_at": now,
                }
            )
            return _FakeResult([(mid, now)])

        if "UPDATE study_groups SET last_activity_at = NOW()" in sql:
            gid = args[0]
            self.state.study_groups[gid]["last_activity_at"] = now
            self.state.study_groups[gid]["inactivity_warned_at"] = None
            return _FakeResult()

        if "INSERT INTO contribution_metrics" in sql:
            gid, uid = args
            key = (gid, uid)
            self.state.contribution_metrics[key] = (
                self.state.contribution_metrics.get(key, 0) + 1
            )
            return _FakeResult()

        if "UPDATE contribution_metrics SET valid_messages_cnt = GREATEST" in sql:
            gid, uid = args
            key = (gid, uid)
            if key in self.state.contribution_metrics:
                self.state.contribution_metrics[key] = max(
                    self.state.contribution_metrics[key] - 1,
                    0,
                )
            return _FakeResult()

        if "FROM group_messages WHERE message_id = %s AND group_id = %s FOR UPDATE" in sql:
            window_minutes, mid, gid = int(args[0]), args[1], args[2]
            msg = next(
                (
                    m
                    for m in self.state.group_messages
                    if m["message_id"] == mid and m["group_id"] == gid
                ),
                None,
            )
            if msg is None:
                return _FakeResult([])
            created_at = msg["created_at"]
            assert isinstance(created_at, datetime)
            within_window = (now - created_at) <= timedelta(minutes=window_minutes)
            return _FakeResult(
                [
                    (
                        msg["message_id"],
                        msg["group_id"],
                        msg["sender_id"],
                        msg["content"],
                        msg["is_deleted"],
                        msg["deleted_at"],
                        created_at,
                        within_window,
                    )
                ]
            )

        if "UPDATE group_messages SET is_deleted = TRUE" in sql:
            mid = args[0]
            for msg in self.state.group_messages:
                if msg["message_id"] == mid:
                    msg["is_deleted"] = True
                    msg["deleted_at"] = now
                    return _FakeResult([(now,)])
            return _FakeResult([])

        if "SELECT role::text, department_id FROM user_role_assignments WHERE user_id = %s" in sql:
            uid = args[0]
            rows = [
                (r["role"], r.get("department_id"))
                for r in self.state.role_assignments
                if r["user_id"] == uid
            ]
            return _FakeResult(rows)

        if "SELECT report_id FROM reports" in sql:
            mid, gid = args
            rows = [
                (r["report_id"],)
                for r in self.state.reports
                if (r["target_type"] == "Message" and r["target_id"] == mid)
                or (r["target_type"] == "Group" and r["target_id"] == gid)
            ]
            return _FakeResult(rows)

        if "INSERT INTO audit_logs" in sql:
            actor_id, action, entity_type, entity_id, reason, metadata_json = args
            self.state.audit_logs.append(
                {
                    "actor_id": actor_id,
                    "action": action,
                    "entity_type": entity_type,
                    "entity_id": entity_id,
                    "reason": reason,
                    "metadata": json.loads(metadata_json) if metadata_json else None,
                }
            )
            return _FakeResult()

        raise AssertionError(f"Unexpected SQL in chat test fake: {sql}")


class _FakePool:
    def __init__(self, state: _ChatMemoryState) -> None:
        self.state = state

    def connection(self) -> _FakeConnection:
        return _FakeConnection(self.state)


class TestGroupChatT27(unittest.TestCase):
    def setUp(self) -> None:
        self.state = _ChatMemoryState()
        self.pool = _FakePool(self.state)

        self.dept_cntt = uuid4()
        self.dept_toan = uuid4()

        self.leader_id = uuid4()
        self.member_id = uuid4()
        self.former_id = uuid4()
        self.outsider_id = uuid4()
        self.mod_cntt_id = uuid4()
        self.mod_toan_id = uuid4()
        self.mod_global_id = uuid4()
        self.dept_admin_cntt_id = uuid4()
        self.dept_admin_toan_id = uuid4()
        self.school_admin_id = uuid4()

        for uid, name, avatar in [
            (self.leader_id, "Trưởng nhóm A", "https://cdn.example/a.png"),
            (self.member_id, "Thành viên B", "https://cdn.example/b.png"),
            (self.former_id, "Cựu thành viên C", None),
            (self.outsider_id, "Người ngoài D", None),
            (self.mod_cntt_id, "Mod CNTT", None),
            (self.mod_toan_id, "Mod Toán", None),
            (self.mod_global_id, "Mod Toàn trường", None),
            (self.dept_admin_cntt_id, "Admin Khoa CNTT", None),
            (self.dept_admin_toan_id, "Admin Khoa Toán", None),
            (self.school_admin_id, "Admin Trường", None),
        ]:
            self.state.users[uid] = {
                "email": f"{uid}@student.hcmus.edu.vn",
                "full_name": name,
                "avatar_url": avatar,
                "status": "Active",
            }

        self.state.role_assignments.extend(
            [
                {"user_id": self.mod_cntt_id, "role": "Moderator", "department_id": self.dept_cntt},
                {"user_id": self.mod_toan_id, "role": "Moderator", "department_id": self.dept_toan},
                {"user_id": self.mod_global_id, "role": "Moderator", "department_id": None},
                {"user_id": self.dept_admin_cntt_id, "role": "DepartmentAdmin", "department_id": self.dept_cntt},
                {"user_id": self.dept_admin_toan_id, "role": "DepartmentAdmin", "department_id": self.dept_toan},
                {"user_id": self.school_admin_id, "role": "SchoolAdmin", "department_id": None},
            ]
        )

        self.group_id = uuid4()
        old_time = datetime.now(timezone.utc) - timedelta(days=15)
        self.state.study_groups[self.group_id] = {
            "status": "Active",
            "department_id": self.dept_cntt,
            "last_activity_at": old_time,
            "inactivity_warned_at": old_time + timedelta(days=14),
        }

        self.state.memberships.extend(
            [
                {
                    "group_id": self.group_id,
                    "user_id": self.leader_id,
                    "group_role": "Leader",
                    "is_active": True,
                },
                {
                    "group_id": self.group_id,
                    "user_id": self.member_id,
                    "group_role": "Member",
                    "is_active": True,
                },
                {
                    "group_id": self.group_id,
                    "user_id": self.former_id,
                    "group_role": "Member",
                    "is_active": False,
                },
            ]
        )

        self.current_user: dict[str, object] = {}
        fastapi_app.dependency_overrides[get_db_pool] = lambda: self.pool
        fastapi_app.dependency_overrides[get_current_user] = lambda: self.current_user
        self.client = TestClient(fastapi_app)

    def tearDown(self) -> None:
        fastapi_app.dependency_overrides.clear()
        socket_service._room_messages.clear()
        socket_service._room_user_sids.clear()
        socket_service._sid_room_users.clear()
        socket_service._last_chat_signal_state.clear()

    def _set_actor(self, user_id: UUID, role: str = "Student") -> None:
        self.current_user = {
            "id": str(user_id),
            "email": self.state.users[user_id]["email"],
            "full_name": self.state.users[user_id]["full_name"],
            "role": role,
            "faculty_id": None,
            "status": "Active",
        }

    def test_send_message_updates_activity_metrics_and_broadcasts_realtime(self) -> None:
        self._set_actor(self.leader_id)
        emitted: list[tuple[str, object, dict[str, object]]] = []

        async def _fake_emit(event: str, data: object, **kwargs: object) -> None:
            emitted.append((event, data, kwargs))

        with patch.object(socket_service.sio, "emit", side_effect=_fake_emit):
            res = self.client.post(
                f"/api/study-groups/{self.group_id}/messages",
                json={"content": "  Học nhóm tối nay 20h nhé mọi người!  "},
            )

        self.assertEqual(res.status_code, 201)
        body = res.json()
        self.assertTrue(body["success"])
        data = body["data"]
        self.assertEqual(data["content"], "Học nhóm tối nay 20h nhé mọi người!")
        self.assertEqual(data["senderId"], str(self.leader_id))
        self.assertEqual(data["senderName"], "Trưởng nhóm A")
        self.assertEqual(data["senderAvatarUrl"], "https://cdn.example/a.png")
        self.assertEqual(data["senderGroupRole"], "Leader")
        self.assertTrue(data["canDelete"])
        self.assertFalse(data["isDeleted"])

        # [BR-12, AD-08] last_activity_at cập nhật & xóa cờ inactivity_warned_at
        self.assertIsNone(self.state.study_groups[self.group_id]["inactivity_warned_at"])
        # Không tự tăng thủ công contribution_metrics (T-23 đọc trực tiếp từ group_messages)
        self.assertEqual(self.state.contribution_metrics, {})

        # Broadcast Socket.IO không gửi kèm canDelete gây hiểu nhầm cho thành viên khác
        self.assertEqual(len(emitted), 1)
        event, payload, kwargs = emitted[0]
        self.assertEqual(event, "receive_message")
        self.assertEqual(kwargs.get("room"), f"chat:{self.group_id}")
        assert isinstance(payload, dict)
        self.assertNotIn("canDelete", payload)
        self.assertEqual(payload["messageId"], data["messageId"])

    def test_br12_short_spam_message_does_not_reset_inactivity_warning(self) -> None:
        self._set_actor(self.member_id)
        original_warned_at = self.state.study_groups[self.group_id]["inactivity_warned_at"]
        self.assertIsNotNone(original_warned_at)

        res = self.client.post(
            f"/api/study-groups/{self.group_id}/messages",
            json={"content": "ok"},
        )
        self.assertEqual(res.status_code, 201)
        # Tin nhắn vẫn được lưu DB nhưng không reset mốc cảnh báo 14 ngày (chống spam BR-12)
        self.assertEqual(len(self.state.group_messages), 1)
        self.assertEqual(
            self.state.study_groups[self.group_id]["inactivity_warned_at"],
            original_warned_at,
        )

    def test_send_message_validation_rejects_empty_and_overlong(self) -> None:
        self._set_actor(self.member_id)
        self.assertEqual(
            self.client.post(
                f"/api/study-groups/{self.group_id}/messages",
                json={"content": "    "},
            ).status_code,
            400,
        )
        self.assertEqual(
            self.client.post(
                f"/api/study-groups/{self.group_id}/messages",
                json={"content": "a" * 2001},
            ).status_code,
            400,
        )

    def test_list_messages_cursor_pagination_before_after_and_former_member_sender(self) -> None:
        base = datetime.now(timezone.utc) - timedelta(minutes=10)
        msg_ids: list[UUID] = []
        for idx, sender in enumerate(
            [self.former_id, self.leader_id, self.member_id, self.leader_id]
        ):
            mid = uuid4()
            msg_ids.append(mid)
            self.state.group_messages.append(
                {
                    "message_id": mid,
                    "group_id": self.group_id,
                    "sender_id": sender,
                    "content": f"Tin nhắn số {idx + 1}",
                    "is_deleted": False,
                    "deleted_at": None,
                    "created_at": base + timedelta(minutes=idx),
                }
            )

        self._set_actor(self.member_id)
        # Lấy 2 tin mới nhất
        res_latest = self.client.get(
            f"/api/study-groups/{self.group_id}/messages?limit=2"
        )
        self.assertEqual(res_latest.status_code, 200)
        latest_data = res_latest.json()["data"]
        self.assertTrue(latest_data["hasMore"])
        self.assertEqual(
            [item["messageId"] for item in latest_data["items"]],
            [str(msg_ids[2]), str(msg_ids[3])],
        )
        self.assertEqual(latest_data["nextBeforeCursor"], str(msg_ids[2]))
        # Member chỉ xóa được tin nhắn của chính mình (msg_ids[2]), không xóa được msg_ids[3]
        self.assertTrue(latest_data["items"][0]["canDelete"])
        self.assertFalse(latest_data["items"][1]["canDelete"])

        # Scrollback với ?before=
        res_older = self.client.get(
            f"/api/study-groups/{self.group_id}/messages?limit=2&before={msg_ids[2]}"
        )
        self.assertEqual(res_older.status_code, 200)
        older_data = res_older.json()["data"]
        self.assertFalse(older_data["hasMore"])
        self.assertEqual(
            [item["messageId"] for item in older_data["items"]],
            [str(msg_ids[0]), str(msg_ids[1])],
        )
        # Cựu thành viên vẫn hiển thị tên nhưng senderGroupRole=None & senderIsActiveMember=False
        self.assertEqual(older_data["items"][0]["senderName"], "Cựu thành viên C")
        self.assertIsNone(older_data["items"][0]["senderGroupRole"])
        self.assertFalse(older_data["items"][0]["senderIsActiveMember"])

        # Polling fallback với ?after=
        res_after = self.client.get(
            f"/api/study-groups/{self.group_id}/messages?after={msg_ids[1]}"
        )
        self.assertEqual(res_after.status_code, 200)
        self.assertEqual(
            [item["messageId"] for item in res_after.json()["data"]["items"]],
            [str(msg_ids[2]), str(msg_ids[3])],
        )

        # Truyền cả before & after -> 400
        self.assertEqual(
            self.client.get(
                f"/api/study-groups/{self.group_id}/messages?before={msg_ids[2]}&after={msg_ids[0]}"
            ).status_code,
            400,
        )
        # Cursor không tồn tại -> 404
        self.assertEqual(
            self.client.get(
                f"/api/study-groups/{self.group_id}/messages?before={uuid4()}"
            ).status_code,
            404,
        )

    def test_soft_delete_within_15m_masks_member_view_preserves_db_and_logs_audit(self) -> None:
        self._set_actor(self.member_id)
        emitted: list[tuple[str, object, dict[str, object]]] = []

        async def _fake_emit(event: str, data: object, **kwargs: object) -> None:
            emitted.append((event, data, kwargs))

        with patch.object(socket_service.sio, "emit", side_effect=_fake_emit):
            send_res = self.client.post(
                f"/api/study-groups/{self.group_id}/messages",
                json={"content": "Nội dung gốc cần giữ để kiểm duyệt"},
            )
            msg_id = send_res.json()["data"]["messageId"]
            emitted.clear()

            del_res = self.client.delete(
                f"/api/study-groups/{self.group_id}/messages/{msg_id}"
            )

        self.assertEqual(del_res.status_code, 200)
        del_data = del_res.json()["data"]
        self.assertTrue(del_data["isDeleted"])
        self.assertEqual(del_data["content"], RECALLED_MESSAGE_PLACEHOLDER)
        self.assertIsNotNone(del_data["deletedAt"])

        # [BR-11] Nội dung gốc vẫn nguyên vẹn trong DB
        db_msg = next(
            m for m in self.state.group_messages if str(m["message_id"]) == msg_id
        )
        self.assertEqual(db_msg["content"], "Nội dung gốc cần giữ để kiểm duyệt")
        self.assertTrue(db_msg["is_deleted"])

        # Ghi audit_logs (không tự đụng contribution_metrics vì T-23 tính từ group_messages)
        self.assertEqual(self.state.audit_logs[-1]["action"], "SOFT_DELETE_MESSAGE")
        self.assertEqual(self.state.audit_logs[-1]["entity_type"], "group_message")

        # Broadcast Socket.IO message_deleted
        self.assertEqual(emitted[-1][0], "message_deleted")

        # GET /messages trả nội dung đã bị che cho thành viên
        list_res = self.client.get(f"/api/study-groups/{self.group_id}/messages")
        listed_msg = list_res.json()["data"]["items"][0]
        self.assertEqual(listed_msg["content"], RECALLED_MESSAGE_PLACEHOLDER)
        self.assertTrue(listed_msg["isDeleted"])
        self.assertFalse(listed_msg["canDelete"])

        # Xóa lần 2 -> 409 MESSAGE_ALREADY_DELETED
        dup_del = self.client.delete(
            f"/api/study-groups/{self.group_id}/messages/{msg_id}"
        )
        self.assertEqual(dup_del.status_code, 409)
        self.assertEqual(dup_del.json()["errorCode"], "MESSAGE_ALREADY_DELETED")

    def test_soft_delete_blocks_after_15_minutes_and_other_users_and_reads_system_config(self) -> None:
        now = datetime.now(timezone.utc)
        old_msg_id = uuid4()
        recent_msg_id = uuid4()
        self.state.group_messages.extend(
            [
                {
                    "message_id": old_msg_id,
                    "group_id": self.group_id,
                    "sender_id": self.member_id,
                    "content": "Tin nhắn đã quá 15 phút",
                    "is_deleted": False,
                    "deleted_at": None,
                    "created_at": now - timedelta(minutes=16),
                },
                {
                    "message_id": recent_msg_id,
                    "group_id": self.group_id,
                    "sender_id": self.member_id,
                    "content": "Tin nhắn gửi 7 phút trước",
                    "is_deleted": False,
                    "deleted_at": None,
                    "created_at": now - timedelta(minutes=7),
                },
            ]
        )

        # Quá 15 phút -> 409 MESSAGE_DELETE_WINDOW_EXPIRED
        self._set_actor(self.member_id)
        expired_res = self.client.delete(
            f"/api/study-groups/{self.group_id}/messages/{old_msg_id}"
        )
        self.assertEqual(expired_res.status_code, 409)
        self.assertEqual(expired_res.json()["errorCode"], "MESSAGE_DELETE_WINDOW_EXPIRED")

        # Trưởng nhóm cũng không được xóa tin nhắn của thành viên khác -> 403
        self._set_actor(self.leader_id)
        other_res = self.client.delete(
            f"/api/study-groups/{self.group_id}/messages/{recent_msg_id}"
        )
        self.assertEqual(other_res.status_code, 403)
        self.assertEqual(other_res.json()["errorCode"], "MESSAGE_DELETE_FORBIDDEN")

        # Đổi cấu hình động trong system_configs xuống 5 phút -> tin 7 phút trước bị chặn!
        self.state.system_configs["message_delete_window_minutes"] = "5"
        self._set_actor(self.member_id)
        custom_window_res = self.client.delete(
            f"/api/study-groups/{self.group_id}/messages/{recent_msg_id}"
        )
        self.assertEqual(custom_window_res.status_code, 409)
        self.assertEqual(
            custom_window_res.json()["errorCode"],
            "MESSAGE_DELETE_WINDOW_EXPIRED",
        )

    def test_open05_blocks_left_members_outsiders_and_inaccessible_groups(self) -> None:
        # Cựu thành viên đã rời phòng & người ngoài đều bị chặn 403 NOT_GROUP_MEMBER
        for blocked_user in (self.former_id, self.outsider_id):
            self._set_actor(blocked_user)
            res_get = self.client.get(f"/api/study-groups/{self.group_id}/messages")
            self.assertEqual(res_get.status_code, 403)
            self.assertEqual(res_get.json()["errorCode"], "NOT_GROUP_MEMBER")

            res_post = self.client.post(
                f"/api/study-groups/{self.group_id}/messages",
                json={"content": "Thử gửi lậu"},
            )
            self.assertEqual(res_post.status_code, 403)
            self.assertEqual(res_post.json()["errorCode"], "NOT_GROUP_MEMBER")

        # Phòng Locked hoặc Archived -> thành viên cũng bị chặn 403 GROUP_NOT_ACCESSIBLE
        self._set_actor(self.leader_id)
        for status_value in ("Locked", "Archived", "Pending Approval"):
            self.state.study_groups[self.group_id]["status"] = status_value
            res = self.client.get(f"/api/study-groups/{self.group_id}/messages")
            self.assertEqual(res.status_code, 403)
            self.assertEqual(res.json()["errorCode"], "GROUP_NOT_ACCESSIBLE")

        # Phòng không tồn tại -> 404
        res_missing = self.client.get(f"/api/study-groups/{uuid4()}/messages")
        self.assertEqual(res_missing.status_code, 404)

    def test_fr_chat_05_moderation_context_rbac_and_unmasked_soft_deleted_content(self) -> None:
        base = datetime.now(timezone.utc) - timedelta(minutes=20)
        before_id, target_id, after_id = uuid4(), uuid4(), uuid4()
        self.state.group_messages.extend(
            [
                {
                    "message_id": before_id,
                    "group_id": self.group_id,
                    "sender_id": self.leader_id,
                    "content": "Tin trước đó",
                    "is_deleted": False,
                    "deleted_at": None,
                    "created_at": base,
                },
                {
                    "message_id": target_id,
                    "group_id": self.group_id,
                    "sender_id": self.member_id,
                    "content": "Nội dung vi phạm đã bị xóa mềm",
                    "is_deleted": True,
                    "deleted_at": base + timedelta(minutes=2),
                    "created_at": base + timedelta(minutes=1),
                },
                {
                    "message_id": after_id,
                    "group_id": self.group_id,
                    "sender_id": self.leader_id,
                    "content": "Tin ngay sau đó",
                    "is_deleted": False,
                    "deleted_at": None,
                    "created_at": base + timedelta(minutes=3),
                },
            ]
        )

        # 1. Sinh viên thường -> 403 FORBIDDEN
        self._set_actor(self.leader_id, "Student")
        self.assertEqual(
            self.client.get(
                f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context"
            ).status_code,
            403,
        )

        # 2. Moderator khi CHƯA có báo cáo vi phạm -> 403 REPORT_REQUIRED_FOR_MODERATION
        self._set_actor(self.mod_cntt_id, "Moderator")
        no_report_res = self.client.get(
            f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context"
        )
        self.assertEqual(no_report_res.status_code, 403)
        self.assertEqual(
            no_report_res.json()["errorCode"],
            "REPORT_REQUIRED_FOR_MODERATION",
        )

        # 3. Thêm báo cáo cho tin nhắn -> Mod CNTT & Mod Global xem được originalContent
        report_id = uuid4()
        self.state.reports.append(
            {
                "report_id": report_id,
                "target_type": "Message",
                "target_id": target_id,
            }
        )
        mod_ok = self.client.get(
            f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context?context_size=2"
        )
        self.assertEqual(mod_ok.status_code, 200)
        mod_data = mod_ok.json()["data"]
        self.assertEqual(mod_data["viewerRole"], "Moderator")
        self.assertEqual(mod_data["reportIds"], [str(report_id)])
        self.assertEqual(mod_data["targetMessage"]["content"], RECALLED_MESSAGE_PLACEHOLDER)
        self.assertEqual(
            mod_data["targetMessage"]["originalContent"],
            "Nội dung vi phạm đã bị xóa mềm",
        )
        self.assertEqual(
            [m["messageId"] for m in mod_data["contextMessages"]],
            [str(before_id), str(target_id), str(after_id)],
        )
        self.assertEqual(
            self.state.audit_logs[-1]["action"],
            "MODERATOR_VIEW_MESSAGE_CONTEXT",
        )

        # Mod Global xem được
        self._set_actor(self.mod_global_id, "Moderator")
        self.assertEqual(
            self.client.get(
                f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context"
            ).status_code,
            200,
        )

        # 4. Mod Khoa Toán (khác khoa) -> 403 DEPARTMENT_SCOPE_FORBIDDEN
        self._set_actor(self.mod_toan_id, "Moderator")
        mod_wrong_dept = self.client.get(
            f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context"
        )
        self.assertEqual(mod_wrong_dept.status_code, 403)
        self.assertEqual(mod_wrong_dept.json()["errorCode"], "DEPARTMENT_SCOPE_FORBIDDEN")

        # 5. Admin khoa đúng khoa xem được kể cả khi phòng Archived; khác khoa bị chặn 403
        self.state.study_groups[self.group_id]["status"] = "Archived"
        self._set_actor(self.dept_admin_cntt_id, "DepartmentAdmin")
        self.assertEqual(
            self.client.get(
                f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context"
            ).status_code,
            200,
        )
        self._set_actor(self.dept_admin_toan_id, "DepartmentAdmin")
        self.assertEqual(
            self.client.get(
                f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context"
            ).status_code,
            403,
        )

        # 6. Admin trường xem được mọi phòng
        self._set_actor(self.school_admin_id, "SchoolAdmin")
        self.assertEqual(
            self.client.get(
                f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context"
            ).status_code,
            200,
        )

    def test_socketio_join_send_and_delete_message_events(self) -> None:
        sessions: dict[str, dict[str, object]] = {}
        joined_rooms: dict[str, set[str]] = {}
        emitted: list[tuple[str, object, dict[str, object]]] = []

        async def _fake_save_session(sid: str, data: dict[str, object]) -> None:
            sessions[sid] = dict(data)

        async def _fake_get_session(sid: str) -> dict[str, object]:
            return sessions.get(sid, {})

        async def _fake_enter_room(sid: str, room: str) -> None:
            joined_rooms.setdefault(sid, set()).add(room)

        async def _fake_leave_room(sid: str, room: str) -> None:
            joined_rooms.setdefault(sid, set()).discard(room)

        def _fake_rooms(sid: str) -> list[str]:
            return [sid, *sorted(joined_rooms.get(sid, set()))]

        async def _fake_emit(event: str, data: object, **kwargs: object) -> None:
            emitted.append((event, data, kwargs))

        sid_member = "sid-member-t27"
        sid_leader = "sid-leader-t27"
        tok_member = _sign_jwt(self.member_id, str(self.state.users[self.member_id]["email"]))
        tok_leader = _sign_jwt(self.leader_id, str(self.state.users[self.leader_id]["email"]))

        with (
            patch.object(socket_service.sio, "save_session", side_effect=_fake_save_session),
            patch.object(socket_service.sio, "get_session", side_effect=_fake_get_session),
            patch.object(socket_service.sio, "enter_room", side_effect=_fake_enter_room),
            patch.object(socket_service.sio, "leave_room", side_effect=_fake_leave_room),
            patch.object(socket_service.sio, "rooms", side_effect=_fake_rooms),
            patch.object(socket_service.sio, "emit", side_effect=_fake_emit),
        ):
            asyncio.run(socket_service.connect(sid_member, {}, {"token": tok_member}))
            asyncio.run(socket_service.connect(sid_leader, {}, {"token": tok_leader}))
            asyncio.run(socket_service.handle_join_room(sid_member, str(self.group_id)))
            asyncio.run(socket_service.handle_join_room(sid_leader, str(self.group_id)))
            emitted.clear()

            # Gửi tin qua Socket.IO -> lưu DB + phát receive_message
            asyncio.run(
                socket_service.handle_send_message(
                    sid_member,
                    {
                        "roomId": str(self.group_id),
                        "content": "Tin nhắn qua Socket.IO",
                    },
                )
            )
            self.assertEqual(len(self.state.group_messages), 1)
            self.assertEqual(emitted[-1][0], "receive_message")
            sent_payload = emitted[-1][1]
            assert isinstance(sent_payload, dict)
            msg_id = str(sent_payload["messageId"])
            emitted.clear()

            # Leader cố xóa tin nhắn của member qua Socket.IO -> chat_error MESSAGE_DELETE_FORBIDDEN
            asyncio.run(
                socket_service.handle_delete_message(
                    sid_leader,
                    {"roomId": str(self.group_id), "messageId": msg_id},
                )
            )
            self.assertEqual(emitted[-1][0], "chat_error")
            assert isinstance(emitted[-1][1], dict)
            self.assertEqual(emitted[-1][1]["errorCode"], "MESSAGE_DELETE_FORBIDDEN")
            emitted.clear()

            # Chính chủ xóa trong 15 phút -> phát message_deleted cho cả phòng
            asyncio.run(
                socket_service.handle_delete_message(
                    sid_member,
                    {"roomId": str(self.group_id), "messageId": msg_id},
                )
            )
            self.assertEqual(emitted[-1][0], "message_deleted")
            assert isinstance(emitted[-1][1], dict)
            self.assertEqual(emitted[-1][1]["content"], RECALLED_MESSAGE_PLACEHOLDER)
            self.assertTrue(emitted[-1][1]["isDeleted"])

            # Join lại phòng -> history từ DB phải che tin vừa xóa
            emitted.clear()
            asyncio.run(socket_service.handle_join_room(sid_leader, str(self.group_id)))
            joined_payload = next(p for ev, p, _ in emitted if ev == "joined_room")
            assert isinstance(joined_payload, dict)
            history = joined_payload["history"]
            assert isinstance(history, list)
            self.assertEqual(len(history), 1)
            self.assertEqual(history[0]["content"], RECALLED_MESSAGE_PLACEHOLDER)
            self.assertTrue(history[0]["isDeleted"])


if __name__ == "__main__":
    unittest.main()
