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
from app.modules.chat import service as chat_service
from app.modules.chat import socket_service
from app.modules.chat.schemas import SendMessageInput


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
        self.reports: list[dict[str, object]] = []
        self.audit_logs: list[dict[str, object]] = []
        self.executed_sql: list[str] = []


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
        self.state.executed_sql.append(sql)
        args = tuple(params) if isinstance(params, (tuple, list)) else ()
        now = self.state.now_fn()

        if "SELECT user_id, email, full_name, status::text FROM users WHERE user_id = %s" in sql:
            uid = args[0]
            user = self.state.users.get(uid)
            return _FakeResult([(uid, user["email"], user["full_name"], user["status"])] if user else [])

        if "SELECT role::text, department_id FROM user_role_assignments WHERE user_id = %s ORDER BY" in sql:
            uid = args[0]
            roles = [(r["role"], r.get("department_id")) for r in self.state.role_assignments if r["user_id"] == uid]
            return _FakeResult(roles[:1])

        if "SELECT role::text, department_id, assigned_category FROM user_role_assignments WHERE user_id = %s" in sql:
            uid = args[0]
            rows = [
                (r["role"], r.get("department_id"), r.get("assigned_category"))
                for r in self.state.role_assignments
                if r["user_id"] == uid
            ]
            return _FakeResult(rows)

        if "SELECT department_id FROM student_profiles WHERE user_id = %s" in sql:
            return _FakeResult([])

        if "SELECT config_value FROM system_configs WHERE config_key = %s" in sql:
            val = self.state.system_configs.get(str(args[0]))
            return _FakeResult([(val,)] if val is not None else [])

        if "SELECT group_id, status::text, department_id FROM study_groups WHERE group_id = %s" in sql:
            gid = args[0]
            grp = self.state.study_groups.get(gid)
            return _FakeResult([(gid, grp["status"], grp.get("department_id"))] if grp else [])

        if "SELECT 1 FROM group_memberships gm JOIN users u ON u.user_id = gm.user_id JOIN study_groups sg" in sql:
            gid, uid = args
            grp = self.state.study_groups.get(gid)
            user = self.state.users.get(uid)
            mem = next(
                (m for m in self.state.memberships if m["group_id"] == gid and m["user_id"] == uid and m["is_active"]),
                None,
            )
            ok = grp is not None and grp["status"] in ("Active", "Full") and user is not None and user.get("status") == "Active" and mem is not None
            return _FakeResult([(1,)] if ok else [])

        if "SELECT u.user_id, u.full_name, u.avatar_url, gm.group_role::text FROM group_memberships gm" in sql:
            gid, uid = args
            user = self.state.users.get(uid)
            if user is None or user.get("status") != "Active":
                return _FakeResult([])
            mem = next(
                (m for m in self.state.memberships if m["group_id"] == gid and m["user_id"] == uid and m["is_active"]),
                None,
            )
            if mem is None:
                return _FakeResult([])
            return _FakeResult([(uid, user["full_name"], user.get("avatar_url"), mem["group_role"])])

        if "SELECT message_id, created_at FROM group_messages WHERE group_id = %s AND message_id = %s" in sql:
            gid, mid = args
            msg = next((m for m in self.state.group_messages if m["group_id"] == gid and m["message_id"] == mid), None)
            return _FakeResult([(msg["message_id"], msg["created_at"])] if msg else [])

        if "within_burst_cooldown" in sql and "FROM group_messages" in sql:
            cooldown_secs, dup_mins, gid, sid = int(args[0]), int(args[1]), args[2], args[3]
            matching = [
                m
                for m in self.state.group_messages
                if m["group_id"] == gid and m["sender_id"] == sid and not m["is_deleted"]
            ]
            if not matching:
                return _FakeResult([])
            matching.sort(key=lambda item: (item["created_at"], str(item["message_id"])), reverse=True)
            last_msg = matching[0]
            created_at = last_msg["created_at"]
            assert isinstance(created_at, datetime)
            within_burst = (now - created_at) < timedelta(seconds=cooldown_secs)
            within_dup = (now - created_at) <= timedelta(minutes=dup_mins)
            return _FakeResult([(last_msg["content"], within_burst, within_dup)])

        if "FROM group_messages m JOIN users u ON u.user_id = m.sender_id" in sql:
            window_minutes = int(args[0])
            gid = args[1]

            if "AND m.message_id = %s" in sql:
                mid = args[2]
                msg = next((m for m in self.state.group_messages if m["group_id"] == gid and m["message_id"] == mid), None)
                return _FakeResult([self._build_message_row(msg, window_minutes)] if msg else [])

            matching = [m for m in self.state.group_messages if m["group_id"] == gid]
            if "AND (m.created_at, m.message_id) < (%s, %s)" in sql:
                cur_ts, cur_id, limit = args[2], args[3], int(args[4])
                filtered = [m for m in matching if (m["created_at"], str(m["message_id"])) < (cur_ts, str(cur_id))]
                filtered.sort(key=lambda item: (item["created_at"], str(item["message_id"])), reverse=True)
                return _FakeResult([self._build_message_row(m, window_minutes) for m in filtered[:limit]])

            if "AND (m.created_at, m.message_id) > (%s, %s)" in sql:
                cur_ts, cur_id, limit = args[2], args[3], int(args[4])
                filtered = [m for m in matching if (m["created_at"], str(m["message_id"])) > (cur_ts, str(cur_id))]
                filtered.sort(key=lambda item: (item["created_at"], str(item["message_id"])))
                return _FakeResult([self._build_message_row(m, window_minutes) for m in filtered[:limit]])

            limit = int(args[2])
            matching.sort(key=lambda item: (item["created_at"], str(item["message_id"])), reverse=True)
            return _FakeResult([self._build_message_row(m, window_minutes) for m in matching[:limit]])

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
            grp = self.state.study_groups[gid]
            if grp["status"] in ("Active", "Full"):
                grp["last_activity_at"] = now
                grp["inactivity_warned_at"] = None
            return _FakeResult()

        if "FROM group_messages WHERE message_id = %s AND group_id = %s FOR UPDATE" in sql:
            window_minutes, mid, gid = int(args[0]), args[1], args[2]
            msg = next((m for m in self.state.group_messages if m["message_id"] == mid and m["group_id"] == gid), None)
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

        if "SELECT report_id, reporter_id, target_type::text, target_id, reason, status::text FROM reports" in sql:
            mid, gid = args
            rows = [
                (r["report_id"], r["reporter_id"], r["target_type"], r["target_id"], r["reason"], r["status"])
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
        self.mod_file_cat_id = uuid4()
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
            (self.mod_file_cat_id, "Mod Tài liệu", None),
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
                {"user_id": self.mod_cntt_id, "role": "Moderator", "department_id": self.dept_cntt, "assigned_category": "general"},
                {"user_id": self.mod_toan_id, "role": "Moderator", "department_id": self.dept_toan, "assigned_category": None},
                {"user_id": self.mod_file_cat_id, "role": "Moderator", "department_id": self.dept_cntt, "assigned_category": "File"},
                {"user_id": self.mod_global_id, "role": "Moderator", "department_id": None, "assigned_category": "Message"},
                {"user_id": self.dept_admin_cntt_id, "role": "DepartmentAdmin", "department_id": self.dept_cntt, "assigned_category": None},
                {"user_id": self.dept_admin_toan_id, "role": "DepartmentAdmin", "department_id": self.dept_toan, "assigned_category": None},
                {"user_id": self.school_admin_id, "role": "SchoolAdmin", "department_id": None, "assigned_category": None},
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
                {"group_id": self.group_id, "user_id": self.leader_id, "group_role": "Leader", "is_active": True},
                {"group_id": self.group_id, "user_id": self.member_id, "group_role": "Member", "is_active": True},
                {"group_id": self.group_id, "user_id": self.former_id, "group_role": "Member", "is_active": False},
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

    def test_send_message_updates_activity_includes_group_role_and_broadcasts(self) -> None:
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
        data = res.json()["data"]
        self.assertEqual(data["content"], "Học nhóm tối nay 20h nhé mọi người!")
        self.assertEqual(data["senderGroupRole"], "Leader")
        self.assertEqual(data["groupRole"], "Leader")
        self.assertTrue(data["canDelete"])
        self.assertIsNone(self.state.study_groups[self.group_id]["inactivity_warned_at"])

        event, payload, kwargs = emitted[0]
        self.assertEqual(event, "receive_message")
        self.assertEqual(kwargs.get("room"), f"chat:{self.group_id}")
        assert isinstance(payload, dict)
        self.assertNotIn("canDelete", payload)

    def test_p1_3_probe1_locked_group_does_not_poison_cooldown_and_duplicate_expires(self) -> None:
        # PROBE1: Phòng đang Locked có cảnh báo 14 ngày -> gửi tin nhận 403
        self._set_actor(self.member_id)
        self.state.study_groups[self.group_id]["status"] = "Locked"
        warned_before = self.state.study_groups[self.group_id]["inactivity_warned_at"]

        res_locked = self.client.post(
            f"/api/study-groups/{self.group_id}/messages",
            json={"content": "Chao ca nhom hom nay"},
        )
        self.assertEqual(res_locked.status_code, 403)
        self.assertEqual(self.state.study_groups[self.group_id]["inactivity_warned_at"], warned_before)

        # Mở lại Active và gửi đúng câu đó -> PHẢI reset mốc 14 ngày (không bị RAM poison)
        self.state.study_groups[self.group_id]["status"] = "Active"
        res_ok = self.client.post(
            f"/api/study-groups/{self.group_id}/messages",
            json={"content": "Chao ca nhom hom nay"},
        )
        self.assertEqual(res_ok.status_code, 201)
        self.assertIsNone(self.state.study_groups[self.group_id]["inactivity_warned_at"])

        # Tin ngắn ("ok") hoặc trùng câu trong 5 phút -> lưu DB nhưng không reset mốc 14 ngày
        warn_again = datetime.now(timezone.utc) - timedelta(days=1)
        self.state.study_groups[self.group_id]["inactivity_warned_at"] = warn_again
        self.assertEqual(
            self.client.post(
                f"/api/study-groups/{self.group_id}/messages",
                json={"content": "ok"},
            ).status_code,
            201,
        )
        self.assertEqual(self.state.study_groups[self.group_id]["inactivity_warned_at"], warn_again)

        # Nhưng 3 tuần sau gửi lại đúng câu "Chao ca nhom hom nay" -> PHẢI reset được mốc 14 ngày!
        future_now = datetime.now(timezone.utc) + timedelta(days=21)
        self.state.now_fn = lambda: future_now
        res_future = self.client.post(
            f"/api/study-groups/{self.group_id}/messages",
            json={"content": "Chao ca nhom hom nay"},
        )
        self.assertEqual(res_future.status_code, 201)
        self.assertIsNone(self.state.study_groups[self.group_id]["inactivity_warned_at"])

    def test_p1_2_probe2_file_url_consistent_between_live_and_db_reload(self) -> None:
        live_both = chat_service.send_group_message(
            self.pool,
            SendMessageInput(
                group_id=self.group_id,
                sender_id=self.member_id,
                content="Xem slide nay",
                file_url="https://example.com/slide.pdf",
            ),
        )
        self.assertEqual(live_both["content"], "Xem slide nay\nhttps://example.com/slide.pdf")
        self.assertNotIn("fileUrl", live_both)

        self._set_actor(self.member_id)
        reloaded = self.client.get(f"/api/study-groups/{self.group_id}/messages").json()["data"]["items"][0]
        self.assertEqual(reloaded["content"], live_both["content"])
        self.assertEqual(set(reloaded.keys()), set(live_both.keys()))

        # Service-level validation: chặn javascript: URL & tổng độ dài sau nối > 2000
        from app.exceptions import AppError

        with self.assertRaises(AppError) as ctx_xss:
            chat_service.send_group_message(
                self.pool,
                SendMessageInput(self.group_id, self.member_id, "Hi", "javascript:alert(1)"),
            )
        self.assertEqual(ctx_xss.exception.error_code, "INVALID_FILE_URL")

        with self.assertRaises(AppError) as ctx_len:
            chat_service.send_group_message(
                self.pool,
                SendMessageInput(
                    self.group_id,
                    self.member_id,
                    "a" * 1990,
                    "https://example.com/very-long-slide.pdf",
                ),
            )
        self.assertEqual(ctx_len.exception.error_code, "MESSAGE_TOO_LONG")

    def test_lock_modes_no_duplicate_role_query_and_scoped_memory_purge(self) -> None:
        # 1. send_group_message dùng FOR NO KEY UPDATE trên study_groups (tránh deadlock 40P01)
        self.state.executed_sql.clear()
        self._set_actor(self.member_id)
        send_res = self.client.post(
            f"/api/study-groups/{self.group_id}/messages",
            json={"content": "Kiểm tra khóa FOR NO KEY UPDATE"},
        )
        self.assertEqual(send_res.status_code, 201)
        msg_id = send_res.json()["data"]["messageId"]
        self.assertTrue(
            any(
                "FROM study_groups WHERE group_id = %s FOR NO KEY UPDATE" in q
                for q in self.state.executed_sql
            )
        )

        # 2. delete_group_message dùng FOR SHARE trên study_groups
        self.state.executed_sql.clear()
        self.assertEqual(
            self.client.delete(f"/api/study-groups/{self.group_id}/messages/{msg_id}").status_code,
            200,
        )
        self.assertTrue(
            any(
                "FROM study_groups WHERE group_id = %s FOR SHARE" in q
                for q in self.state.executed_sql
            )
        )

        # 3. Moderation context chặn DepartmentAdmin tự báo cáo & chỉ query user_role_assignments 1 lần
        self.state.reports.append(
            {
                "report_id": uuid4(),
                "reporter_id": self.dept_admin_cntt_id,
                "target_type": "Message",
                "target_id": UUID(msg_id),
                "reason": "Tự báo cáo",
                "status": "New",
            }
        )
        self._set_actor(self.dept_admin_cntt_id, "DepartmentAdmin")
        res_da_conflict = self.client.get(
            f"/api/study-groups/{self.group_id}/messages/{msg_id}/moderation-context"
        )
        self.assertEqual(res_da_conflict.status_code, 403)
        self.assertEqual(res_da_conflict.json()["errorCode"], "CONFLICT_OF_INTEREST")

        # Trên request 200 OK (SchoolAdmin), user_role_assignments chỉ được query đúng 1 lần
        self.state.executed_sql.clear()
        self._set_actor(self.school_admin_id, "SchoolAdmin")
        res_sa_ok = self.client.get(
            f"/api/study-groups/{self.group_id}/messages/{msg_id}/moderation-context"
        )
        self.assertEqual(res_sa_ok.status_code, 200)
        role_queries = [q for q in self.state.executed_sql if "FROM user_role_assignments" in q]
        self.assertEqual(len(role_queries), 1)

        # 4. purge_message_from_memory không quét toàn bộ phòng khác khi đã chỉ định room_id
        other_room = str(uuid4())
        target_msg = str(uuid4())
        socket_service._save_message_to_memory(
            other_room,
            {"messageId": target_msg, "content": "giữ nguyên"},
        )
        affected = socket_service.purge_message_from_memory(target_msg, room_id=str(uuid4()))
        self.assertEqual(affected, [])
        self.assertEqual(len(socket_service._room_messages[other_room]), 1)

    def test_list_messages_pagination_and_probe4_empty_after_preserves_cursor(self) -> None:
        base = datetime.now(timezone.utc) - timedelta(minutes=10)
        msg_ids: list[UUID] = []
        for idx, sender in enumerate([self.former_id, self.leader_id, self.member_id, self.leader_id]):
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
        res_latest = self.client.get(f"/api/study-groups/{self.group_id}/messages?limit=2")
        self.assertEqual(res_latest.status_code, 200)
        latest_data = res_latest.json()["data"]
        self.assertTrue(latest_data["hasMore"])
        self.assertEqual([i["messageId"] for i in latest_data["items"]], [str(msg_ids[2]), str(msg_ids[3])])
        self.assertEqual(latest_data["items"][0]["groupRole"], "Member")

        # PROBE4: ?after={last_id} khi không có tin mới giữ nguyên latestMessageId thay vì None
        res_empty_after = self.client.get(f"/api/study-groups/{self.group_id}/messages?after={msg_ids[3]}")
        self.assertEqual(res_empty_after.status_code, 200)
        empty_data = res_empty_after.json()["data"]
        self.assertEqual(empty_data["items"], [])
        self.assertEqual(empty_data["latestMessageId"], str(msg_ids[3]))

        # Scrollback ?before=
        res_older = self.client.get(f"/api/study-groups/{self.group_id}/messages?limit=2&before={msg_ids[2]}")
        self.assertEqual([i["messageId"] for i in res_older.json()["data"]["items"]], [str(msg_ids[0]), str(msg_ids[1])])
        self.assertIsNone(res_older.json()["data"]["items"][0]["groupRole"])

    def test_p1_1_soft_delete_contract_status_codes_null_content_and_plural_audit_entity(self) -> None:
        self._set_actor(self.member_id)
        emitted: list[tuple[str, object, dict[str, object]]] = []

        async def _fake_emit(event: str, data: object, **kwargs: object) -> None:
            emitted.append((event, data, kwargs))

        with patch.object(socket_service.sio, "emit", side_effect=_fake_emit):
            msg_id = self.client.post(
                f"/api/study-groups/{self.group_id}/messages",
                json={"content": "Nội dung gốc cần giữ để kiểm duyệt"},
            ).json()["data"]["messageId"]
            emitted.clear()

            del_res = self.client.delete(f"/api/study-groups/{self.group_id}/messages/{msg_id}")

        self.assertEqual(del_res.status_code, 200)
        del_data = del_res.json()["data"]
        self.assertTrue(del_data["isDeleted"])
        self.assertIsNone(del_data["content"])

        # DB giữ nguyên nội dung gốc; audit_logs dùng entity_type='group_messages' (số nhiều)
        db_msg = next(m for m in self.state.group_messages if str(m["message_id"]) == msg_id)
        self.assertEqual(db_msg["content"], "Nội dung gốc cần giữ để kiểm duyệt")
        self.assertEqual(self.state.audit_logs[-1]["entity_type"], "group_messages")

        # GET /messages trả content=None
        listed = self.client.get(f"/api/study-groups/{self.group_id}/messages").json()["data"]["items"][0]
        self.assertIsNone(listed["content"])
        self.assertTrue(listed["isDeleted"])

        # Quá 15 phút -> 403 MESSAGE_DELETE_WINDOW_EXPIRED (khớp Contract C3 & OpenAPI)
        old_id = uuid4()
        self.state.group_messages.append(
            {
                "message_id": old_id,
                "group_id": self.group_id,
                "sender_id": self.member_id,
                "content": "Tin cũ 16 phút",
                "is_deleted": False,
                "deleted_at": None,
                "created_at": datetime.now(timezone.utc) - timedelta(minutes=16),
            }
        )
        expired_res = self.client.delete(f"/api/study-groups/{self.group_id}/messages/{old_id}")
        self.assertEqual(expired_res.status_code, 403)
        self.assertEqual(expired_res.json()["errorCode"], "MESSAGE_DELETE_WINDOW_EXPIRED")

        # Xóa tin người khác -> 403 NOT_MESSAGE_AUTHOR (khớp Contract C3)
        self._set_actor(self.leader_id)
        not_author = self.client.delete(f"/api/study-groups/{self.group_id}/messages/{old_id}")
        self.assertEqual(not_author.status_code, 403)
        self.assertEqual(not_author.json()["errorCode"], "NOT_MESSAGE_AUTHOR")

    def test_p1_4_probe3_moderation_filters_closed_reports_category_and_conflict_of_interest(self) -> None:
        base = datetime.now(timezone.utc) - timedelta(minutes=20)
        target_id = uuid4()
        self.state.group_messages.append(
            {
                "message_id": target_id,
                "group_id": self.group_id,
                "sender_id": self.member_id,
                "content": "Nội dung vi phạm đã thu hồi",
                "is_deleted": True,
                "deleted_at": base + timedelta(minutes=2),
                "created_at": base,
            }
        )

        # PROBE3: Report Group cũ đã Rejected KHÔNG được mở khóa ngữ cảnh cho Moderator
        self.state.reports.append(
            {
                "report_id": uuid4(),
                "reporter_id": self.leader_id,
                "target_type": "Group",
                "target_id": self.group_id,
                "reason": "Spam",
                "status": "Rejected",
            }
        )
        self._set_actor(self.mod_cntt_id, "Moderator")
        res_rejected = self.client.get(
            f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context"
        )
        self.assertEqual(res_rejected.status_code, 403)
        self.assertEqual(res_rejected.json()["errorCode"], "REPORT_REQUIRED_FOR_MODERATION")

        # Report mở (New) do chính mod_cntt_id gửi -> CONFLICT_OF_INTEREST
        self.state.reports.append(
            {
                "report_id": uuid4(),
                "reporter_id": self.mod_cntt_id,
                "target_type": "Message",
                "target_id": target_id,
                "reason": "Quấy rối",
                "status": "New",
            }
        )
        res_self_report = self.client.get(
            f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context"
        )
        self.assertEqual(res_self_report.status_code, 403)
        self.assertEqual(res_self_report.json()["errorCode"], "CONFLICT_OF_INTEREST")

        # Report mở hợp lệ từ leader_id
        open_report_id = uuid4()
        self.state.reports.append(
            {
                "report_id": open_report_id,
                "reporter_id": self.leader_id,
                "target_type": "Message",
                "target_id": target_id,
                "reason": "Ngôn từ không phù hợp",
                "status": "In Review",
            }
        )

        # Mod chỉ phụ trách danh mục 'File' -> MODERATION_CATEGORY_FORBIDDEN
        self._set_actor(self.mod_file_cat_id, "Moderator")
        res_wrong_cat = self.client.get(
            f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context"
        )
        self.assertEqual(res_wrong_cat.status_code, 403)
        self.assertEqual(res_wrong_cat.json()["errorCode"], "MODERATION_CATEGORY_FORBIDDEN")

        # Mod CNTT (general) -> 200, content=None & originalContent còn nguyên
        self._set_actor(self.mod_cntt_id, "Moderator")
        res_ok = self.client.get(
            f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context"
        )
        self.assertEqual(res_ok.status_code, 200)
        data = res_ok.json()["data"]
        self.assertEqual(data["reportIds"], [str(open_report_id)])
        self.assertIsNone(data["targetMessage"]["content"])
        self.assertEqual(data["targetMessage"]["originalContent"], "Nội dung vi phạm đã thu hồi")
        self.assertEqual(self.state.audit_logs[-1]["entity_type"], "group_messages")

        # Moderator tự bị báo cáo chính tin nhắn của mình -> CONFLICT_OF_INTEREST
        mod_own_msg_id = uuid4()
        self.state.group_messages.append(
            {
                "message_id": mod_own_msg_id,
                "group_id": self.group_id,
                "sender_id": self.mod_cntt_id,
                "content": "Tin của chính mod",
                "is_deleted": True,
                "deleted_at": base,
                "created_at": base,
            }
        )
        self.state.reports.append(
            {
                "report_id": uuid4(),
                "reporter_id": self.leader_id,
                "target_type": "Message",
                "target_id": mod_own_msg_id,
                "reason": "Vi phạm",
                "status": "New",
            }
        )
        res_self_msg = self.client.get(
            f"/api/study-groups/{self.group_id}/messages/{mod_own_msg_id}/moderation-context"
        )
        self.assertEqual(res_self_msg.status_code, 403)
        self.assertEqual(res_self_msg.json()["errorCode"], "CONFLICT_OF_INTEREST")

        # SchoolAdmin & DepartmentAdmin đúng khoa vẫn tra cứu bình thường (kể cả phòng Archived)
        self.state.study_groups[self.group_id]["status"] = "Archived"
        self._set_actor(self.dept_admin_cntt_id, "DepartmentAdmin")
        self.assertEqual(
            self.client.get(f"/api/study-groups/{self.group_id}/messages/{target_id}/moderation-context").status_code,
            200,
        )
        self._set_actor(self.school_admin_id, "SchoolAdmin")
        self.assertEqual(
            self.client.get(f"/api/study-groups/{self.group_id}/messages/{mod_own_msg_id}/moderation-context").status_code,
            200,
        )

    def test_socketio_delete_typing_access_recheck_and_moderated_event_shape(self) -> None:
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

            asyncio.run(
                socket_service.handle_send_message(
                    sid_member,
                    {"roomId": str(self.group_id), "content": "Tin nhắn qua Socket.IO"},
                )
            )
            msg_id = str(emitted[-1][1]["messageId"])  # type: ignore[index]
            emitted.clear()

            # Leader xóa tin người khác qua Socket.IO -> NOT_MESSAGE_AUTHOR
            asyncio.run(
                socket_service.handle_delete_message(
                    sid_leader,
                    {"roomId": str(self.group_id), "messageId": msg_id},
                )
            )
            self.assertEqual(emitted[-1][1]["errorCode"], "NOT_MESSAGE_AUTHOR")  # type: ignore[index]
            emitted.clear()

            # Chính chủ xóa trong 15p -> message_deleted với content=None
            asyncio.run(
                socket_service.handle_delete_message(
                    sid_member,
                    {"roomId": str(self.group_id), "messageId": msg_id},
                )
            )
            self.assertEqual(emitted[-1][0], "message_deleted")
            self.assertIsNone(emitted[-1][1]["content"])  # type: ignore[index]
            emitted.clear()

            # P2-1(d): notify_message_moderated đồng bộ isDeleted & deletedAt
            asyncio.run(socket_service.notify_message_moderated(str(self.group_id), msg_id))
            mod_payload = emitted[-1][1]
            assert isinstance(mod_payload, dict)
            self.assertTrue(mod_payload["isDeleted"])
            self.assertIsNotNone(mod_payload["deletedAt"])
            self.assertIsNone(mod_payload["content"])
            emitted.clear()

            # P2-3(a): Phòng bị Locked -> typing phải bị chặn & rời phòng
            self.state.study_groups[self.group_id]["status"] = "Locked"
            asyncio.run(
                socket_service.handle_typing(
                    sid_member,
                    {"roomId": str(self.group_id), "isTyping": True},
                )
            )
            self.assertEqual(emitted, [])
            self.assertNotIn(f"chat:{self.group_id}", joined_rooms[sid_member])


if __name__ == "__main__":
    unittest.main()
