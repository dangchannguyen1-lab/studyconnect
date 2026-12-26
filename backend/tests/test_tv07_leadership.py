import asyncio
import copy
from datetime import datetime, timedelta, timezone
import json
import os
import unittest
from unittest.mock import AsyncMock, patch
from uuid import UUID, uuid4

os.environ.setdefault(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5432/studyconnect",
)
os.environ.setdefault("DB_OPTIONAL_ON_STARTUP", "true")
os.environ.setdefault(
    "JWT_SECRET_KEY",
    "test-jwt-secret-key-at-least-32-chars-for-tv07",
)

from fastapi.concurrency import run_in_threadpool as real_run_in_threadpool
from fastapi.testclient import TestClient
import jwt
from socketio.exceptions import ConnectionRefusedError

from app.config.db import get_db_pool
from app.config.env import settings
from app.main import fastapi_app
from app.modules.auth.dependencies import get_current_user
from app.modules.chat import socket_service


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
        self._rows = rows or []

    def fetchone(self) -> tuple[object, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[object, ...]]:
        return list(self._rows)


class _InMemoryState:
    def __init__(self) -> None:
        self.system_configs: dict[str, str] = {
            "waitlist_hold_hours": "24",
            "max_active_groups_per_student": "10",
            "message_delete_window_minutes": "15",
        }
        self.departments: dict[UUID, dict[str, object]] = {}
        self.users: dict[UUID, dict[str, object]] = {}
        self.role_assignments: list[dict[str, object]] = []
        self.study_groups: dict[UUID, dict[str, object]] = {}
        self.memberships: list[dict[str, object]] = []
        self.group_messages: list[dict[str, object]] = []
        self.join_requests: list[dict[str, object]] = []
        self.group_files: dict[UUID, dict[str, object]] = {}
        self.file_download_requests: list[dict[str, object]] = []
        self.notifications: list[dict[str, object]] = []
        self.audit_logs: list[dict[str, object]] = []
        self.executed_sql: list[str] = []


class _FakeTransaction:
    """Hỗ trợ rollback state thật khi có exception xảy ra trong transaction."""

    def __init__(self, state: _InMemoryState) -> None:
        self._state = state
        self._snapshot: dict[str, object] | None = None

    def __enter__(self) -> "_FakeTransaction":
        self._snapshot = copy.deepcopy(self._state.__dict__)
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        if exc_type is not None and self._snapshot is not None:
            self._state.__dict__.clear()
            self._state.__dict__.update(self._snapshot)
        return None


class _FakeConnection:
    def __init__(self, state: _InMemoryState) -> None:
        self.state = state

    def __enter__(self) -> "_FakeConnection":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        return None

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction(self.state)

    def execute(self, query: str, params: object = None) -> _FakeResult:
        sql = " ".join(query.split())
        self.state.executed_sql.append(sql)
        args = tuple(params) if isinstance(params, (tuple, list)) else ()

        if "FROM system_configs WHERE config_key" in sql:
            val = self.state.system_configs.get(str(args[0]))
            return _FakeResult([(val,)] if val is not None else [])

        if "INSERT INTO audit_logs" in sql:
            actor_id, action, entity_id, reason, metadata_raw = args
            metadata = json.loads(metadata_raw) if isinstance(metadata_raw, str) else None
            self.state.audit_logs.append(
                {
                    "actor_id": actor_id,
                    "action": action,
                    "entity_id": entity_id,
                    "reason": reason,
                    "metadata": metadata,
                }
            )
            return _FakeResult()

        if "INSERT INTO notifications" in sql:
            user_id, title, body, link_url = args
            self.state.notifications.append(
                {
                    "user_id": user_id,
                    "title": title,
                    "body": body,
                    "link_url": link_url,
                }
            )
            return _FakeResult()

        if "SELECT user_id, email, full_name, status::text FROM users WHERE user_id = %s" in sql:
            user = self.state.users.get(args[0])
            if user is None:
                return _FakeResult([])
            return _FakeResult(
                [(args[0], user.get("email", f"{args[0]}@student.hcmus.edu.vn"), user["full_name"], user.get("status", "Active"))]
            )

        if "SELECT role::text, department_id FROM user_role_assignments WHERE user_id = %s" in sql:
            role_rank = {"SchoolAdmin": 1, "DepartmentAdmin": 2, "Moderator": 3, "Student": 4}
            matched = [item for item in self.state.role_assignments if item["user_id"] == args[0]]
            matched.sort(key=lambda item: role_rank.get(str(item["role"]), 9))
            if not matched:
                return _FakeResult([])
            return _FakeResult([(matched[0]["role"], matched[0]["department_id"])])

        if "SELECT department_id FROM student_profiles WHERE user_id = %s" in sql:
            user = self.state.users.get(args[0])
            return _FakeResult([(user.get("department_id"),)] if user else [])

        if "SELECT DISTINCT ura.user_id FROM user_role_assignments ura JOIN users u" in sql:
            dept_id = args[0]
            admin_ids: set[UUID] = set()
            for item in self.state.role_assignments:
                user = self.state.users.get(item["user_id"])
                if not user or user.get("status", "Active") != "Active":
                    continue
                if item["role"] == "SchoolAdmin" or (
                    dept_id is not None
                    and item["role"] == "DepartmentAdmin"
                    and item["department_id"] == dept_id
                ):
                    admin_ids.add(item["user_id"])
            return _FakeResult([(uid,) for uid in sorted(admin_ids, key=str)])

        if "SELECT group_id, name, status::text, max_members, department_id FROM study_groups" in sql:
            group = self.state.study_groups.get(args[0])
            if group is None:
                return _FakeResult([])
            return _FakeResult(
                [
                    (
                        group["group_id"],
                        group["name"],
                        group["status"],
                        group["max_members"],
                        group["department_id"],
                    )
                ]
            )

        if "SELECT group_id, status::text, department_id FROM study_groups" in sql:
            group = self.state.study_groups.get(args[0])
            if group is None:
                return _FakeResult([])
            return _FakeResult(
                [(group["group_id"], group["status"], group["department_id"])]
            )

        if "FROM user_role_assignments WHERE user_id = %s AND role = 'DepartmentAdmin'" in sql:
            user_id, dept_id = args
            matched = any(
                item["user_id"] == user_id
                and item["role"] == "DepartmentAdmin"
                and item["department_id"] == dept_id
                for item in self.state.role_assignments
            )
            return _FakeResult([(1,)] if matched else [])

        if "SELECT 1 FROM group_memberships gm JOIN users u ON u.user_id = gm.user_id JOIN study_groups sg" in sql:
            group_id, user_id = args
            group = self.state.study_groups.get(group_id)
            user = self.state.users.get(user_id)
            if not group or not user:
                return _FakeResult([])
            if user.get("status", "Active") != "Active" or group["status"] not in ("Active", "Full"):
                return _FakeResult([])
            matched = any(
                m["group_id"] == group_id and m["user_id"] == user_id and m["is_active"] is True
                for m in self.state.memberships
            )
            return _FakeResult([(1,)] if matched else [])

        if "SELECT gm.membership_id, gm.group_role::text, u.status::text FROM group_memberships gm" in sql:
            group_id, user_id = args
            for member in self.state.memberships:
                if (
                    member["group_id"] == group_id
                    and member["user_id"] == user_id
                    and member["is_active"] is True
                ):
                    user_status = self.state.users[user_id].get("status", "Active")
                    return _FakeResult(
                        [(member["membership_id"], member["group_role"], user_status)]
                    )
            return _FakeResult([])

        if "SELECT membership_id, group_role::text FROM group_memberships" in sql:
            group_id, user_id = args
            for member in self.state.memberships:
                if (
                    member["group_id"] == group_id
                    and member["user_id"] == user_id
                    and member["is_active"] is True
                ):
                    return _FakeResult([(member["membership_id"], member["group_role"])])
            return _FakeResult([])

        if "SELECT 1 FROM group_memberships WHERE group_id = %s AND user_id = %s AND is_active = TRUE" in sql:
            group_id, user_id = args
            matched = any(
                member["group_id"] == group_id
                and member["user_id"] == user_id
                and member["is_active"] is True
                for member in self.state.memberships
            )
            return _FakeResult([(1,)] if matched else [])

        if "SELECT gm.user_id, u.full_name" in sql:
            group_id = args[0]
            role_rank = {"Leader": 1, "ViceLeader": 2, "Member": 3}
            active_members = [
                member
                for member in self.state.memberships
                if member["group_id"] == group_id and member["is_active"] is True
            ]
            active_members.sort(
                key=lambda item: (
                    role_rank.get(str(item["group_role"]), 9),
                    item["joined_at"],
                    str(item["membership_id"]),
                )
            )
            rows: list[tuple[object, ...]] = []
            for member in active_members:
                user = self.state.users[member["user_id"]]
                dept = (
                    self.state.departments.get(user["department_id"])
                    if user.get("department_id")
                    else None
                )
                rows.append(
                    (
                        member["user_id"],
                        user["full_name"],
                        user.get("avatar_url"),
                        member["group_role"],
                        dept["name"] if dept else None,
                        user.get("major"),
                        member["joined_at"],
                    )
                )
            return _FakeResult(rows)

        if "UPDATE group_memberships SET is_active = FALSE" in sql:
            membership_id = args[0]
            for member in self.state.memberships:
                if member["membership_id"] == membership_id:
                    member["is_active"] = False
                    member["group_role"] = "Member"
                    member["left_at"] = datetime.now(timezone.utc)
            return _FakeResult()

        if "UPDATE group_memberships SET group_role =" in sql:
            new_role, membership_id = str(args[0]), args[1]
            for member in self.state.memberships:
                if member["membership_id"] == membership_id:
                    member["group_role"] = new_role
            return _FakeResult()

        if "UPDATE file_download_requests SET status = 'Revoked'" in sql:
            requester_id, group_id = args
            group_file_ids = {
                file_id
                for file_id, file_row in self.state.group_files.items()
                if file_row["group_id"] == group_id
            }
            for req in self.state.file_download_requests:
                if (
                    req["requester_id"] == requester_id
                    and req["file_id"] in group_file_ids
                    and req["status"] in ("Pending", "Approved")
                ):
                    req["status"] = "Revoked"
            return _FakeResult()

        if "SELECT gm.membership_id, gm.user_id, gm.group_role::text, gm.joined_at, u.status::text" in sql:
            group_id, excluded_user_id = args
            remaining = [
                member
                for member in self.state.memberships
                if member["group_id"] == group_id
                and member["is_active"] is True
                and member["user_id"] != excluded_user_id
            ]
            remaining.sort(key=lambda item: (item["joined_at"], str(item["membership_id"])))
            return _FakeResult(
                [
                    (
                        item["membership_id"],
                        item["user_id"],
                        item["group_role"],
                        item["joined_at"],
                        self.state.users[item["user_id"]].get("status", "Active"),
                    )
                    for item in remaining
                ]
            )

        if "UPDATE study_groups SET status = 'Archived'" in sql:
            group = self.state.study_groups[args[0]]
            group["status"] = "Archived"
            group["archived_at"] = datetime.now(timezone.utc)
            return _FakeResult()

        if "UPDATE join_requests SET status = 'Cancelled'::join_request_status, waitlist_position = NULL, offer_expires_at = NULL" in sql:
            group_id = args[0]
            for req in self.state.join_requests:
                if req["group_id"] == group_id and req["status"] in ("Pending", "Waitlisted"):
                    req["status"] = "Cancelled"
                    req["waitlist_position"] = None
                    req["offer_expires_at"] = None
            return _FakeResult()

        if "UPDATE join_requests SET status = 'Expired'" in sql:
            group_id = args[0]
            now = datetime.now(timezone.utc)
            expired: list[tuple[object, ...]] = []
            for req in self.state.join_requests:
                if (
                    req["group_id"] == group_id
                    and req["status"] == "Waitlisted"
                    and req.get("offer_expires_at") is not None
                    and req["offer_expires_at"] <= now
                ):
                    req["status"] = "Expired"
                    req["waitlist_position"] = None
                    expired.append((req["request_id"], req["user_id"]))
            return _FakeResult(expired)

        if "SELECT COUNT(*) FROM group_memberships gm JOIN study_groups sg" in sql:
            user_id = args[0]
            allowed_statuses = {"Pending Approval", "Active", "Full", "Locked"}
            count = sum(
                1
                for member in self.state.memberships
                if member["user_id"] == user_id
                and member["is_active"] is True
                and self.state.study_groups[member["group_id"]]["status"] in allowed_statuses
            )
            return _FakeResult([(count,)])

        if "SELECT COUNT(*) FROM group_memberships WHERE group_id = %s AND is_active = TRUE" in sql:
            group_id = args[0]
            count = sum(
                1
                for member in self.state.memberships
                if member["group_id"] == group_id and member["is_active"] is True
            )
            return _FakeResult([(count,)])

        if "SELECT 1 FROM join_requests WHERE group_id = %s AND user_id = %s" in sql:
            group_id, user_id = args
            now = datetime.now(timezone.utc)
            matched = any(
                req["group_id"] == group_id
                and req["user_id"] == user_id
                and req["status"] == "Waitlisted"
                and req.get("offer_expires_at") is not None
                and req["offer_expires_at"] > now
                for req in self.state.join_requests
            )
            return _FakeResult([(1,)] if matched else [])

        if "SELECT COUNT(*) FROM join_requests WHERE group_id = %s AND status = 'Waitlisted'" in sql:
            group_id = args[0]
            now = datetime.now(timezone.utc)
            count = sum(
                1
                for req in self.state.join_requests
                if req["group_id"] == group_id
                and req["status"] == "Waitlisted"
                and req.get("offer_expires_at") is not None
                and req["offer_expires_at"] > now
            )
            return _FakeResult([(count,)])

        if "SELECT jr.request_id, jr.user_id, u.status::text FROM join_requests jr" in sql:
            group_id = args[0]
            candidates = [
                req
                for req in self.state.join_requests
                if req["group_id"] == group_id
                and req["status"] == "Waitlisted"
                and req.get("slot_offered_at") is None
            ]
            candidates.sort(
                key=lambda item: (
                    item["waitlist_position"] is None,
                    item["waitlist_position"] or 0,
                    item["created_at"],
                    str(item["request_id"]),
                )
            )
            if not candidates:
                return _FakeResult([])
            top = candidates[0]
            user_status = self.state.users.get(top["user_id"], {}).get("status", "Active")
            return _FakeResult([(top["request_id"], top["user_id"], user_status)])

        if "UPDATE join_requests SET status = 'Cancelled'" in sql:
            request_id = args[0]
            for req in self.state.join_requests:
                if req["request_id"] == request_id:
                    req["status"] = "Cancelled"
                    req["waitlist_position"] = None
            return _FakeResult()

        if "UPDATE join_requests SET slot_offered_at = NOW()" in sql:
            hold_hours, request_id = int(args[0]), args[1]
            now = datetime.now(timezone.utc)
            for req in self.state.join_requests:
                if req["request_id"] == request_id:
                    req["slot_offered_at"] = now
                    req["offer_expires_at"] = now + timedelta(hours=hold_hours)
                    req["waitlist_position"] = None
            return _FakeResult()

        if "WITH ranked AS" in sql and "UPDATE join_requests jr SET waitlist_position" in sql:
            group_id = args[0]
            waiting = [
                req
                for req in self.state.join_requests
                if req["group_id"] == group_id
                and req["status"] == "Waitlisted"
                and req.get("slot_offered_at") is None
            ]
            waiting.sort(
                key=lambda item: (
                    item["waitlist_position"] is None,
                    item["waitlist_position"] or 0,
                    item["created_at"],
                    str(item["request_id"]),
                )
            )
            for idx, req in enumerate(waiting, start=1):
                req["waitlist_position"] = idx
            return _FakeResult()

        if "UPDATE study_groups SET status = %s::group_status" in sql:
            new_status, group_id = args
            self.state.study_groups[group_id]["status"] = new_status
            return _FakeResult()

        if "SELECT u.user_id, u.full_name, u.avatar_url, gm.group_role::text FROM group_memberships gm" in sql:
            group_id, user_id = args
            user = self.state.users.get(user_id)
            if user is None or user.get("status") != "Active":
                return _FakeResult([])
            for mem in self.state.memberships:
                if mem["group_id"] == group_id and mem["user_id"] == user_id and mem["is_active"]:
                    return _FakeResult(
                        [(user_id, user["full_name"], user.get("avatar_url"), mem["group_role"])]
                    )
            return _FakeResult([])

        if "FROM group_messages m JOIN users u ON u.user_id = m.sender_id" in sql:
            window_minutes = int(args[0])
            group_id = args[1]
            limit = int(args[-1])
            now = datetime.now(timezone.utc)
            matching = [msg for msg in self.state.group_messages if msg["group_id"] == group_id]
            matching.sort(key=lambda item: (item["created_at"], str(item["message_id"])), reverse=True)
            rows = []
            for msg in matching[:limit]:
                sender = self.state.users.get(msg["sender_id"], {})
                active_mem = next(
                    (
                        m
                        for m in self.state.memberships
                        if m["group_id"] == group_id
                        and m["user_id"] == msg["sender_id"]
                        and m["is_active"]
                    ),
                    None,
                )
                within_win = (now - msg["created_at"]) <= timedelta(minutes=window_minutes)
                rows.append(
                    (
                        msg["message_id"],
                        msg["group_id"],
                        msg["sender_id"],
                        sender.get("full_name", "Unknown"),
                        sender.get("avatar_url"),
                        active_mem["group_role"] if active_mem else None,
                        active_mem is not None,
                        msg["content"],
                        msg["is_deleted"],
                        msg["deleted_at"],
                        msg["created_at"],
                        within_win,
                    )
                )
            return _FakeResult(rows)

        if "within_burst_cooldown" in sql and "FROM group_messages" in sql:
            return _FakeResult([])

        if "INSERT INTO group_messages" in sql:
            group_id, sender_id, content = args
            msg_id = uuid4()
            created_at = datetime.now(timezone.utc)
            self.state.group_messages.append(
                {
                    "message_id": msg_id,
                    "group_id": group_id,
                    "sender_id": sender_id,
                    "content": content,
                    "is_deleted": False,
                    "deleted_at": None,
                    "created_at": created_at,
                }
            )
            return _FakeResult([(msg_id, created_at)])

        if "UPDATE study_groups SET last_activity_at = NOW()" in sql:
            group_id = args[0]
            if group_id in self.state.study_groups:
                self.state.study_groups[group_id]["last_activity_at"] = datetime.now(timezone.utc)
                self.state.study_groups[group_id]["inactivity_warned_at"] = None
            return _FakeResult()

        raise AssertionError(f"Unexpected SQL in test fake: {sql}")


class _FakePool:
    def __init__(self, state: _InMemoryState) -> None:
        self.state = state

    def connection(self) -> _FakeConnection:
        return _FakeConnection(self.state)


class TestGroupLeadershipT17(unittest.TestCase):
    def setUp(self) -> None:
        self.state = _InMemoryState()
        self.pool = _FakePool(self.state)

        self.dept_cntt = uuid4()
        self.dept_toan = uuid4()
        self.state.departments[self.dept_cntt] = {"name": "Công nghệ thông tin"}
        self.state.departments[self.dept_toan] = {"name": "Toán - Tin học"}

        self.leader_id = uuid4()
        self.vice_old_id = uuid4()
        self.vice_new_id = uuid4()
        self.member_old_id = uuid4()
        self.member_new_id = uuid4()
        self.outsider_id = uuid4()
        self.moderator_id = uuid4()
        self.school_admin_id = uuid4()
        self.inactive_school_admin_id = uuid4()
        self.dept_admin_cntt_id = uuid4()
        self.dept_admin_toan_id = uuid4()

        base_time = datetime(2026, 12, 10, 8, 0, tzinfo=timezone.utc)
        for uid, name, dept, acc_status in [
            (self.leader_id, "Trưởng Nhóm", self.dept_cntt, "Active"),
            (self.vice_old_id, "Phó Nhóm Cũ", self.dept_cntt, "Active"),
            (self.vice_new_id, "Phó Nhóm Mới", self.dept_cntt, "Active"),
            (self.member_old_id, "Thành Viên Lâu Năm", self.dept_cntt, "Active"),
            (self.member_new_id, "Thành Viên Mới", self.dept_cntt, "Active"),
            (self.outsider_id, "Người Ngoài", self.dept_toan, "Active"),
            (self.moderator_id, "Người Kiểm Duyệt", self.dept_toan, "Active"),
            (self.school_admin_id, "Admin Trường", None, "Active"),
            (self.inactive_school_admin_id, "Admin Trường Bị Khóa", None, "Disabled"),
            (self.dept_admin_cntt_id, "Admin Khoa CNTT", self.dept_cntt, "Active"),
            (self.dept_admin_toan_id, "Admin Khoa Toán", self.dept_toan, "Active"),
        ]:
            self.state.users[uid] = {
                "full_name": name,
                "avatar_url": None,
                "department_id": dept,
                "major": "Kỹ thuật Phần mềm",
                "status": acc_status,
            }

        self.state.role_assignments.extend(
            [
                {
                    "user_id": self.school_admin_id,
                    "role": "SchoolAdmin",
                    "department_id": None,
                },
                {
                    "user_id": self.inactive_school_admin_id,
                    "role": "SchoolAdmin",
                    "department_id": None,
                },
                {
                    "user_id": self.dept_admin_cntt_id,
                    "role": "DepartmentAdmin",
                    "department_id": self.dept_cntt,
                },
                {
                    "user_id": self.dept_admin_toan_id,
                    "role": "DepartmentAdmin",
                    "department_id": self.dept_toan,
                },
                {
                    "user_id": self.moderator_id,
                    "role": "Moderator",
                    "department_id": self.dept_toan,
                },
            ]
        )

        self.group_id = uuid4()
        self.state.study_groups[self.group_id] = {
            "group_id": self.group_id,
            "name": "Nhóm CTDL & Giải Thuật",
            "status": "Active",
            "max_members": 10,
            "department_id": self.dept_cntt,
            "archived_at": None,
        }

        self.state.memberships.extend(
            [
                {
                    "membership_id": uuid4(),
                    "group_id": self.group_id,
                    "user_id": self.leader_id,
                    "group_role": "Leader",
                    "is_active": True,
                    "joined_at": base_time,
                    "left_at": None,
                },
                {
                    "membership_id": uuid4(),
                    "group_id": self.group_id,
                    "user_id": self.member_old_id,
                    "group_role": "Member",
                    "is_active": True,
                    "joined_at": base_time + timedelta(hours=1),
                    "left_at": None,
                },
                {
                    "membership_id": uuid4(),
                    "group_id": self.group_id,
                    "user_id": self.vice_old_id,
                    "group_role": "ViceLeader",
                    "is_active": True,
                    "joined_at": base_time + timedelta(hours=2),
                    "left_at": None,
                },
                {
                    "membership_id": uuid4(),
                    "group_id": self.group_id,
                    "user_id": self.vice_new_id,
                    "group_role": "ViceLeader",
                    "is_active": True,
                    "joined_at": base_time + timedelta(hours=3),
                    "left_at": None,
                },
                {
                    "membership_id": uuid4(),
                    "group_id": self.group_id,
                    "user_id": self.member_new_id,
                    "group_role": "Member",
                    "is_active": True,
                    "joined_at": base_time + timedelta(hours=4),
                    "left_at": None,
                },
            ]
        )

        self.current_user = {
            "id": str(self.leader_id),
            "email": "leader@student.hcmus.edu.vn",
            "full_name": "Trưởng Nhóm",
            "role": "Student",
            "faculty_id": str(self.dept_cntt),
            "status": "Active",
        }

        fastapi_app.dependency_overrides[get_db_pool] = lambda: self.pool
        fastapi_app.dependency_overrides[get_current_user] = lambda: self.current_user
        self.client = TestClient(fastapi_app)

    def tearDown(self) -> None:
        fastapi_app.dependency_overrides.clear()
        socket_service._room_messages.clear()
        socket_service._room_user_sids.clear()
        socket_service._sid_room_users.clear()

    def _set_actor(self, user_id: UUID, role: str = "Student") -> None:
        self.current_user = {
            "id": str(user_id),
            "email": f"{user_id}@student.hcmus.edu.vn",
            "full_name": str(self.state.users[user_id]["full_name"]),
            "role": role,
            "faculty_id": None,
            "status": "Active",
        }

    def test_p1_1_get_members_ordering_and_rbac_blocks_non_member_moderator(self) -> None:
        res = self.client.get(f"/api/study-groups/{self.group_id}/members")
        self.assertEqual(res.status_code, 200)
        items = res.json()["data"]["items"]
        self.assertEqual(
            [item["userId"] for item in items],
            [
                str(self.leader_id),
                str(self.vice_old_id),
                str(self.vice_new_id),
                str(self.member_old_id),
                str(self.member_new_id),
            ],
        )

        # [P1-1] Moderator không thuộc nhóm phải bị chặn 403 NOT_GROUP_MEMBER
        self._set_actor(self.moderator_id, "Moderator")
        res_mod = self.client.get(f"/api/study-groups/{self.group_id}/members")
        self.assertEqual(res_mod.status_code, 403)
        self.assertEqual(res_mod.json()["errorCode"], "NOT_GROUP_MEMBER")

        self._set_actor(self.outsider_id, "Student")
        res_outsider = self.client.get(f"/api/study-groups/{self.group_id}/members")
        self.assertEqual(res_outsider.status_code, 403)
        self.assertEqual(res_outsider.json()["errorCode"], "NOT_GROUP_MEMBER")

        self._set_actor(self.school_admin_id, "SchoolAdmin")
        self.assertEqual(
            self.client.get(f"/api/study-groups/{self.group_id}/members").status_code,
            200,
        )

        self._set_actor(self.dept_admin_cntt_id, "DepartmentAdmin")
        self.assertEqual(
            self.client.get(f"/api/study-groups/{self.group_id}/members").status_code,
            200,
        )

        self._set_actor(self.dept_admin_toan_id, "DepartmentAdmin")
        res_other_dept = self.client.get(f"/api/study-groups/{self.group_id}/members")
        self.assertEqual(res_other_dept.status_code, 403)
        self.assertEqual(res_other_dept.json()["errorCode"], "DEPARTMENT_SCOPE_FORBIDDEN")

        # Admin khoa khác nếu là thành viên active của phòng vẫn xem được
        self.state.memberships.append(
            {
                "membership_id": uuid4(),
                "group_id": self.group_id,
                "user_id": self.dept_admin_toan_id,
                "group_role": "Member",
                "is_active": True,
                "joined_at": datetime.now(timezone.utc),
                "left_at": None,
            }
        )
        self.assertEqual(
            self.client.get(f"/api/study-groups/{self.group_id}/members").status_code,
            200,
        )

    def test_appoint_and_revoke_vice_leader_including_suspended_demotion(self) -> None:
        res_appoint = self.client.patch(
            f"/api/study-groups/{self.group_id}/members/{self.member_new_id}/role",
            json={"groupRole": "ViceLeader"},
        )
        self.assertEqual(res_appoint.status_code, 200)
        self.assertEqual(res_appoint.json()["data"]["groupRole"], "ViceLeader")
        self.assertEqual(self.state.audit_logs[-1]["action"], "APPOINT_VICE_LEADER")
        self.assertEqual(self.state.notifications[-1]["link_url"], f"/groups/{self.group_id}")
        self.assertTrue(
            any("SET group_role = %s::member_group_role" in q for q in self.state.executed_sql)
        )

        # [P2-3] Vẫn cho phép bãi nhiệm Phó nhóm đang bị Temporarily Suspended về Member
        self.state.users[self.member_new_id]["status"] = "Temporarily Suspended"
        res_revoke_suspended = self.client.patch(
            f"/api/study-groups/{self.group_id}/members/{self.member_new_id}/role",
            json={"groupRole": "Member"},
        )
        self.assertEqual(res_revoke_suspended.status_code, 200)
        self.assertEqual(res_revoke_suspended.json()["data"]["groupRole"], "Member")
        self.assertEqual(self.state.audit_logs[-1]["action"], "REVOKE_VICE_LEADER")

        # Nhưng vẫn chặn bổ nhiệm thành viên đang bị khóa lên ViceLeader
        res_appoint_suspended = self.client.patch(
            f"/api/study-groups/{self.group_id}/members/{self.member_new_id}/role",
            json={"groupRole": "ViceLeader"},
        )
        self.assertEqual(res_appoint_suspended.status_code, 409)
        self.assertEqual(res_appoint_suspended.json()["errorCode"], "MEMBER_ACCOUNT_INACTIVE")
        self.state.users[self.member_new_id]["status"] = "Active"

        res_self = self.client.patch(
            f"/api/study-groups/{self.group_id}/members/{self.leader_id}/role",
            json={"groupRole": "Member"},
        )
        self.assertEqual(res_self.status_code, 400)
        self.assertEqual(res_self.json()["errorCode"], "CANNOT_CHANGE_OWN_ROLE")

        res_non_member = self.client.patch(
            f"/api/study-groups/{self.group_id}/members/{self.outsider_id}/role",
            json={"groupRole": "ViceLeader"},
        )
        self.assertEqual(res_non_member.status_code, 404)

        self._set_actor(self.vice_old_id)
        res_forbidden = self.client.patch(
            f"/api/study-groups/{self.group_id}/members/{self.member_new_id}/role",
            json={"groupRole": "ViceLeader"},
        )
        self.assertEqual(res_forbidden.status_code, 403)
        self.assertEqual(res_forbidden.json()["errorCode"], "GROUP_ROLE_FORBIDDEN")

    def test_transfer_leadership(self) -> None:
        res_self = self.client.post(
            f"/api/study-groups/{self.group_id}/transfer-leadership",
            json={"newLeaderId": str(self.leader_id)},
        )
        self.assertEqual(res_self.status_code, 400)
        self.assertEqual(res_self.json()["errorCode"], "CANNOT_TRANSFER_TO_SELF")

        self.state.users[self.member_old_id]["status"] = "Temporarily Suspended"
        res_inactive = self.client.post(
            f"/api/study-groups/{self.group_id}/transfer-leadership",
            json={"newLeaderId": str(self.member_old_id)},
        )
        self.assertEqual(res_inactive.status_code, 409)
        self.assertEqual(res_inactive.json()["errorCode"], "MEMBER_ACCOUNT_INACTIVE")
        self.state.users[self.member_old_id]["status"] = "Active"

        self._set_actor(self.member_old_id)
        res_forbidden = self.client.post(
            f"/api/study-groups/{self.group_id}/transfer-leadership",
            json={"newLeaderId": str(self.member_new_id)},
        )
        self.assertEqual(res_forbidden.status_code, 403)

        self._set_actor(self.leader_id)
        res_ok = self.client.post(
            f"/api/study-groups/{self.group_id}/transfer-leadership",
            json={"newLeaderId": str(self.member_old_id)},
        )
        self.assertEqual(res_ok.status_code, 200)
        roles = {
            m["user_id"]: m["group_role"]
            for m in self.state.memberships
            if m["group_id"] == self.group_id and m["is_active"]
        }
        self.assertEqual(roles[self.leader_id], "Member")
        self.assertEqual(roles[self.member_old_id], "Leader")
        self.assertEqual(self.state.audit_logs[-1]["action"], "TRANSFER_LEADERSHIP")
        self.assertEqual(self.state.notifications[-1]["user_id"], self.member_old_id)
        self.assertEqual(self.state.notifications[-1]["link_url"], f"/groups/{self.group_id}")

    def test_leave_leader_priority_1_designated_successor(self) -> None:
        res = self.client.post(
            f"/api/study-groups/{self.group_id}/leave",
            json={"successorId": str(self.member_new_id)},
        )
        self.assertEqual(res.status_code, 200)
        data = res.json()["data"]
        self.assertEqual(data["newLeaderId"], str(self.member_new_id))
        self.assertEqual(data["successionReason"], "designated")
        self.assertEqual(self.state.audit_logs[-1]["action"], "LEADER_LEFT_SUCCESSION")
        self.assertEqual(self.state.notifications[-1]["link_url"], f"/groups/{self.group_id}")

    def test_leave_leader_priority_2_earliest_vice_leader(self) -> None:
        res = self.client.post(f"/api/study-groups/{self.group_id}/leave", json={})
        self.assertEqual(res.status_code, 200)
        data = res.json()["data"]
        self.assertEqual(data["newLeaderId"], str(self.vice_old_id))
        self.assertEqual(data["successionReason"], "vice_leader")

    def test_leave_leader_priority_3_longest_standing_member(self) -> None:
        for member in self.state.memberships:
            if member["group_role"] == "ViceLeader":
                member["group_role"] = "Member"

        res = self.client.post(f"/api/study-groups/{self.group_id}/leave")
        self.assertEqual(res.status_code, 200)
        data = res.json()["data"]
        self.assertEqual(data["newLeaderId"], str(self.member_old_id))
        self.assertEqual(data["successionReason"], "longest_member")

    def test_leave_leader_invalid_successor_rolls_back_cleanly(self) -> None:
        res_self = self.client.post(
            f"/api/study-groups/{self.group_id}/leave",
            json={"successorId": str(self.leader_id)},
        )
        self.assertEqual(res_self.status_code, 400)
        self.assertEqual(res_self.json()["errorCode"], "INVALID_SUCCESSOR")

        res_outsider = self.client.post(
            f"/api/study-groups/{self.group_id}/leave",
            json={"successorId": str(self.outsider_id)},
        )
        self.assertEqual(res_outsider.status_code, 400)
        self.assertEqual(res_outsider.json()["errorCode"], "INVALID_SUCCESSOR")

        self.state.users[self.member_new_id]["status"] = "Disabled"
        res_disabled = self.client.post(
            f"/api/study-groups/{self.group_id}/leave",
            json={"successorId": str(self.member_new_id)},
        )
        self.assertEqual(res_disabled.status_code, 400)
        self.assertEqual(res_disabled.json()["errorCode"], "INVALID_SUCCESSOR")
        # Trưởng nhóm vẫn phải còn is_active = True do lỗi xảy ra trước khi rời phòng
        leader_row = next(m for m in self.state.memberships if m["user_id"] == self.leader_id)
        self.assertTrue(leader_row["is_active"])

    def test_p1_3_leave_last_member_archives_cancels_requests_and_notifies_scoped_admins(self) -> None:
        self.state.memberships = [
            member for member in self.state.memberships if member["user_id"] == self.leader_id
        ]
        now = datetime.now(timezone.utc)
        self.state.join_requests.extend(
            [
                {
                    "request_id": uuid4(),
                    "group_id": self.group_id,
                    "user_id": self.outsider_id,
                    "status": "Pending",
                    "waitlist_position": None,
                    "slot_offered_at": None,
                    "offer_expires_at": None,
                    "created_at": now,
                },
                {
                    "request_id": uuid4(),
                    "group_id": self.group_id,
                    "user_id": self.member_new_id,
                    "status": "Waitlisted",
                    "waitlist_position": 1,
                    "slot_offered_at": now,
                    "offer_expires_at": now + timedelta(hours=24),
                    "created_at": now,
                },
            ]
        )

        res = self.client.post(f"/api/study-groups/{self.group_id}/leave")
        self.assertEqual(res.status_code, 200)
        data = res.json()["data"]
        self.assertIsNone(data["newLeaderId"])
        self.assertEqual(data["successionReason"], "group_archived_empty")
        self.assertEqual(data["groupStatus"], "Archived")
        self.assertIsNotNone(self.state.study_groups[self.group_id]["archived_at"])
        self.assertEqual(self.state.audit_logs[-1]["action"], "GROUP_AUTO_ARCHIVED_EMPTY")

        # Toàn bộ Pending / Waitlisted của phòng bị chuyển sang Cancelled
        for req in self.state.join_requests:
            self.assertEqual(req["status"], "Cancelled")
            self.assertIsNone(req["waitlist_position"])
            self.assertIsNone(req["offer_expires_at"])

        # Chỉ SchoolAdmin Active và DepartmentAdmin Active đúng khoa CNTT nhận Notification
        notified_users = {n["user_id"] for n in self.state.notifications}
        self.assertEqual(notified_users, {self.school_admin_id, self.dept_admin_cntt_id})
        self.assertNotIn(self.dept_admin_toan_id, notified_users)
        self.assertNotIn(self.inactive_school_admin_id, notified_users)
        for notif in self.state.notifications:
            self.assertEqual(notif["link_url"], f"/groups/{self.group_id}")

    def test_p1_4_leave_endpoint_offloads_sync_db_to_threadpool(self) -> None:
        self._set_actor(self.member_old_id)
        with patch(
            "app.modules.group_members.controller.run_in_threadpool",
            new=AsyncMock(side_effect=real_run_in_threadpool),
        ) as mock_threadpool:
            res = self.client.post(f"/api/study-groups/{self.group_id}/leave")

        self.assertEqual(res.status_code, 200)
        mock_threadpool.assert_awaited_once()

    def test_p1_2_and_p1_5_full_socketio_jwt_join_leave_evict_and_block_rejoin(self) -> None:
        file_id = uuid4()
        self.state.group_files[file_id] = {"file_id": file_id, "group_id": self.group_id}
        self.state.file_download_requests.extend(
            [
                {
                    "download_req_id": uuid4(),
                    "file_id": file_id,
                    "requester_id": self.member_old_id,
                    "status": "Approved",
                },
                {
                    "download_req_id": uuid4(),
                    "file_id": file_id,
                    "requester_id": self.member_old_id,
                    "status": "Pending",
                },
                {
                    "download_req_id": uuid4(),
                    "file_id": file_id,
                    "requester_id": self.member_new_id,
                    "status": "Approved",
                },
            ]
        )

        sid = "sid-member-old-real-flow"
        sessions: dict[str, dict[str, object]] = {}
        joined_rooms: dict[str, set[str]] = {sid: {sid}}
        emitted: list[tuple[str, dict[str, object], dict[str, object]]] = []

        async def _fake_save_session(target_sid: str, data: dict[str, object]) -> None:
            sessions[target_sid] = dict(data)

        async def _fake_get_session(target_sid: str) -> dict[str, object]:
            return dict(sessions.get(target_sid, {}))

        async def _fake_enter_room(target_sid: str, room: str) -> None:
            joined_rooms.setdefault(target_sid, {target_sid}).add(room)

        async def _fake_leave_room(target_sid: str, room: str) -> None:
            joined_rooms.setdefault(target_sid, {target_sid}).discard(room)

        def _fake_rooms(target_sid: str) -> list[str]:
            return list(joined_rooms.get(target_sid, {target_sid}))

        async def _fake_emit(event: str, data: dict[str, object], **kwargs: object) -> None:
            emitted.append((event, data, kwargs))

        token = _sign_jwt(self.member_old_id, "member_old@student.hcmus.edu.vn")
        self._set_actor(self.member_old_id)

        with (
            patch.object(socket_service.sio, "save_session", side_effect=_fake_save_session),
            patch.object(socket_service.sio, "get_session", side_effect=_fake_get_session),
            patch.object(socket_service.sio, "enter_room", side_effect=_fake_enter_room),
            patch.object(socket_service.sio, "leave_room", side_effect=_fake_leave_room),
            patch.object(socket_service.sio, "rooms", side_effect=_fake_rooms),
            patch.object(socket_service.sio, "emit", side_effect=_fake_emit),
        ):
            # 1. Fail-Closed: thiếu JWT bị từ chối connect
            with self.assertRaises(ConnectionRefusedError):
                asyncio.run(socket_service.connect("sid-no-jwt", {}, None))

            # 2. Kết nối hợp lệ qua JWT & join_room bằng chuỗi str UUID viết hoa (không gọi tắt _track_room_member)
            asyncio.run(socket_service.connect(sid, {}, {"token": token}))
            asyncio.run(socket_service.handle_join_room(sid, str(self.group_id).upper()))
            self.assertIn(f"chat:{self.group_id}", joined_rooms[sid])

            # 3. Gửi tin nhắn với senderId giả mạo -> server phải ghi đè bằng session user_id thật
            asyncio.run(
                socket_service.handle_send_message(
                    sid,
                    {
                        "roomId": str(self.group_id).upper(),
                        "senderId": str(self.leader_id),
                        "senderName": "Kẻ Mạo Danh",
                        "content": "Xin chào nhóm",
                    },
                )
            )
            receive_events = [e for e in emitted if e[0] == "receive_message"]
            self.assertEqual(len(receive_events), 1)
            self.assertEqual(receive_events[0][1]["senderId"], str(self.member_old_id))
            self.assertEqual(receive_events[0][1]["senderName"], "Thành Viên Lâu Năm")

            # 4. Rời nhóm qua HTTP POST /leave -> thu hồi tải tệp + evict socket ngay lập tức
            emitted.clear()
            res = self.client.post(f"/api/study-groups/{self.group_id}/leave")
            self.assertEqual(res.status_code, 200)
            self.assertEqual(self.state.file_download_requests[0]["status"], "Revoked")
            self.assertEqual(self.state.file_download_requests[1]["status"], "Revoked")
            self.assertEqual(self.state.file_download_requests[2]["status"], "Approved")
            self.assertNotIn(f"chat:{self.group_id}", joined_rooms[sid])
            revoked_events = [e for e in emitted if e[0] == "room_access_revoked"]
            self.assertEqual(len(revoked_events), 1)
            self.assertEqual(revoked_events[0][1]["roomId"], str(self.group_id))

            # 5. Sau khi rời nhóm: gọi lại join_room và send_message đều bị chặn
            emitted.clear()
            asyncio.run(socket_service.handle_join_room(sid, str(self.group_id)))
            self.assertNotIn(f"chat:{self.group_id}", joined_rooms[sid])
            self.assertEqual(emitted[-1][0], "chat_error")

            emitted.clear()
            asyncio.run(
                socket_service.handle_send_message(
                    sid,
                    {"roomId": str(self.group_id), "content": "Thử gửi lại sau khi rời"},
                )
            )
            self.assertEqual(emitted[-1][0], "chat_error")

    def test_p1_2_socket_fails_closed_when_db_pool_is_none(self) -> None:
        fastapi_app.dependency_overrides.clear()
        fastapi_app.state.db_pool = None
        token = _sign_jwt(self.member_old_id, "member_old@student.hcmus.edu.vn")
        with self.assertRaises(ConnectionRefusedError):
            asyncio.run(socket_service.connect("sid-no-db", {}, {"token": token}))
        self.assertFalse(
            socket_service._check_active_group_access(str(self.group_id), str(self.member_old_id))
        )

    def test_leave_full_group_triggers_waitlist_skips_ineligible_and_recompresses(self) -> None:
        self.state.study_groups[self.group_id]["max_members"] = 5
        self.state.study_groups[self.group_id]["status"] = "Full"

        wait_user_suspended = uuid4()
        wait_user_eligible = uuid4()
        wait_user_remaining = uuid4()
        self.state.users[wait_user_suspended] = {
            "full_name": "Ứng Viên Bị Khóa",
            "status": "Temporarily Suspended",
        }
        self.state.users[wait_user_eligible] = {
            "full_name": "Ứng Viên Hợp Lệ",
            "status": "Active",
        }
        self.state.users[wait_user_remaining] = {
            "full_name": "Ứng Viên Tiếp Theo",
            "status": "Active",
        }

        now = datetime.now(timezone.utc)
        self.state.join_requests.extend(
            [
                {
                    "request_id": uuid4(),
                    "group_id": self.group_id,
                    "user_id": wait_user_suspended,
                    "status": "Waitlisted",
                    "waitlist_position": 1,
                    "slot_offered_at": None,
                    "offer_expires_at": None,
                    "created_at": now - timedelta(minutes=10),
                },
                {
                    "request_id": uuid4(),
                    "group_id": self.group_id,
                    "user_id": wait_user_eligible,
                    "status": "Waitlisted",
                    "waitlist_position": 2,
                    "slot_offered_at": None,
                    "offer_expires_at": None,
                    "created_at": now - timedelta(minutes=5),
                },
                {
                    "request_id": uuid4(),
                    "group_id": self.group_id,
                    "user_id": wait_user_remaining,
                    "status": "Waitlisted",
                    "waitlist_position": 3,
                    "slot_offered_at": None,
                    "offer_expires_at": None,
                    "created_at": now,
                },
            ]
        )

        self._set_actor(self.member_new_id)
        res_offer = self.client.post(f"/api/study-groups/{self.group_id}/leave")
        self.assertEqual(res_offer.status_code, 200)
        offer_data = res_offer.json()["data"]
        self.assertEqual(offer_data["waitlistOfferedUserId"], str(wait_user_eligible))
        self.assertEqual(offer_data["groupStatus"], "Full")
        self.assertEqual(self.state.join_requests[0]["status"], "Cancelled")
        self.assertIsNone(self.state.join_requests[0]["waitlist_position"])
        self.assertIsNotNone(self.state.join_requests[1]["slot_offered_at"])
        self.assertIsNotNone(self.state.join_requests[1]["offer_expires_at"])
        self.assertIsNone(self.state.join_requests[1]["waitlist_position"])
        self.assertEqual(self.state.join_requests[2]["waitlist_position"], 1)
        self.assertEqual(self.state.notifications[-1]["link_url"], f"/groups/{self.group_id}")

        self.state.join_requests.clear()
        self._set_actor(self.member_old_id)
        res_reopen = self.client.post(f"/api/study-groups/{self.group_id}/leave")
        self.assertEqual(res_reopen.status_code, 200)
        self.assertIsNone(res_reopen.json()["data"]["waitlistOfferedUserId"])
        self.assertEqual(res_reopen.json()["data"]["groupStatus"], "Active")
        self.assertEqual(self.state.study_groups[self.group_id]["status"], "Active")


if __name__ == "__main__":
    unittest.main()
