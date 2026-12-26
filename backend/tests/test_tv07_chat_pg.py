"""
Integration tests chạy SQL thật trên PostgreSQL 16 cho Task T-27 (TV-07).
Tự động bỏ qua (skip) nếu PostgreSQL không chạy ở môi trường hiện tại;
khi có DATABASE_URL thật (local PostgreSQL / CI / Reviewer), kiểm chứng đầy đủ
schema 001_init_schema.sql, make_interval(mins => %s), soft-delete 15 phút (BR-11),
cursor pagination (?before=/?after=), PROBE1-PROBE4 và kiểm duyệt (FR-CHAT-05).
"""

from datetime import datetime, timedelta, timezone
import os
import unittest
from uuid import UUID, uuid4

os.environ.setdefault(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5432/studyconnect",
)
os.environ.setdefault("DB_OPTIONAL_ON_STARTUP", "true")
os.environ.setdefault(
    "JWT_SECRET_KEY",
    "test-jwt-secret-key-at-least-32-chars-for-tv07-chat-pg",
)

from fastapi.testclient import TestClient
import psycopg
from psycopg_pool import ConnectionPool

from app.config.db import get_db_pool
from app.config.env import settings
from app.main import fastapi_app
from app.modules.auth.dependencies import get_current_user
from app.modules.chat import service as chat_service
from app.modules.chat.schemas import SendMessageInput


def _can_connect_postgres(dsn: str) -> bool:
    try:
        with psycopg.connect(dsn, connect_timeout=2) as conn:
            conn.execute("SELECT 1 FROM group_messages LIMIT 0")
        return True
    except Exception:
        return False


class TestGroupChatPostgresIntegration(unittest.TestCase):
    pool: ConnectionPool | None = None

    @classmethod
    def setUpClass(cls) -> None:
        dsn = os.environ.get("TEST_DATABASE_URL") or settings.database_url
        if not _can_connect_postgres(dsn):
            raise unittest.SkipTest(
                "PostgreSQL 16 chưa sẵn sàng hoặc chưa áp dụng schema 001_init_schema.sql."
            )
        cls.pool = ConnectionPool(conninfo=dsn, min_size=1, max_size=4, open=False)
        cls.pool.open(wait=True)

    @classmethod
    def tearDownClass(cls) -> None:
        if cls.pool is not None:
            cls.pool.close()

    def setUp(self) -> None:
        assert self.pool is not None
        self.suffix = uuid4().hex[:8]
        self.created_user_ids: list[UUID] = []
        self.created_dept_ids: list[UUID] = []
        self.created_group_ids: list[UUID] = []
        self.created_report_ids: list[UUID] = []
        self.current_user: dict[str, object] = {}

        fastapi_app.dependency_overrides[get_db_pool] = lambda: self.pool
        fastapi_app.dependency_overrides[get_current_user] = lambda: self.current_user
        self.client = TestClient(fastapi_app)

    def tearDown(self) -> None:
        fastapi_app.dependency_overrides.clear()
        assert self.pool is not None
        with self.pool.connection() as conn:
            with conn.transaction():
                if self.created_report_ids:
                    conn.execute(
                        "DELETE FROM reports WHERE report_id = ANY(%s)",
                        (self.created_report_ids,),
                    )
                if self.created_group_ids:
                    conn.execute(
                        """
                        DELETE FROM audit_logs
                        WHERE entity_type IN ('group_messages', 'group_message')
                          AND entity_id IN (
                              SELECT message_id FROM group_messages WHERE group_id = ANY(%s)
                          )
                        """,
                        (self.created_group_ids,),
                    )
                    conn.execute(
                        "DELETE FROM study_groups WHERE group_id = ANY(%s)",
                        (self.created_group_ids,),
                    )
                if self.created_user_ids:
                    conn.execute(
                        "DELETE FROM users WHERE user_id = ANY(%s)",
                        (self.created_user_ids,),
                    )
                if self.created_dept_ids:
                    conn.execute(
                        "DELETE FROM departments WHERE department_id = ANY(%s)",
                        (self.created_dept_ids,),
                    )

    def _create_department(self, code: str, name: str) -> UUID:
        assert self.pool is not None
        with self.pool.connection() as conn:
            row = conn.execute(
                "INSERT INTO departments (code, name) VALUES (%s, %s) RETURNING department_id",
                (f"{code}_{self.suffix}", name),
            ).fetchone()
            conn.commit()
        dept_id = row[0]
        self.created_dept_ids.append(dept_id)
        return dept_id

    def _create_user(self, label: str) -> UUID:
        assert self.pool is not None
        with self.pool.connection() as conn:
            row = conn.execute(
                """
                INSERT INTO users (email, password_hash, full_name, status)
                VALUES (%s, 'dummy-hash', %s, 'Active'::account_status)
                RETURNING user_id
                """,
                (f"{label}_{self.suffix}@student.hcmus.edu.vn", label),
            ).fetchone()
            conn.commit()
        user_id = row[0]
        self.created_user_ids.append(user_id)
        return user_id

    def _set_actor(self, user_id: UUID, role: str = "Student") -> None:
        self.current_user = {
            "id": str(user_id),
            "email": f"{user_id}@student.hcmus.edu.vn",
            "full_name": "PG User",
            "role": role,
            "faculty_id": None,
            "status": "Active",
        }

    def _seed_group(self, dept_id: UUID, leader_id: UUID, member_id: UUID, status: str = "Active") -> UUID:
        assert self.pool is not None
        old_warn_time = datetime.now(timezone.utc) - timedelta(days=15)
        with self.pool.connection() as conn:
            with conn.transaction():
                group_id = conn.execute(
                    """
                    INSERT INTO study_groups (
                        name, subject_name, group_type, department_id, purpose,
                        purpose_committed, privacy, max_members, waitlist_limit,
                        require_approval, status, created_by,
                        last_activity_at, inactivity_warned_at
                    )
                    VALUES (
                        'Nhóm Chat PG T-27', 'Mạng máy tính', 'Ôn thi', %s, 'Ôn thi cuối kỳ',
                        TRUE, 'Public', 10, 5, TRUE, %s::group_status, %s,
                        %s, %s
                    )
                    RETURNING group_id
                    """,
                    (dept_id, status, leader_id, old_warn_time, old_warn_time),
                ).fetchone()[0]
                self.created_group_ids.append(group_id)
                conn.execute(
                    """
                    INSERT INTO group_memberships (group_id, user_id, group_role, is_active)
                    VALUES
                        (%s, %s, 'Leader'::member_group_role, TRUE),
                        (%s, %s, 'Member'::member_group_role, TRUE)
                    """,
                    (group_id, leader_id, group_id, member_id),
                )
        return group_id

    def test_end_to_end_chat_soft_delete_cursor_and_moderation_on_postgres(self) -> None:
        assert self.pool is not None
        dept_a = self._create_department("CHAT_A", "Khoa CNTT")
        dept_b = self._create_department("CHAT_B", "Khoa Toán")

        leader_id = self._create_user("chat_leader")
        member_id = self._create_user("chat_member")
        mod_a_id = self._create_user("chat_mod_a")
        admin_b_id = self._create_user("chat_admin_b")

        with self.pool.connection() as conn:
            with conn.transaction():
                conn.execute(
                    """
                    INSERT INTO user_role_assignments (user_id, role, department_id, assigned_category)
                    VALUES
                        (%s, 'Moderator'::system_role_type, %s, 'general'),
                        (%s, 'DepartmentAdmin'::system_role_type, %s, NULL)
                    """,
                    (mod_a_id, dept_a, admin_b_id, dept_b),
                )

        # PROBE1: Phòng Locked -> gửi bị 403 -> mở lại Active gửi đúng câu đó vẫn reset mốc 14 ngày
        group_id = self._seed_group(dept_a, leader_id, member_id, status="Locked")
        self._set_actor(member_id)
        self.assertEqual(
            self.client.post(f"/api/study-groups/{group_id}/messages", json={"content": "Chao ca nhom hom nay"}).status_code,
            403,
        )
        with self.pool.connection() as conn:
            conn.execute("UPDATE study_groups SET status = 'Active'::group_status WHERE group_id = %s", (group_id,))
            conn.commit()

        send_res = self.client.post(
            f"/api/study-groups/{group_id}/messages",
            json={"content": "Chao ca nhom hom nay"},
        )
        self.assertEqual(send_res.status_code, 201)
        msg_id = UUID(send_res.json()["data"]["messageId"])

        with self.pool.connection() as conn:
            grp_row = conn.execute(
                "SELECT inactivity_warned_at FROM study_groups WHERE group_id = %s",
                (group_id,),
            ).fetchone()
            self.assertIsNone(grp_row[0])

        # PROBE2: fileUrl ghép vào content nhất quán giữa live & DB reload
        live_url = chat_service.send_group_message(
            self.pool,
            SendMessageInput(group_id, leader_id, "Xem slide nay", "https://example.com/slide.pdf"),
        )
        self.assertEqual(live_url["content"], "Xem slide nay\nhttps://example.com/slide.pdf")

        # Cursor ?before= & ?after= (PROBE4: empty after giữ nguyên latestMessageId)
        msg2_id = live_url["messageId"]
        before_res = self.client.get(f"/api/study-groups/{group_id}/messages?before={msg2_id}&limit=10")
        self.assertEqual([i["messageId"] for i in before_res.json()["data"]["items"]], [str(msg_id)])

        empty_after = self.client.get(f"/api/study-groups/{group_id}/messages?after={msg2_id}")
        self.assertEqual(empty_after.json()["data"]["items"], [])
        self.assertEqual(empty_after.json()["data"]["latestMessageId"], msg2_id)

        # P1-1: Xóa mềm trả content=None; khác tác giả -> 403 NOT_MESSAGE_AUTHOR; quá 15p -> 403 MESSAGE_DELETE_WINDOW_EXPIRED
        self._set_actor(leader_id)
        not_author = self.client.delete(f"/api/study-groups/{group_id}/messages/{msg_id}")
        self.assertEqual(not_author.status_code, 403)
        self.assertEqual(not_author.json()["errorCode"], "NOT_MESSAGE_AUTHOR")

        self._set_actor(member_id)
        del_res = self.client.delete(f"/api/study-groups/{group_id}/messages/{msg_id}")
        self.assertEqual(del_res.status_code, 200)
        self.assertIsNone(del_res.json()["data"]["content"])

        with self.pool.connection() as conn:
            old_msg_id = conn.execute(
                """
                INSERT INTO group_messages (group_id, sender_id, content, created_at)
                VALUES (%s, %s, 'Tin nhắn cũ 20 phút', NOW() - INTERVAL '20 minutes')
                RETURNING message_id
                """,
                (group_id, member_id),
            ).fetchone()[0]
            rejected_rep_id = conn.execute(
                """
                INSERT INTO reports (reporter_id, target_type, target_id, department_id, reason, status)
                VALUES (%s, 'Group'::report_target_type, %s, %s, 'Old rejected', 'Rejected'::report_status)
                RETURNING report_id
                """,
                (leader_id, group_id, dept_a),
            ).fetchone()[0]
            self.created_report_ids.append(rejected_rep_id)
            conn.commit()

        expired_res = self.client.delete(f"/api/study-groups/{group_id}/messages/{old_msg_id}")
        self.assertEqual(expired_res.status_code, 403)
        self.assertEqual(expired_res.json()["errorCode"], "MESSAGE_DELETE_WINDOW_EXPIRED")

        # PROBE3: Report Group Rejected cũ không cho Moderator xem tin đã xóa mềm
        self._set_actor(mod_a_id, "Moderator")
        blocked_mod = self.client.get(f"/api/study-groups/{group_id}/messages/{msg_id}/moderation-context")
        self.assertEqual(blocked_mod.status_code, 403)
        self.assertEqual(blocked_mod.json()["errorCode"], "REPORT_REQUIRED_FOR_MODERATION")

        # Mở report mới -> Moderator xem được originalContent
        with self.pool.connection() as conn:
            open_rep_id = conn.execute(
                """
                INSERT INTO reports (reporter_id, target_type, target_id, department_id, reason, status)
                VALUES (%s, 'Message'::report_target_type, %s, %s, 'Spam / Vi phạm', 'New'::report_status)
                RETURNING report_id
                """,
                (leader_id, msg_id, dept_a),
            ).fetchone()[0]
            self.created_report_ids.append(open_rep_id)
            conn.commit()

        mod_res = self.client.get(f"/api/study-groups/{group_id}/messages/{msg_id}/moderation-context")
        self.assertEqual(mod_res.status_code, 200)
        self.assertIsNone(mod_res.json()["data"]["targetMessage"]["content"])
        self.assertEqual(mod_res.json()["data"]["targetMessage"]["originalContent"], "Chao ca nhom hom nay")

        # Admin khoa khác bị chặn 403
        self._set_actor(admin_b_id, "DepartmentAdmin")
        self.assertEqual(
            self.client.get(f"/api/study-groups/{group_id}/messages/{msg_id}/moderation-context").status_code,
            403,
        )


if __name__ == "__main__":
    unittest.main()
