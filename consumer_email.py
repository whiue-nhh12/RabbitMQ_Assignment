"""Send student enrollment confirmation emails, with event-ID deduplication."""

from __future__ import annotations

import sqlite3

from consumer_runtime import consume_forever
from rabbitmq_common import validate_event
from storage import apply_once, database_path, ensure_schema


DB_PATH = database_path("email")
SCHEMA = """
CREATE TABLE IF NOT EXISTS sent_emails (
    event_id TEXT PRIMARY KEY,
    student_id TEXT NOT NULL,
    course_id TEXT NOT NULL,
    credits INTEGER NOT NULL,
    sent_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""
ensure_schema(DB_PATH, SCHEMA)


def handle_event(event: dict[str, object]) -> None:
    """Record the email log once per event ID and print confirmation."""
    event = validate_event(event)
    event_id = event["event_id"]
    student_id = event["student_id"]
    course_id = event["course_id"]
    credits = event["credits"]

    def update(connection: sqlite3.Connection) -> None:
        connection.execute(
            """
            INSERT INTO sent_emails (event_id, student_id, course_id, credits)
            VALUES (?, ?, ?, ?)
            """,
            (event_id, student_id, course_id, credits),
        )

    inserted = apply_once(DB_PATH, event_id, update)
    if not inserted:
        print(f"Bỏ qua sự kiện trùng {event_id}; không gửi lại email.")
        return

    print(
        f"Đã gửi email cho SV {student_id}: đăng ký môn {course_id} ({credits} tín chỉ)."
    )


def main() -> None:
    consume_forever("email", "Chương trình Email", handle_event)


if __name__ == "__main__":
    main()
