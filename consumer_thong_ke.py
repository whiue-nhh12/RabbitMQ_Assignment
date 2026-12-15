"""Count enrollment events by course, with event-ID deduplication."""

from __future__ import annotations

import sqlite3

from consumer_runtime import consume_forever
from rabbitmq_common import validate_event
from storage import apply_once, database_path, ensure_schema


DB_PATH = database_path("statistics")
SCHEMA = """
CREATE TABLE IF NOT EXISTS course_stats (
    course_id TEXT PRIMARY KEY,
    enrollment_count INTEGER NOT NULL DEFAULT 0
);
"""
ensure_schema(DB_PATH, SCHEMA)


def handle_event(event: dict[str, object]) -> None:
    event = validate_event(event)
    course_id = event["course_id"]
    event_id = event["event_id"]

    def update(connection: sqlite3.Connection) -> None:
        connection.execute(
            """
            INSERT INTO course_stats (course_id, enrollment_count)
            VALUES (?, 1)
            ON CONFLICT(course_id) DO UPDATE SET
                enrollment_count = enrollment_count + 1
            """,
            (course_id,),
        )

    inserted = apply_once(DB_PATH, event_id, update)
    if not inserted:
        print(f"Bỏ qua sự kiện trùng {event_id}; thống kê không đổi.")
        return

    with sqlite3.connect(DB_PATH) as connection:
        count = connection.execute(
            "SELECT enrollment_count FROM course_stats WHERE course_id = ?",
            (course_id,),
        ).fetchone()[0]
    print(f"Thống kê: môn {course_id} có {count} lượt đăng ký.")


def main() -> None:
    consume_forever("statistics", "Chương trình Thống kê sĩ số", handle_event)


if __name__ == "__main__":
    main()
