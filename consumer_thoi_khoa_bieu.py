"""Maintain and print each student's registered course list."""

from __future__ import annotations

import sqlite3

from consumer_runtime import consume_forever
from rabbitmq_common import validate_event
from storage import apply_once, database_path, ensure_schema


DB_PATH = database_path("timetable")
SCHEMA = """
CREATE TABLE IF NOT EXISTS courses (
    student_id TEXT NOT NULL,
    course_id TEXT NOT NULL,
    credits INTEGER NOT NULL,
    PRIMARY KEY (student_id, course_id)
);
"""
ensure_schema(DB_PATH, SCHEMA)


def handle_event(event: dict[str, object]) -> None:
    event = validate_event(event)
    student_id = event["student_id"]
    course_id = event["course_id"]
    credits = event["credits"]
    event_id = event["event_id"]

    def update(connection: sqlite3.Connection) -> None:
        connection.execute(
            "INSERT OR IGNORE INTO courses (student_id, course_id, credits) VALUES (?, ?, ?)",
            (student_id, course_id, credits),
        )

    inserted = apply_once(DB_PATH, event_id, update)
    if not inserted:
        print(f"Bỏ qua sự kiện trùng {event_id}; thời khóa biểu không đổi.")
        return

    with sqlite3.connect(DB_PATH) as connection:
        rows = connection.execute(
            "SELECT course_id, credits FROM courses WHERE student_id = ? ORDER BY course_id",
            (student_id,),
        ).fetchall()
    courses = ", ".join(f"{course} ({course_credits} TC)" for course, course_credits in rows)
    print(f"Thời khóa biểu {student_id}: {courses}")


def main() -> None:
    consume_forever("timetable", "Chương trình Thời khóa biểu", handle_event)


if __name__ == "__main__":
    main()
