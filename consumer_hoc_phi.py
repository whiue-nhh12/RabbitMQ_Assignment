"""Accumulate tuition by student, with event-ID deduplication."""

from __future__ import annotations

import os
import sqlite3

from consumer_runtime import consume_forever
from rabbitmq_common import validate_event
from storage import apply_once, database_path, ensure_schema


DB_PATH = database_path("tuition")
SCHEMA = """
CREATE TABLE IF NOT EXISTS tuition_totals (
    student_id TEXT PRIMARY KEY,
    total_credits INTEGER NOT NULL DEFAULT 0,
    total_amount INTEGER NOT NULL DEFAULT 0
);
"""


def tuition_per_credit() -> int:
    raw_value = os.getenv("TUITION_PER_CREDIT", "100000")
    try:
        amount = int(raw_value)
    except ValueError as exc:
        raise RuntimeError("TUITION_PER_CREDIT phải là số nguyên không âm.") from exc
    if amount < 0:
        raise RuntimeError("TUITION_PER_CREDIT phải là số nguyên không âm.")
    return amount


RATE = tuition_per_credit()
ensure_schema(DB_PATH, SCHEMA)


def handle_event(event: dict[str, object]) -> None:
    event = validate_event(event)
    student_id = event["student_id"]
    course_id = event["course_id"]
    credits = event["credits"]
    event_id = event["event_id"]
    amount = credits * RATE

    def update(connection: sqlite3.Connection) -> None:
        connection.execute(
            """
            INSERT INTO tuition_totals (student_id, total_credits, total_amount)
            VALUES (?, ?, ?)
            ON CONFLICT(student_id) DO UPDATE SET
                total_credits = total_credits + excluded.total_credits,
                total_amount = total_amount + excluded.total_amount
            """,
            (student_id, credits, amount),
        )

    inserted = apply_once(DB_PATH, event_id, update)
    if not inserted:
        print(f"Bỏ qua sự kiện trùng {event_id}; tổng học phí không đổi.")
        return

    with sqlite3.connect(DB_PATH) as connection:
        total_credits, total_amount = connection.execute(
            "SELECT total_credits, total_amount FROM tuition_totals WHERE student_id = ?",
            (student_id,),
        ).fetchone()

    print(
        f"Học phí: {student_id} đăng ký {course_id}, {credits} tín chỉ "
        f"({amount:,} VND). Tổng: {total_credits} tín chỉ, {total_amount:,} VND."
    )


def main() -> None:
    print(f"Đơn giá đang dùng: {RATE:,} VND/tín chỉ.")
    consume_forever("tuition", "Chương trình Học phí", handle_event)


if __name__ == "__main__":
    main()
