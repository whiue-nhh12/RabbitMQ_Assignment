"""Publish one student course-registration event."""

from __future__ import annotations

import argparse
import uuid

import pika

from rabbitmq_common import EXCHANGE_NAME, connect_to_broker, declare_exchange, encode_event


def positive_credits(value: str) -> int:
    try:
        credits = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("số tín chỉ phải là số nguyên.") from exc
    if credits <= 0:
        raise argparse.ArgumentTypeError("số tín chỉ phải lớn hơn 0.")
    return credits


def event_uuid(value: str) -> str:
    try:
        return str(uuid.UUID(value))
    except (ValueError, AttributeError) as exc:
        raise argparse.ArgumentTypeError("event-id phải là UUID hợp lệ.") from exc


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Phát sự kiện sinh viên đăng ký môn học.")
    parser.add_argument("--student-id", required=True, help="Mã sinh viên, ví dụ SV001")
    parser.add_argument("--course-id", required=True, help="Mã môn học, ví dụ CS101")
    parser.add_argument("--credits", required=True, type=positive_credits, help="Số tín chỉ")
    parser.add_argument(
        "--event-id",
        type=event_uuid,
        help="UUID tùy chọn; dùng lại cùng UUID để minh họa sự kiện gửi trùng.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    event = {
        "event_id": args.event_id or str(uuid.uuid4()),
        "student_id": args.student_id.strip(),
        "course_id": args.course_id.strip(),
        "credits": args.credits,
    }
    if not event["student_id"] or not event["course_id"]:
        raise SystemExit("Mã sinh viên và mã môn không được để trống.")

    connection = connect_to_broker()
    try:
        channel = connection.channel()
        declare_exchange(channel)
        channel.confirm_delivery()
        try:
            channel.basic_publish(
                exchange=EXCHANGE_NAME,
                routing_key="",
                body=encode_event(event),
                properties=pika.BasicProperties(
                    content_type="application/json",
                    content_encoding="utf-8",
                    delivery_mode=pika.DeliveryMode.Persistent,
                    message_id=event["event_id"],
                ),
                mandatory=True,
            )
        except pika.exceptions.UnroutableError as exc:
            raise RuntimeError(
                "RabbitMQ chưa có queue subscriber nào liên kết. Hãy chạy mỗi consumer "
                "ít nhất một lần để tạo queue trước khi phát sự kiện."
            ) from exc
    finally:
        if connection.is_open:
            connection.close()

    print(
        "Đã phát sự kiện đăng ký: "
        f"event_id={event['event_id']}, student={event['student_id']}, "
        f"course={event['course_id']}, credits={event['credits']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
