"""Shared RabbitMQ configuration and enrollment event helpers."""

from __future__ import annotations

import json
import os
import time
import uuid
from typing import Any

import pika


EXCHANGE_NAME = "enrollment.events"
EXCHANGE_TYPE = "fanout"
DEFAULT_RABBITMQ_URL = "amqp://rabbit_user:rabbit_pass@localhost:5672/%2F"


def connect_to_broker() -> pika.BlockingConnection:
    """Connect to RabbitMQ, allowing the broker time to finish starting."""
    url = os.getenv("RABBITMQ_URL", DEFAULT_RABBITMQ_URL)
    params = pika.URLParameters(url)
    params.connection_attempts = 1
    params.socket_timeout = 5
    params.heartbeat = 60
    params.blocked_connection_timeout = 30

    attempts = max(1, int(os.getenv("RABBITMQ_CONNECT_ATTEMPTS", "15")))
    retry_delay = max(0.1, float(os.getenv("RABBITMQ_RETRY_DELAY", "2")))

    for attempt in range(1, attempts + 1):
        try:
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError as exc:
            if attempt == attempts:
                raise RuntimeError(
                    f"Không kết nối được RabbitMQ tại {url}. Hãy kiểm tra Docker Compose "
                    "và biến RABBITMQ_URL."
                ) from exc
            print(
                f"RabbitMQ chưa sẵn sàng (lần {attempt}/{attempts}); "
                f"thử lại sau {retry_delay:g} giây..."
            )
            time.sleep(retry_delay)

    raise RuntimeError("Hết số lần thử kết nối RabbitMQ.")


def declare_exchange(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    channel.exchange_declare(
        exchange=EXCHANGE_NAME,
        exchange_type=EXCHANGE_TYPE,
        durable=True,
    )


def queue_name_for(consumer_name: str) -> str:
    """Return a private queue, or a shared queue for the competing-consumer demo."""
    mode = os.getenv("QUEUE_MODE", "fanout").strip().lower()
    if mode == "shared":
        return "enrollment.shared"
    if mode != "fanout":
        raise ValueError("QUEUE_MODE chỉ nhận 'fanout' hoặc 'shared'.")
    return f"enrollment.{consumer_name}"


def validate_event(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("Nội dung sự kiện phải là một JSON object.")

    try:
        event_id = str(uuid.UUID(str(value["event_id"])))
    except (KeyError, ValueError, TypeError, AttributeError) as exc:
        raise ValueError("event_id phải là UUID hợp lệ.") from exc

    student_id = value.get("student_id")
    course_id = value.get("course_id")
    credits = value.get("credits")

    if not isinstance(student_id, str) or not student_id.strip():
        raise ValueError("student_id không được để trống.")
    if not isinstance(course_id, str) or not course_id.strip():
        raise ValueError("course_id không được để trống.")
    if isinstance(credits, bool) or not isinstance(credits, int) or credits <= 0:
        raise ValueError("credits phải là số nguyên dương.")

    return {
        "event_id": event_id,
        "student_id": student_id.strip(),
        "course_id": course_id.strip(),
        "credits": credits,
    }


def encode_event(event: dict[str, Any]) -> bytes:
    return json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
