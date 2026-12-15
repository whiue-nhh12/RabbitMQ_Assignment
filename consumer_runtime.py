"""Common durable queue and manual-ack loop for the three subscribers."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import pika

from rabbitmq_common import (
    EXCHANGE_NAME,
    connect_to_broker,
    declare_exchange,
    queue_name_for,
    validate_event,
)


EventHandler = Callable[[dict[str, Any]], None]


def consume_forever(consumer_name: str, description: str, handle_event: EventHandler) -> None:
    queue_name = queue_name_for(consumer_name)
    connection = connect_to_broker()
    channel = connection.channel()
    declare_exchange(channel)
    private_queue = f"enrollment.{consumer_name}"
    if queue_name != private_queue:
        # Isolate the shared-queue demonstration from the normal per-subscriber
        # queues so those queues do not accumulate a second copy of demo messages.
        channel.queue_declare(queue=private_queue, durable=True)
        channel.queue_unbind(queue=private_queue, exchange=EXCHANGE_NAME)
    channel.queue_declare(queue=queue_name, durable=True)
    channel.queue_bind(queue=queue_name, exchange=EXCHANGE_NAME)
    channel.basic_qos(prefetch_count=1)

    def on_message(
        consumer_channel: pika.adapters.blocking_connection.BlockingChannel,
        method: pika.spec.Basic.Deliver,
        properties: pika.spec.BasicProperties,
        body: bytes,
    ) -> None:
        del properties
        try:
            event = validate_event(json.loads(body))
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            print(f"Bỏ bản tin không hợp lệ: {exc}")
            consumer_channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return

        try:
            handle_event(event)
        except Exception as exc:
            print(
                f"Lỗi xử lý {event['event_id']}: {exc}. "
                "Bản tin được trả lại queue để thử lại."
            )
            consumer_channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            return

        consumer_channel.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=False)
    print(
        f"{description} đang nghe queue '{queue_name}' qua exchange '{EXCHANGE_NAME}'. "
        "Nhấn Ctrl+C để dừng."
    )

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("Đang dừng consumer...")
        if channel.is_open:
            channel.stop_consuming()
    finally:
        if connection.is_open:
            connection.close()
