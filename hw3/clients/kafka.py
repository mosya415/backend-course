import os

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer


def bootstrap_servers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def producer_client() -> AIOKafkaProducer:
    return AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers(),
        enable_idempotence=True,
        request_timeout_ms=5_000,
    )


def consumer_client(topic: str) -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers(),
        group_id="moderation-worker",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
