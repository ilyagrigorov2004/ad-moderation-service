import json
import os

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

REQUESTS_TOPIC = "moderation.requests"
DLQ_TOPIC = "moderation.requests.dlq"


def bootstrap_servers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def create_producer() -> AIOKafkaProducer:
    return AIOKafkaProducer(bootstrap_servers=bootstrap_servers(), acks="all")


def create_consumer(group_id: str) -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        REQUESTS_TOPIC,
        bootstrap_servers=bootstrap_servers(),
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )


def encode_json(data: object) -> bytes:
    return json.dumps(data, ensure_ascii=False).encode("utf-8")
