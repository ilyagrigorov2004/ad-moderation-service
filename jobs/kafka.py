import json
import os

REQUESTS_TOPIC = "moderation.requests"
DLQ_TOPIC = "moderation.requests.dlq"


def bootstrap_servers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def encode_json(data: object) -> bytes:
    return json.dumps(data, ensure_ascii=False).encode("utf-8")
