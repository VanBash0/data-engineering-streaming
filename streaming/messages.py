import json
from datetime import datetime, timezone

from kafka.structs import OffsetAndMetadata
from kafka import KafkaProducer, KafkaConsumer

from .config import BOOTSTRAP


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def encode(value):
    return json.dumps(value, ensure_ascii=False).encode("utf-8")


def decode(value):
    return json.loads(value.decode("utf-8"))


def producer():
    return KafkaProducer(bootstrap_servers=BOOTSTRAP, value_serializer=encode, acks="all",
                         request_timeout_ms=30000, max_request_size=10485760)


def consumer(topic, group, max_records):
    return KafkaConsumer(topic, bootstrap_servers=BOOTSTRAP, group_id=group,
                         enable_auto_commit=False, auto_offset_reset="earliest",
                         value_deserializer=decode, max_poll_records=max_records,
                         max_poll_interval_ms=600000, fetch_max_bytes=10485760)


def commit_offset(client, partition, offset):
    client.commit({partition: OffsetAndMetadata(offset + 1, "", -1)})
