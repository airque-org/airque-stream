"""Small Kafka helpers (extra: airque-stream[kafka])."""
from __future__ import annotations

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition


def _common(bootstrap: str) -> dict:
    options = {"bootstrap.servers": bootstrap}
    if bootstrap.startswith(("localhost:", "127.0.0.1:")):
        options["broker.address.family"] = "v4"   # the ports are published on 127.0.0.1 only
    return options


def consumer(bootstrap: str, group: str = "airque-stream-reader", **options) -> Consumer:
    return Consumer({**_common(bootstrap), "group.id": group, "enable.auto.commit": False, **options})


def end_offsets(bootstrap: str, topic: str, attempts: int = 5) -> dict[int, int]:
    client = consumer(bootstrap)
    try:
        for attempt in range(1, attempts + 1):
            try:
                meta = client.list_topics(topic, timeout=30).topics[topic]
                if meta.error:
                    raise RuntimeError(f"topic {topic} is not available: {meta.error.str()}")
                return {p: client.get_watermark_offsets(TopicPartition(topic, p), timeout=30)[1]
                        for p in meta.partitions}
            except KafkaException:
                # librdkafka may drop the bootstrap connection right after the first metadata reply.
                if attempt == attempts:
                    raise
                client.poll(0.5)
    finally:
        client.close()


def _text(data: bytes | None) -> str | None:
    return None if data is None else data.decode("utf-8", "replace")


def follow(bootstrap: str, start: dict[str, dict[int, int]]):
    """Yield (topic, key, value) from the given offsets for ever, and None when nothing is waiting."""
    client = consumer(bootstrap)
    try:
        client.assign([TopicPartition(topic, p, o) for topic, offsets in start.items() for p, o in offsets.items()])
        while True:
            message = client.poll(0.2)
            if message is None:
                yield None
            elif message.error():
                raise RuntimeError(message.error().str())
            else:
                yield message.topic(), _text(message.key()), _text(message.value())
    finally:
        client.close()


def follow_end(bootstrap: str, topics: dict[str, str]):
    """Follow {topic: name} from their ends as of now. Yields (name, partition, offset, key, value),
    and None when nothing is waiting. Data that expired before it was read is an error, not a gap."""
    offsets = [TopicPartition(topic, p, o) for topic in topics for p, o in end_offsets(bootstrap, topic).items()]
    client = consumer(bootstrap, **{"auto.offset.reset": "error"})
    client.assign(offsets)

    def messages():
        try:
            while True:
                message = client.poll(0.2)
                if message is None:
                    yield None
                elif message.error():
                    raise RuntimeError(message.error().str())
                else:
                    yield (topics[message.topic()], message.partition(), message.offset(),
                           _text(message.key()), _text(message.value()))
        finally:
            client.close()

    return messages()


def read_range(bootstrap: str, topic: str, start: dict[int, int], end: dict[int, int], timeout=120) -> list[tuple]:
    """(partition, offset, key, value) of the messages between two sets of offsets."""
    wanted = {p: end[p] for p in end if end[p] > start.get(p, 0)}
    if not wanted:
        return []
    client = consumer(bootstrap)
    values = []
    try:
        client.assign([TopicPartition(topic, p, start.get(p, 0)) for p in wanted])
        idle = 0
        while wanted:
            message = client.poll(1.0)
            if message is None:
                idle += 1
                if idle >= timeout:
                    raise TimeoutError(f"reading {topic} stalled")
                continue
            if message.error():
                raise RuntimeError(message.error().str())
            idle, partition = 0, message.partition()
            if partition not in wanted:
                continue
            if message.offset() < wanted[partition]:
                values.append((partition, message.offset(), _text(message.key()), _text(message.value())))
            if message.offset() >= wanted[partition] - 1:
                del wanted[partition]
        return values
    finally:
        client.close()


def topic_settings(bootstrap: str, topics: list[str]) -> dict[str, dict[str, str]]:
    """The configuration each topic really has."""
    from confluent_kafka.admin import AdminClient, ConfigResource

    client = AdminClient(_common(bootstrap))   # must outlive the futures
    futures = client.describe_configs([ConfigResource(ConfigResource.Type.TOPIC, topic) for topic in topics])
    return {resource.name: {name: entry.value for name, entry in future.result(timeout=30).items()}
            for resource, future in futures.items()}


def produce(bootstrap: str, topic: str, messages) -> int:
    """Send (key, value) pairs and wait until the broker has acknowledged all of them."""
    producer = Producer({**_common(bootstrap), "linger.ms": 50, "enable.idempotence": True})
    failed, count = [], 0

    def done(error, _message):
        if error:
            failed.append(str(error))

    for key, value in messages:
        while True:
            try:
                producer.produce(topic, key=key or None, value=value.encode("utf-8"), on_delivery=done)
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
        count += 1
    if producer.flush(120) or failed:
        raise RuntimeError(f"delivery to {topic} failed: {failed[:1]}")
    return count
