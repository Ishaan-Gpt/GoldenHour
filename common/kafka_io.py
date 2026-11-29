"""Shared Kafka plumbing for every Golden Hour stage.

Settings come only from environment variables, filled in on the Condense deploy panel.
Nothing secret is baked into the image.

The Kafka client is pure Python (kafka-python), shipped as a wheel in /vendor. Condense
build machines can't reach PyPI, so the Docker image installs it with no network.

Delivery is at-least-once. A consumer offset is committed only after the broker has
acknowledged the outputs. If a stage is killed mid-batch, Kafka hands the same events to
its replacement. Each stage rebuilds its state from its own output topic, so a replay
never produces a second incident or a second dispatch.
"""
from __future__ import annotations

import json
import logging
import os
import signal
import time
from typing import Callable, Iterable

log = logging.getLogger("kafka_io")


def env(name: str, default: str | None = None, required: bool = False) -> str:
    value = os.environ.get(name, default)
    if required and not value:
        raise SystemExit(f"missing required environment variable {name}")
    return value or ""


def topic(name: str) -> str:
    """Prefix a topic or group with TOPIC_PREFIX (e.g. "byterunners_").

    The shared Condense cluster's ACL only allows names that start with the team prefix.
    """
    prefix = env("TOPIC_PREFIX", "")
    if not prefix or name.startswith(prefix):
        return name
    return prefix + name


def unprefix(name: str) -> str:
    prefix = env("TOPIC_PREFIX", "")
    return name[len(prefix):] if prefix and name.startswith(prefix) else name


def base_config() -> dict:
    conf = {
        "bootstrap_servers": env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(","),
        "client_id": env("CLIENT_ID", os.environ.get("HOSTNAME", "goldenhour")),
        "reconnect_backoff_ms": 500,
        "reconnect_backoff_max_ms": 10_000,
        "request_timeout_ms": 30_000,
    }
    protocol = env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").upper()
    conf["security_protocol"] = protocol
    if protocol.startswith("SASL"):
        conf["sasl_mechanism"] = env("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512").upper()
        conf["sasl_plain_username"] = env("KAFKA_USERNAME", required=True)
        conf["sasl_plain_password"] = env("KAFKA_PASSWORD", required=True)
    return conf


def encode(event: dict) -> bytes:
    return json.dumps(event, separators=(",", ":"), sort_keys=True).encode()


def decode(raw: bytes | None) -> dict | None:
    if raw is None:
        return None
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return None
    return value if isinstance(value, dict) else None


def make_producer():
    from kafka import KafkaProducer  # imported here so local mode runs without the Kafka client
    return KafkaProducer(
        **base_config(),
        acks="all",
        retries=10,
        linger_ms=5,
        value_serializer=encode,
        key_serializer=lambda k: k.encode() if isinstance(k, str) else k,
    )


def make_consumer(group: str | None, topics: Iterable[str], **extra):
    from kafka import KafkaConsumer
    conf = base_config()
    conf.update(
        {
            "group_id": topic(group) if group else None,
            "enable_auto_commit": False,
            "auto_offset_reset": env("AUTO_OFFSET_RESET", "earliest"),
            "session_timeout_ms": 10_000,
            "heartbeat_interval_ms": 3_000,
            "max_poll_records": 500,
        }
    )
    conf.update(extra)
    c = KafkaConsumer(**conf)
    if topics:
        c.subscribe([topic(t) for t in topics])
    return c


def read_log(topic_name: str, timeout_s: float = 8.0) -> list[dict]:
    """Read a whole topic from the beginning (no group). Used to rebuild state at start-up."""
    from kafka import TopicPartition
    consumer = make_consumer(None, [], consumer_timeout_ms=1500)
    name = topic(topic_name)
    deadline = time.time() + timeout_s
    parts = None
    while parts is None and time.time() < deadline:
        parts = consumer.partitions_for_topic(name)
        if parts is None:
            time.sleep(0.3)
    if not parts:
        consumer.close()
        return []
    tps = [TopicPartition(name, p) for p in parts]
    consumer.assign(tps)
    consumer.seek_to_beginning(*tps)
    end = consumer.end_offsets(tps)
    events: list[dict] = []
    while time.time() < deadline:
        if all(consumer.position(tp) >= end[tp] for tp in tps):
            break
        for records in consumer.poll(timeout_ms=500).values():
            for r in records:
                ev = decode(r.value)
                if ev is not None:
                    events.append(ev)
    consumer.close()
    return events


Output = tuple[str, str | None, dict]  # (topic, key, event)


def run_stage(
    name: str,
    input_topics: list[str],
    handle: Callable[[str, dict], Iterable[Output]],
    tick: Callable[[float], Iterable[Output]] | None = None,
    tick_every_s: float = 0.5,
) -> None:
    """Consume -> handle -> produce -> flush -> commit, plus a timer tick.

    handle(topic, event) returns the events to emit. tick(now) lets a stage emit on time
    alone, e.g. "the rider's device went silent 20 s after an impact".
    """
    group = env("CONSUMER_GROUP", f"goldenhour_{name}")
    consumer = make_consumer(group, input_topics)
    producer = make_producer()
    stop = {"now": False}

    def _stop(*_):
        stop["now"] = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    def emit(outputs: Iterable[Output]) -> int:
        n = 0
        for out_topic, key, event in outputs:
            producer.send(topic(out_topic), key=key, value=event)
            n += 1
        return n

    stats = {"in": 0, "out": 0, "bad": 0}
    last_tick = 0.0
    last_log = time.time()
    log.info("%s started; group=%s inputs=%s", name, topic(group), [topic(t) for t in input_topics])
    while not stop["now"]:
        batch = consumer.poll(timeout_ms=200)
        produced = 0
        got = 0
        for tp, records in batch.items():
            bare = unprefix(tp.topic)
            for r in records:
                got += 1
                stats["in"] += 1
                event = decode(r.value)
                if event is None:
                    stats["bad"] += 1
                    continue
                try:
                    produced += emit(handle(bare, event))
                except Exception:  # one bad event must never stop the stream
                    stats["bad"] += 1
                    log.exception("handler failed on %s", event.get("event_id"))
        now = time.time()
        if tick and now - last_tick >= tick_every_s:
            produced += emit(tick(now))
            last_tick = now
        if got or produced:
            producer.flush(timeout=15)  # outputs are durable before the input offset moves
            if got:
                try:
                    consumer.commit()
                except Exception as exc:  # rebalance or broker blip: the batch is replayed
                    log.warning("commit failed, batch will be replayed: %s", exc)
        stats["out"] += produced
        if now - last_log > 10:
            log.info("%s in=%d out=%d bad=%d", name, stats["in"], stats["out"], stats["bad"])
            last_log = now
    producer.flush(timeout=10)
    consumer.close()
    log.info("%s stopped cleanly", name)
