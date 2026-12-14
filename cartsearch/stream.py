"""Kafka ingress, transactional outbox relay, and reproducible local traffic."""
import json
import sys
import time
from uuid import uuid4

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaError, KafkaException
import psycopg

from .domain import normalize
from .generate import product, traffic
from .index import upsert_live
from .lake import append, envelope
from .settings import DSN, KAFKA, PRODUCTS, TOPICS


def topics():
    admin = AdminClient(KAFKA)
    for task in admin.create_topics([NewTopic(t, 1, 1) for t in TOPICS.values()]).values():
        try:
            task.result(timeout=30)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def send(producer, stream, events):
    errors = []

    def delivered(err, _msg):
        if err:
            errors.append(err)

    for e in events:
        key = str(e["product_id"] if stream == "catalog" else e["request_id"])
        producer.produce(TOPICS[stream], key=key, value=json.dumps(e), on_delivery=delivered)
        producer.poll(0)
    if producer.flush(30) or errors:
        raise RuntimeError(f"Unconfirmed Kafka writes: {errors[:1]}")


def producer():
    return Producer({**KAFKA, "enable.idempotence": True, "acks": "all"})


def simulate():
    p = producer()
    now = int(time.time())
    rows = [product(i, time.time_ns()) for i in range(1, 11)]
    rows[0]["inventory"] = 73
    send(p, "catalog", rows)
    send(p, "events", traffic(PRODUCTS, 100, now, now, uuid4().hex))
    print(json.dumps({"product_id": 1, "version": rows[0]["version"], "inventory": 73}))


def relay():
    p = producer()
    with psycopg.connect(DSN) as conn:
        while True:
            with conn.transaction():
                batch = conn.execute("""SELECT seq,payload FROM outbox
                    ORDER BY seq LIMIT 500 FOR UPDATE SKIP LOCKED""").fetchall()
                if batch:
                    send(p, "events", [r[1] for r in batch])
                    conn.execute("DELETE FROM outbox WHERE seq = ANY(%s)", ([r[0] for r in batch],))
            if not batch:
                time.sleep(.5)


def drain(conn, messages):
    for stream, topic in TOPICS.items():
        group = [m for m in messages if m.topic() == topic]
        if not group:
            continue
        append(stream, (envelope(m.value() or b"", topic, m.partition(), m.offset()) for m in group))
        if stream == "catalog":
            valid = []
            for m in group:
                try:
                    row = json.loads(m.value())
                    normalize(row)
                    valid.append(row)
                except (KeyError, TypeError, ValueError, ArithmeticError, AttributeError) as exc:
                    conn.execute("INSERT INTO rejected VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                                 (topic, m.partition(), m.offset(), type(exc).__name__))
            upsert_live(conn, valid)


def consume():
    consumer = Consumer({**KAFKA, "group.id": "lake-v1", "auto.offset.reset": "earliest",
                         "enable.auto.commit": False, "max.poll.interval.ms": 600000})
    consumer.subscribe(list(TOPICS.values()))
    try:
        with psycopg.connect(DSN) as conn:
            while True:
                messages = consumer.consume(500, timeout=1.)
                if not messages:
                    continue
                for msg in messages:
                    if msg.error():
                        raise KafkaException(msg.error())
                with conn.transaction():
                    drain(conn, messages)
                offsets = consumer.commit(asynchronous=False)
                if any(o.error for o in offsets):
                    raise RuntimeError("Kafka offset commit failed")
    finally:
        consumer.close()


if __name__ == "__main__":
    {"topics": topics, "simulate": simulate, "consume": consume, "relay": relay}[sys.argv[1]]()
