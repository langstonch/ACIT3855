import json
import logging
import logging.config
import os
import signal
import time
from pathlib import Path

import yaml
from confluent_kafka import Consumer, KafkaException
from sqlalchemy.exc import IntegrityError, OperationalError

from database import SessionLocal, wait_for_database
from models import CpuReport, DiskLatencyReport

with Path(__file__).with_name("log_conf.yml").open(encoding="utf-8") as log_file:
    logging.config.dictConfig(yaml.safe_load(log_file))

logger = logging.getLogger("storage_worker")

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "redpanda:9092")
KAFKA_TOPIC_CPU = os.getenv("KAFKA_TOPIC_CPU", "cpu_reports")
KAFKA_TOPIC_DISK = os.getenv("KAFKA_TOPIC_DISK", "disk_latency_reports")


def handle_sigterm(signum, frame):
    raise KeyboardInterrupt


signal.signal(signal.SIGTERM, handle_sigterm)


def build_event(msg_topic, payload):
    if msg_topic == KAFKA_TOPIC_CPU:
        return CpuReport(
            server_id=payload["server_id"],
            cpu_utilization_pct=payload["cpu_utilization_pct"],
            core_count=payload["core_count"],
            timestamp=payload["timestamp"],
            trace_id=payload["trace_id"],
        )
    if msg_topic == KAFKA_TOPIC_DISK:
        return DiskLatencyReport(
            server_id=payload["server_id"],
            read_latency_ms=payload["read_latency_ms"],
            timestamp=payload["timestamp"],
            mount_point=payload["mount_point"],
            trace_id=payload["trace_id"],
        )
    return None


def save_to_db_with_retry(session, msg_topic, payload):
    delay = 1.0
    while True:
        try:
            event = build_event(msg_topic, payload)
            if event is None:
                logger.warning("Ignoring message from unknown topic: %s", msg_topic)
                return True

            session.add(event)
            session.commit()
            logger.debug(
                "Stored event from topic %s with a trace id of %s",
                msg_topic,
                payload.get("trace_id"),
            )
            return True
        except IntegrityError:
            session.rollback()
            logger.info(
                "Duplicate trace_id skipped: %s",
                payload.get("trace_id"),
            )
            return True
        except OperationalError as exc:
            session.rollback()
            logger.warning(
                "MySQL unavailable (%s). Retrying in %.0fs...",
                exc.orig if hasattr(exc, "orig") else exc,
                delay,
            )
            time.sleep(delay)
            delay = min(delay * 2, 30)


def main():
    wait_for_database()

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BROKER,
            "group.id": "storage_worker_group",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([KAFKA_TOPIC_CPU, KAFKA_TOPIC_DISK])
    logger.info(
        "Storage worker started | broker=%s topics=%s,%s",
        KAFKA_BROKER,
        KAFKA_TOPIC_CPU,
        KAFKA_TOPIC_DISK,
    )

    session = None
    try:
        session = SessionLocal()
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().fatal():
                    raise KafkaException(msg.error())
                logger.warning("Kafka non-fatal error: %s", msg.error())
                continue

            try:
                payload = json.loads(msg.value().decode("utf-8"))
            except (ValueError, UnicodeDecodeError) as exc:
                logger.error("Malformed Kafka message skipped: %s", exc)
                consumer.commit(msg, asynchronous=False)
                continue

            if save_to_db_with_retry(session, msg.topic(), payload):
                consumer.commit(msg, asynchronous=False)
    except KeyboardInterrupt:
        logger.info("Received shutdown signal, stopping storage worker")
    finally:
        if session is not None:
            session.close()
        consumer.close()
        logger.info("Storage worker stopped")


if __name__ == "__main__":
    main()
