import asyncio
import json
import logging
import logging.config
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path

import connexion
import yaml
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError, KafkaError
from connexion import NoContent, request
from starlette.responses import RedirectResponse

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "redpanda:9092")
KAFKA_TOPIC_CPU = os.getenv("KAFKA_TOPIC_CPU", "cpu_reports")
KAFKA_TOPIC_DISK = os.getenv("KAFKA_TOPIC_DISK", "disk_latency_reports")

with Path(__file__).with_name("log_conf.yml").open(encoding="utf-8") as log_file:
    logging.config.dictConfig(yaml.safe_load(log_file))

logger = logging.getLogger("receiver")

# Connexion runs lifespan on an isolated router, so yielded state is not
# automatically available on request.state. Keep a handle for middleware injection.
_kafka_producer = None


async def start_producer():
    delay = 1.0
    while True:
        producer = AIOKafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            enable_idempotence=True,
            request_timeout_ms=10000,
            retry_backoff_ms=250,
            linger_ms=5,
        )
        try:
            await producer.start()
            logger.info("Kafka producer started | broker=%s", KAFKA_BROKER)
            return producer
        except (KafkaConnectionError, OSError, asyncio.TimeoutError) as exc:
            logger.warning(
                "Kafka unavailable at startup (%s). Retrying in %.0fs...",
                exc,
                delay,
            )
            try:
                await producer.stop()
            except Exception:
                pass
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)


@asynccontextmanager
async def lifespan(app):
    global _kafka_producer
    producer = await start_producer()
    _kafka_producer = producer
    try:
        yield {"kafka": producer}
    finally:
        await producer.stop()
        _kafka_producer = None
        logger.info("Kafka producer stopped")


class KafkaStateMiddleware:
    """Copy the lifespan Kafka producer onto each HTTP request's state."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and _kafka_producer is not None:
            scope.setdefault("state", {})
            scope["state"]["kafka"] = _kafka_producer
        await self.app(scope, receive, send)


def get_status():
    return {"status": "OK"}, 200


async def report_cpu_usage(body):
    data = dict(body)
    trace_id = time.time_ns()
    data["trace_id"] = trace_id
    logger.info("Received 'cpu_usage' event | trace_id: %s", trace_id)
    payload = json.dumps(data).encode("utf-8")
    try:
        await asyncio.wait_for(
            request.state.kafka.send_and_wait(KAFKA_TOPIC_CPU, payload),
            timeout=5,
        )
    except (KafkaError, asyncio.TimeoutError) as exc:
        logger.error("Failed to publish 'cpu_usage' event | trace_id=%s | %s", trace_id, exc)
        return {"error": "Kafka service temporarily unavailable"}, 503
    logger.debug(
        "Published 'cpu_usage' event to topic %s | trace_id: %s",
        KAFKA_TOPIC_CPU,
        trace_id,
    )
    return NoContent, 201


async def report_disk_latency(body):
    data = dict(body)
    trace_id = time.time_ns()
    data["trace_id"] = trace_id
    logger.info("Received 'disk_latency' event | trace_id: %s", trace_id)
    payload = json.dumps(data).encode("utf-8")
    try:
        await asyncio.wait_for(
            request.state.kafka.send_and_wait(KAFKA_TOPIC_DISK, payload),
            timeout=5,
        )
    except (KafkaError, asyncio.TimeoutError) as exc:
        logger.error(
            "Failed to publish 'disk_latency' event | trace_id=%s | %s",
            trace_id,
            exc,
        )
        return {"error": "Kafka service temporarily unavailable"}, 503
    logger.debug(
        "Published 'disk_latency' event to topic %s | trace_id: %s",
        KAFKA_TOPIC_DISK,
        trace_id,
    )
    return NoContent, 201


async def redirect_to_ui(request):
    return RedirectResponse(url="/ui")


app = connexion.AsyncApp(__name__, specification_dir="", lifespan=lifespan)
app.add_middleware(KafkaStateMiddleware)
app.add_api("openapi.yaml", strict_validation=True, validate_responses=True)
app.add_url_rule("/", view_func=redirect_to_ui, methods=["GET"])

if __name__ == "__main__":
    app.run(port=8080)
