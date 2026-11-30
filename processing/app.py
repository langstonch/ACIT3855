import asyncio
import json
import logging
import logging.config
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import connexion
import httpx
import yaml

STORAGE_SERVICE_URL = os.getenv("STORAGE_SERVICE_URL", "http://storage:8090")
STATS_FILE_PATH = Path(os.getenv("STATS_FILE_PATH", "data/stats.json"))
POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "5"))
DEFAULT_TIMESTAMP = "1970-01-01T00:00:00"

with Path(__file__).with_name("log_conf.yml").open(encoding="utf-8") as log_file:
    logging.config.dictConfig(yaml.safe_load(log_file))

logger = logging.getLogger("processing")


def default_stats():
    return {
        "total_cpu_reports": 0,
        "max_cpu_utilization": 0.0,
        "last_cpu_timestamp": DEFAULT_TIMESTAMP,
        "total_disk_reports": 0,
        "max_read_latency_ms": 0.0,
        "last_disk_timestamp": DEFAULT_TIMESTAMP,
        "last_updated": DEFAULT_TIMESTAMP,
    }


def load_stats():
    if not STATS_FILE_PATH.exists():
        return default_stats()
    with STATS_FILE_PATH.open(encoding="utf-8") as stats_file:
        return json.load(stats_file)


def save_stats(stats):
    STATS_FILE_PATH.parent.mkdir(parents=True, exist_ok=True)
    temp_path = STATS_FILE_PATH.with_name(STATS_FILE_PATH.name + ".tmp")
    with temp_path.open("w", encoding="utf-8") as temp_file:
        json.dump(stats, temp_file, indent=2)
    temp_path.replace(STATS_FILE_PATH)


def utc_now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def update_cpu_stats(stats, events):
    if not events:
        return stats

    stats["total_cpu_reports"] += len(events)
    for event in events:
        utilization = float(event.get("cpu_utilization_pct", 0.0))
        if utilization > stats["max_cpu_utilization"]:
            stats["max_cpu_utilization"] = utilization
        date_created = event.get("date_created")
        if date_created and date_created > stats["last_cpu_timestamp"]:
            stats["last_cpu_timestamp"] = date_created

    logger.info(
        "Updated CPU stats | total=%s max_utilization=%s last_timestamp=%s",
        stats["total_cpu_reports"],
        stats["max_cpu_utilization"],
        stats["last_cpu_timestamp"],
    )
    return stats


def update_disk_stats(stats, events):
    if not events:
        return stats

    stats["total_disk_reports"] += len(events)
    for event in events:
        latency = float(event.get("read_latency_ms", 0.0))
        if latency > stats["max_read_latency_ms"]:
            stats["max_read_latency_ms"] = latency
        date_created = event.get("date_created")
        if date_created and date_created > stats["last_disk_timestamp"]:
            stats["last_disk_timestamp"] = date_created

    logger.info(
        "Updated disk stats | total=%s max_read_latency_ms=%s last_timestamp=%s",
        stats["total_disk_reports"],
        stats["max_read_latency_ms"],
        stats["last_disk_timestamp"],
    )
    return stats


async def fetch_reports(client, path, after):
    url = f"{STORAGE_SERVICE_URL}{path}"
    response = await client.get(url, params={"after": after})
    response.raise_for_status()
    return response.json()


async def stats_loop():
    logger.info(
        "Starting stats loop | storage=%s interval=%ss file=%s",
        STORAGE_SERVICE_URL,
        POLL_INTERVAL_SECONDS,
        STATS_FILE_PATH,
    )

    try:
        stats = load_stats()
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Could not load stats file at startup (%s); using defaults", exc)
        stats = default_stats()

    async with httpx.AsyncClient(timeout=5.0) as client:
        while True:
            logger.info("Polling storage for new telemetry events")
            try:
                cpu_events = await fetch_reports(
                    client, "/reports/cpu", stats["last_cpu_timestamp"]
                )
                disk_events = await fetch_reports(
                    client, "/reports/disk-latency", stats["last_disk_timestamp"]
                )
                logger.info(
                    "Fetched %s CPU event(s) and %s disk latency event(s)",
                    len(cpu_events),
                    len(disk_events),
                )

                if cpu_events or disk_events:
                    stats = update_cpu_stats(stats, cpu_events)
                    stats = update_disk_stats(stats, disk_events)
                    stats["last_updated"] = utc_now_iso()
                    try:
                        save_stats(stats)
                    except OSError as exc:
                        logger.warning(
                            "Could not persist stats to disk (%s); keeping in-memory state",
                            exc,
                        )
                elif not STATS_FILE_PATH.exists():
                    try:
                        save_stats(stats)
                    except OSError as exc:
                        logger.warning(
                            "Could not initialize stats file (%s); keeping in-memory state",
                            exc,
                        )
            except (httpx.RequestError, httpx.HTTPStatusError) as exc:
                logger.warning(
                    "Storage unavailable; skipping poll cycle and preserving stats: %s",
                    exc,
                )
            except Exception as exc:
                logger.warning(
                    "Unexpected stats loop error; skipping poll cycle and preserving stats: %s",
                    exc,
                )

            await asyncio.sleep(POLL_INTERVAL_SECONDS)


@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(stats_loop())
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            logger.info("Stats loop stopped")


def get_stats():
    try:
        return load_stats(), 200
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Statistics temporarily unavailable: %s", exc)
        return {"error": "Statistics temporarily unavailable"}, 503


def get_status():
    return {"status": "OK"}, 200


app = connexion.AsyncApp(__name__, specification_dir="", lifespan=lifespan)
app.add_api("openapi.yaml", strict_validation=True, validate_responses=True)

if __name__ == "__main__":
    app.run(port=8100)
