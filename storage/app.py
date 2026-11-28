import functools
import logging
import logging.config
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import connexion
import yaml
from connexion import NoContent
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker
from starlette.responses import RedirectResponse

from models import Base, CpuReport, DiskLatencyReport

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "mysql+pymysql://telemetry_user:telemetry_password@localhost:3307/telemetry_db",
)
DB_CONNECT_RETRIES = int(os.getenv("DB_CONNECT_RETRIES", "30"))
DB_CONNECT_DELAY_SECONDS = float(os.getenv("DB_CONNECT_DELAY_SECONDS", "2"))

with Path(__file__).with_name("log_conf.yml").open(encoding="utf-8") as log_file:
    logging.config.dictConfig(yaml.safe_load(log_file))

logger = logging.getLogger("storage")

ENGINE = create_engine(DATABASE_URL)


def wait_for_database(engine):
    last_error = None
    for attempt in range(1, DB_CONNECT_RETRIES + 1):
        try:
            with engine.connect() as connection:
                connection.execute(text("SELECT 1"))
            Base.metadata.create_all(engine)
            logger.info("Connected to MySQL and ensured tables exist")
            return
        except OperationalError as exc:
            last_error = exc
            logger.warning(
                "Waiting for MySQL (attempt %s/%s): %s",
                attempt,
                DB_CONNECT_RETRIES,
                exc.orig if hasattr(exc, "orig") else exc,
            )
            time.sleep(DB_CONNECT_DELAY_SECONDS)
    raise RuntimeError(f"Could not connect to MySQL after {DB_CONNECT_RETRIES} attempts") from last_error


wait_for_database(ENGINE)
SessionLocal = sessionmaker(bind=ENGINE)

def use_db_session(func):
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        session = SessionLocal()
        try:
            return func(session, *args, **kwargs)
        finally:
            session.close()
    return wrapper

def parse_after(after):
    if after is None:
        return None
    if after.endswith("Z"):
        after = after[:-1] + "+00:00"
    parsed = datetime.fromisoformat(after)
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed

def get_status():
    return {"status": "OK"}, 200

@use_db_session
def report_cpu_usage(session, body):
    event = CpuReport(
        server_id=body["server_id"],
        cpu_utilization_pct=body["cpu_utilization_pct"],
        core_count=body["core_count"],
        timestamp=body["timestamp"],
        trace_id=body["trace_id"]
    )
    session.add(event)
    session.commit()
    logger.debug(f"Stored event 'cpu_usage' with a trace id of {body['trace_id']}")
    return NoContent, 201

@use_db_session
def report_disk_latency(session, body):
    event = DiskLatencyReport(
        server_id=body["server_id"],
        read_latency_ms=body["read_latency_ms"],
        timestamp=body["timestamp"],
        mount_point=body["mount_point"],
        trace_id=body["trace_id"]
    )
    session.add(event)
    session.commit()
    logger.debug(f"Stored event 'disk_latency' with a trace id of {body['trace_id']}")
    return NoContent, 201

@use_db_session
def get_cpu_reports(session, after=None):
    query = session.query(CpuReport).order_by(CpuReport.date_created.asc())
    parsed_after = parse_after(after)
    if parsed_after is not None:
        query = query.filter(CpuReport.date_created > parsed_after)
    results = query.all()
    logger.info(f"Found {len(results)} cpu report(s) after={after}")
    return [r.to_dict() for r in results], 200

@use_db_session
def get_disk_latency_reports(session, after=None):
    query = session.query(DiskLatencyReport).order_by(DiskLatencyReport.date_created.asc())
    parsed_after = parse_after(after)
    if parsed_after is not None:
        query = query.filter(DiskLatencyReport.date_created > parsed_after)
    results = query.all()
    logger.info(f"Found {len(results)} disk latency report(s) after={after}")
    return [r.to_dict() for r in results], 200

async def redirect_to_ui(request):
    return RedirectResponse(url="/ui")

app = connexion.AsyncApp(__name__, specification_dir="")
app.add_api("openapi.yaml", strict_validation=True, validate_responses=True)
app.add_url_rule("/", view_func=redirect_to_ui, methods=["GET"])

if __name__ == "__main__":
    app.run(port=8090)
