import functools
import logging
import logging.config
from datetime import datetime, timezone
from pathlib import Path

import connexion
import yaml
from sqlalchemy.exc import DBAPIError, OperationalError
from starlette.responses import RedirectResponse

from database import SessionLocal, wait_for_database
from models import CpuReport, DiskLatencyReport

with Path(__file__).with_name("log_conf.yml").open(encoding="utf-8") as log_file:
    logging.config.dictConfig(yaml.safe_load(log_file))

logger = logging.getLogger("storage")

try:
    wait_for_database()
except Exception as exc:
    logger.warning(
        "MySQL unavailable at startup; running in degraded mode: %s",
        exc,
    )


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
def get_cpu_reports(session, after=None):
    try:
        query = session.query(CpuReport).order_by(CpuReport.date_created.asc())
        parsed_after = parse_after(after)
        if parsed_after is not None:
            query = query.filter(CpuReport.date_created > parsed_after)
        results = query.all()
        logger.info(f"Found {len(results)} cpu report(s) after={after}")
        return [r.to_dict() for r in results], 200
    except (OperationalError, DBAPIError) as exc:
        session.rollback()
        logger.warning(
            "Database temporarily unavailable while fetching CPU reports: %s",
            exc.orig if hasattr(exc, "orig") else exc,
        )
        return {"error": "Database temporarily unavailable"}, 503


@use_db_session
def get_disk_latency_reports(session, after=None):
    try:
        query = session.query(DiskLatencyReport).order_by(
            DiskLatencyReport.date_created.asc()
        )
        parsed_after = parse_after(after)
        if parsed_after is not None:
            query = query.filter(DiskLatencyReport.date_created > parsed_after)
        results = query.all()
        logger.info(f"Found {len(results)} disk latency report(s) after={after}")
        return [r.to_dict() for r in results], 200
    except (OperationalError, DBAPIError) as exc:
        session.rollback()
        logger.warning(
            "Database temporarily unavailable while fetching disk latency reports: %s",
            exc.orig if hasattr(exc, "orig") else exc,
        )
        return {"error": "Database temporarily unavailable"}, 503


async def redirect_to_ui(request):
    return RedirectResponse(url="/ui")


app = connexion.AsyncApp(__name__, specification_dir="")
app.add_api("openapi.yaml", strict_validation=True, validate_responses=True)
app.add_url_rule("/", view_func=redirect_to_ui, methods=["GET"])

if __name__ == "__main__":
    app.run(port=8090)
