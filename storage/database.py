import logging
import os
import time

from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from models import Base

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "mysql+pymysql://telemetry_user:telemetry_password@localhost:3307/telemetry_db",
)
DB_CONNECT_RETRIES = int(os.getenv("DB_CONNECT_RETRIES", "30"))
DB_CONNECT_DELAY_SECONDS = float(os.getenv("DB_CONNECT_DELAY_SECONDS", "2"))

logger = logging.getLogger("storage")

ENGINE = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=ENGINE)


def wait_for_database(engine=ENGINE):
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
    raise RuntimeError(
        f"Could not connect to MySQL after {DB_CONNECT_RETRIES} attempts"
    ) from last_error
