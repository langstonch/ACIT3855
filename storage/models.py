from datetime import datetime, UTC
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import BigInteger, Integer, String, Float, DateTime

class Base(DeclarativeBase):
    pass

def _isoformat(value):
    if isinstance(value, str):
        return value
    if value.tzinfo is None:
        return value.isoformat(timespec="microseconds") + "Z"
    return value.isoformat(timespec="microseconds")

class CpuReport(Base):
    __tablename__ = "cpu_reports"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    server_id: Mapped[str] = mapped_column(String(50))
    cpu_utilization_pct: Mapped[float] = mapped_column(Float)
    core_count: Mapped[int] = mapped_column(Integer)
    timestamp: Mapped[str] = mapped_column(String(50))
    trace_id: Mapped[int] = mapped_column(BigInteger, unique=True, nullable=False)
    date_created: Mapped[datetime] = mapped_column(
        DateTime(6), default=lambda: datetime.now(UTC).replace(tzinfo=None)
    )

    def to_dict(self):
        return {
            "id": self.id,
            "server_id": self.server_id,
            "cpu_utilization_pct": self.cpu_utilization_pct,
            "core_count": self.core_count,
            "timestamp": _isoformat(self.timestamp),
            "trace_id": self.trace_id,
            "date_created": _isoformat(self.date_created),
        }

class DiskLatencyReport(Base):
    __tablename__ = "disk_latency_reports"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    server_id: Mapped[str] = mapped_column(String(50))
    read_latency_ms: Mapped[float] = mapped_column(Float)
    timestamp: Mapped[str] = mapped_column(String(50))
    mount_point: Mapped[str] = mapped_column(String(50))
    trace_id: Mapped[int] = mapped_column(BigInteger, unique=True, nullable=False)
    date_created: Mapped[datetime] = mapped_column(
        DateTime(6), default=lambda: datetime.now(UTC).replace(tzinfo=None)
    )

    def to_dict(self):
        return {
            "id": self.id,
            "server_id": self.server_id,
            "read_latency_ms": self.read_latency_ms,
            "timestamp": _isoformat(self.timestamp),
            "mount_point": self.mount_point,
            "trace_id": self.trace_id,
            "date_created": _isoformat(self.date_created),
        }
