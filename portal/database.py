"""SQLAlchemy 2.0 persistence layer for PostgreSQL 16 (production) & SQLite (test/demo).

Includes:
  - Database-level WORM triggers (BEFORE UPDATE / DELETE / TRUNCATE on audit_logs & telemetry_readings)
  - Concurrency-safe SHA-256 tamper-evident hash chain (pg_advisory_xact_lock on PG, RLock+BEGIN IMMEDIATE on SQLite)
  - Independent commit path for security audit logs (never rolled back on HTTP 403)
  - USP <1079> Mean Kinetic Temperature (MKT) via numerically stable log-sum-exp
  - Safe GDP CSV export (UTF-8 BOM + CSV formula injection defense) & atomic pg_dump / JSON-gzip hot backups
"""

from __future__ import annotations

from contextlib import contextmanager
import csv
from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import threading
import time
from typing import Any, Iterator

from sqlalchemy import (
    BigInteger,
    Boolean,
    Float,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    create_engine,
    desc,
    event,
    func,
    select,
    text,
)
from sqlalchemy.engine import Engine
from sqlalchemy.engine.url import make_url
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker
from sqlalchemy.pool import StaticPool

from portal import (
    ACTIVE_INCIDENT_STATUSES,
    INCIDENT_OPEN,
    ROLE_ADMIN,
    ROLE_OPERATOR,
    ROLE_QA,
    SITE_ALL,
    SITE_HCM,
    SITE_HN,
)

GENESIS_HASH = "0" * 64
AUDIT_ADVISORY_LOCK_KEY = 7042026
BIGINT_PK = BigInteger().with_variant(Integer, "sqlite")
PBKDF2_ITERATIONS = 200_000


def utc_now_ts() -> float:
    return round(time.time(), 6)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def hash_password(password: str, salt_hex: str | None = None) -> str:
    salt = bytes.fromhex(salt_hex) if salt_hex else secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${PBKDF2_ITERATIONS}${salt.hex()}${dk.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    import hmac

    try:
        scheme, iter_s, salt_hex, expected_hex = stored_hash.split("$", 3)
        if scheme != "pbkdf2_sha256":
            return False
        iters = int(iter_s)
        dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt_hex), iters)
        return hmac.compare_digest(dk.hex(), expected_hex)
    except Exception:
        return False


def compute_mkt(temps_c: list[float]) -> float | None:
    """USP <1079> Mean Kinetic Temperature (°C) with log-sum-exp stability.

    delta_H = 83.14472 kJ/mol, R = 8.3144626 J/(mol*K) => A = delta_H / R = 10000.0 K.
    """
    valid = [float(t) for t in temps_c if t is not None and math.isfinite(float(t)) and float(t) > -273.0]
    if not valid:
        return None
    a_const = 10000.0
    exponents = [-a_const / (t + 273.15) for t in valid]
    m_val = max(exponents)
    mean_exp_shifted = sum(math.exp(x - m_val) for x in exponents) / len(exponents)
    log_mean = m_val + math.log(mean_exp_shifted)
    mkt_k = -a_const / log_mean
    return round(mkt_k - 273.15, 3)


def sanitize_csv_cell(value: Any) -> str:
    """Prevent CSV formula injection (=, +, -, @, tab, CR) on text fields while keeping numbers clean."""
    if value is None:
        return ""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    s = str(value)
    if s and s[0] in ("=", "+", "-", "@", "\t", "\r"):
        # Allow negative numeric strings like "-1.5"
        try:
            float(s)
            return s
        except ValueError:
            return "'" + s
    return s


def canonical_json(data: Any) -> str:
    return json.dumps(data if data is not None else {}, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def compute_audit_hash(
    chain_seq: int,
    prev_hash: str,
    created_at_iso: str,
    actor_username: str,
    actor_role: str,
    action: str,
    target_type: str,
    target_id: str,
    ip_address: str,
    details_json: str,
) -> str:
    payload = (
        f"{chain_seq}|{prev_hash}|{created_at_iso}|{actor_username}|{actor_role}|"
        f"{action}|{target_type}|{target_id}|{ip_address or ''}|{details_json}"
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class Base(DeclarativeBase):
    pass


class User(Base):
    __tablename__ = "users"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    username: Mapped[str] = mapped_column(String(64), unique=True, nullable=False, index=True)
    display_name: Mapped[str] = mapped_column(String(128), nullable=False)
    role: Mapped[str] = mapped_column(String(32), nullable=False)
    site_scope: Mapped[str] = mapped_column(String(32), nullable=False, default=SITE_ALL)
    password_hash: Mapped[str] = mapped_column(String(256), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[float] = mapped_column(Float, nullable=False, default=utc_now_ts)

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "username": self.username,
            "display_name": self.display_name,
            "role": self.role,
            "site_scope": self.site_scope,
            "is_active": self.is_active,
            "created_at": self.created_at,
        }


class Device(Base):
    __tablename__ = "devices"

    device_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    site_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    label: Mapped[str] = mapped_column(String(128), nullable=False)
    min_temp: Mapped[float] = mapped_column(Float, nullable=False, default=2.0)
    max_temp: Mapped[float] = mapped_column(Float, nullable=False, default=8.0)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="UNKNOWN")
    maintenance_mode: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    maintenance_reason: Mapped[str | None] = mapped_column(String(256), nullable=True)
    maintenance_until: Mapped[float | None] = mapped_column(Float, nullable=True)
    quarantine_status: Mapped[str] = mapped_column(String(32), nullable=False, default="CLEAR")
    last_temp: Mapped[float | None] = mapped_column(Float, nullable=True)
    last_severity: Mapped[str] = mapped_column(String(32), nullable=False, default="NORMAL")
    last_z_score: Mapped[float | None] = mapped_column(Float, nullable=True)
    last_seen_ts: Mapped[float | None] = mapped_column(Float, nullable=True)

    def is_in_maintenance(self, now_ts: float | None = None) -> bool:
        if not self.maintenance_mode:
            return False
        if self.maintenance_until is not None:
            now_v = now_ts if now_ts is not None else time.time()
            if now_v > self.maintenance_until:
                return False
        return True

    def to_dict(self) -> dict[str, Any]:
        active_maint = self.is_in_maintenance()
        return {
            "device_id": self.device_id,
            "site_id": self.site_id,
            "label": self.label,
            "min_temp": self.min_temp,
            "max_temp": self.max_temp,
            "status": self.status,
            "maintenance_mode": active_maint,
            "maintenance_reason": self.maintenance_reason if active_maint else None,
            "maintenance_until": self.maintenance_until if active_maint else None,
            "quarantine_status": self.quarantine_status,
            "last_temp": self.last_temp,
            "last_severity": self.last_severity,
            "last_z_score": self.last_z_score,
            "last_seen_ts": self.last_seen_ts,
        }


class TelemetryReading(Base):
    __tablename__ = "telemetry_readings"
    __table_args__ = (
        UniqueConstraint("kafka_topic", "kafka_partition", "kafka_offset", name="uq_telemetry_kafka_pos"),
        Index("ix_telemetry_device_ts", "device_id", "recorded_at"),
        Index("ix_telemetry_site_ts", "site_id", "recorded_at"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    device_id: Mapped[str] = mapped_column(String(64), nullable=False)
    site_id: Mapped[str] = mapped_column(String(32), nullable=False)
    seq: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    temp: Mapped[float] = mapped_column(Float, nullable=False)
    severity: Mapped[str] = mapped_column(String(32), nullable=False, default="NORMAL")
    z_score: Mapped[float | None] = mapped_column(Float, nullable=True)
    delta_temp: Mapped[float | None] = mapped_column(Float, nullable=True)
    reasons_json: Mapped[str] = mapped_column(Text, nullable=False, default="[]")
    in_maintenance: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    kafka_topic: Mapped[str] = mapped_column(String(64), nullable=False, default="iot.temperature")
    kafka_partition: Mapped[int] = mapped_column(Integer, nullable=False, default=-1)
    kafka_offset: Mapped[int] = mapped_column(BigInteger, nullable=False, default=-1)
    recorded_at: Mapped[float] = mapped_column(Float, nullable=False)
    ingested_at: Mapped[float] = mapped_column(Float, nullable=False, default=utc_now_ts)

    def to_dict(self) -> dict[str, Any]:
        try:
            reasons = json.loads(self.reasons_json)
        except Exception:
            reasons = []
        return {
            "id": self.id,
            "device_id": self.device_id,
            "site_id": self.site_id,
            "seq": self.seq,
            "temp": self.temp,
            "severity": self.severity,
            "z_score": self.z_score,
            "delta_temp": self.delta_temp,
            "reasons": reasons,
            "in_maintenance": self.in_maintenance,
            "kafka_topic": self.kafka_topic,
            "kafka_partition": self.kafka_partition,
            "kafka_offset": self.kafka_offset,
            "ts": self.recorded_at,
            "ingested_at": self.ingested_at,
        }


class Incident(Base):
    __tablename__ = "incidents"
    __table_args__ = (
        Index("ix_incidents_site_status", "site_id", "status"),
        Index("ix_incidents_device_opened", "device_id", "opened_at"),
    )

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    device_id: Mapped[str] = mapped_column(String(64), nullable=False)
    site_id: Mapped[str] = mapped_column(String(32), nullable=False)
    incident_type: Mapped[str] = mapped_column(String(64), nullable=False)
    severity: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default=INCIDENT_OPEN)
    trigger_temp: Mapped[float | None] = mapped_column(Float, nullable=True)
    peak_temp: Mapped[float | None] = mapped_column(Float, nullable=True)
    min_temp_observed: Mapped[float | None] = mapped_column(Float, nullable=True)
    sample_count: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    trigger_reason: Mapped[str] = mapped_column(String(256), nullable=False, default="")
    mkt_celsius: Mapped[float | None] = mapped_column(Float, nullable=True)
    opened_at: Mapped[float] = mapped_column(Float, nullable=False, default=utc_now_ts)
    updated_at: Mapped[float] = mapped_column(Float, nullable=False, default=utc_now_ts)

    ack_by: Mapped[str | None] = mapped_column(String(64), nullable=True)
    ack_at: Mapped[float | None] = mapped_column(Float, nullable=True)
    ack_note: Mapped[str | None] = mapped_column(Text, nullable=True)

    quarantine_lot: Mapped[str | None] = mapped_column(String(128), nullable=True)
    quarantined_by: Mapped[str | None] = mapped_column(String(64), nullable=True)
    quarantined_at: Mapped[float | None] = mapped_column(Float, nullable=True)
    quarantine_note: Mapped[str | None] = mapped_column(Text, nullable=True)

    qa_decision: Mapped[str | None] = mapped_column(String(32), nullable=True)
    qa_by: Mapped[str | None] = mapped_column(String(64), nullable=True)
    qa_at: Mapped[float | None] = mapped_column(Float, nullable=True)
    capa_root_cause: Mapped[str | None] = mapped_column(Text, nullable=True)
    capa_action: Mapped[str | None] = mapped_column(Text, nullable=True)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "device_id": self.device_id,
            "site_id": self.site_id,
            "incident_type": self.incident_type,
            "severity": self.severity,
            "status": self.status,
            "trigger_temp": self.trigger_temp,
            "peak_temp": self.peak_temp,
            "min_temp_observed": self.min_temp_observed,
            "sample_count": self.sample_count,
            "trigger_reason": self.trigger_reason,
            "mkt_celsius": self.mkt_celsius,
            "opened_at": self.opened_at,
            "updated_at": self.updated_at,
            "ack_by": self.ack_by,
            "ack_at": self.ack_at,
            "ack_note": self.ack_note,
            "quarantine_lot": self.quarantine_lot,
            "quarantined_by": self.quarantined_by,
            "quarantined_at": self.quarantined_at,
            "quarantine_note": self.quarantine_note,
            "qa_decision": self.qa_decision,
            "qa_by": self.qa_by,
            "qa_at": self.qa_at,
            "capa_root_cause": self.capa_root_cause,
            "capa_action": self.capa_action,
        }


class DlqEvent(Base):
    __tablename__ = "dlq_events"
    __table_args__ = (UniqueConstraint("kafka_partition", "kafka_offset", name="uq_dlq_kafka_pos"),)

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    site_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    device_id: Mapped[str] = mapped_column(String(64), nullable=False)
    error_reason: Mapped[str] = mapped_column(String(256), nullable=False)
    raw_payload: Mapped[str] = mapped_column(Text, nullable=False)
    kafka_partition: Mapped[int] = mapped_column(Integer, nullable=False, default=-1)
    kafka_offset: Mapped[int] = mapped_column(BigInteger, nullable=False, default=-1)
    dlq_ts: Mapped[float] = mapped_column(Float, nullable=False, default=utc_now_ts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "site_id": self.site_id,
            "device_id": self.device_id,
            "error_reason": self.error_reason,
            "raw_payload": self.raw_payload,
            "kafka_partition": self.kafka_partition,
            "kafka_offset": self.kafka_offset,
            "dlq_ts": self.dlq_ts,
        }


class AuditLog(Base):
    __tablename__ = "audit_logs"
    __table_args__ = (Index("ix_audit_action_site", "action", "site_id"),)

    id: Mapped[int] = mapped_column(BIGINT_PK, primary_key=True, autoincrement=True)
    chain_seq: Mapped[int] = mapped_column(BigInteger, unique=True, nullable=False, index=True)
    prev_hash: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    record_hash: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    created_at_iso: Mapped[str] = mapped_column(String(32), nullable=False)
    actor_username: Mapped[str] = mapped_column(String(64), nullable=False)
    actor_role: Mapped[str] = mapped_column(String(32), nullable=False)
    action: Mapped[str] = mapped_column(String(64), nullable=False)
    target_type: Mapped[str] = mapped_column(String(32), nullable=False, default="system")
    target_id: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    site_id: Mapped[str] = mapped_column(String(32), nullable=False, default=SITE_ALL)
    ip_address: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    details_json: Mapped[str] = mapped_column(Text, nullable=False, default="{}")

    def to_dict(self) -> dict[str, Any]:
        try:
            details = json.loads(self.details_json)
        except Exception:
            details = {}
        return {
            "id": self.id,
            "chain_seq": self.chain_seq,
            "prev_hash": self.prev_hash,
            "record_hash": self.record_hash,
            "created_at_iso": self.created_at_iso,
            "actor_username": self.actor_username,
            "actor_role": self.actor_role,
            "action": self.action,
            "target_type": self.target_type,
            "target_id": self.target_id,
            "site_id": self.site_id,
            "ip_address": self.ip_address,
            "details": details,
        }


DEFAULT_DEMO_USERS = [
    ("operator_hcm", "Nguyễn Minh Khoa (Thủ kho TP.HCM)", ROLE_OPERATOR, SITE_HCM, "HcmOps@2026!"),
    ("operator_hn", "Trần Thu Hà (Thủ kho Hà Nội)", ROLE_OPERATOR, SITE_HN, "HnOps@2026!"),
    ("qa_officer", "Lê Hoàng Anh (QA / GDP Compliance)", ROLE_QA, SITE_ALL, "QaGdp@2026!"),
    ("admin_ops", "Phang Anh Kỳ (Cloud & Security Admin)", ROLE_ADMIN, SITE_ALL, "AdminCloud@2026!"),
]

DEFAULT_DEVICES = [
    ("hcm-fridge-01", SITE_HCM, "Tủ Vaccine HCM #01 (Kho Lạnh Quận 7)"),
    ("hcm-fridge-02", SITE_HCM, "Tủ Vaccine HCM #02 (Kho Lạnh Quận 7)"),
    ("hn-fridge-01", SITE_HN, "Tủ Vaccine HN #01 (Kho Lạnh Cầu Giấy)"),
]


class PortalDatabase:
    """Encapsulates SQLAlchemy Engine, WORM triggers, Audit Hash Chain, Export & Backup."""

    def __init__(self, database_url: str, backup_dir: str | Path = "data/backups"):
        self.database_url = database_url
        self.backup_dir = Path(backup_dir)
        self.backup_dir.mkdir(parents=True, exist_ok=True)
        self.is_sqlite = database_url.startswith("sqlite")
        self.is_postgres = database_url.startswith("postgresql")
        self._sqlite_write_lock = threading.RLock()

        engine_kwargs: dict[str, Any] = {"future": True}
        if self.is_sqlite:
            engine_kwargs["connect_args"] = {"check_same_thread": False}
            if ":memory:" in database_url:
                engine_kwargs["poolclass"] = StaticPool
            else:
                db_path = make_url(database_url).database
                if db_path and db_path != ":memory:":
                    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        else:
            engine_kwargs.update({
                "pool_size": 5,
                "max_overflow": 10,
                "pool_pre_ping": True,
                "pool_recycle": 1800,
            })

        self.engine: Engine = create_engine(database_url, **engine_kwargs)

        if self.is_sqlite:
            is_mem = ":memory:" in database_url

            @event.listens_for(self.engine, "connect")
            def _sqlite_pragma(dbapi_conn, _record):
                cur = dbapi_conn.cursor()
                cur.execute("PRAGMA foreign_keys=ON;")
                cur.execute("PRAGMA busy_timeout=5000;")
                if not is_mem:
                    cur.execute("PRAGMA journal_mode=WAL;")
                cur.close()

        self.SessionLocal = sessionmaker(bind=self.engine, autoflush=False, expire_on_commit=False)

    def init_schema_and_seed(self) -> None:
        Base.metadata.create_all(self.engine)
        self._install_indexes_and_worm_triggers()
        self._seed_defaults()

    def _install_indexes_and_worm_triggers(self) -> None:
        with self.engine.begin() as conn:
            # Partial unique index enforcing <= 1 active incident per device at DB level
            conn.execute(
                text(
                    "CREATE UNIQUE INDEX IF NOT EXISTS uq_active_incident_per_device "
                    "ON incidents (device_id) "
                    "WHERE status IN ('OPEN', 'ACKNOWLEDGED', 'QUARANTINED')"
                )
            )

            if self.is_postgres:
                conn.execute(
                    text(
                        """
                        CREATE OR REPLACE FUNCTION enforce_worm_immutability()
                        RETURNS trigger AS $$
                        BEGIN
                            RAISE EXCEPTION 'IMMUTABLE_RECORD: % operation blocked on WORM table %', TG_OP, TG_TABLE_NAME;
                        END;
                        $$ LANGUAGE plpgsql;
                        """
                    )
                )
                for tbl in ("audit_logs", "telemetry_readings"):
                    conn.execute(text(f"DROP TRIGGER IF EXISTS trg_{tbl}_worm_row ON {tbl};"))
                    conn.execute(
                        text(
                            f"CREATE TRIGGER trg_{tbl}_worm_row "
                            f"BEFORE UPDATE OR DELETE ON {tbl} "
                            f"FOR EACH ROW EXECUTE FUNCTION enforce_worm_immutability();"
                        )
                    )
                    conn.execute(text(f"DROP TRIGGER IF EXISTS trg_{tbl}_worm_trunc ON {tbl};"))
                    conn.execute(
                        text(
                            f"CREATE TRIGGER trg_{tbl}_worm_trunc "
                            f"BEFORE TRUNCATE ON {tbl} "
                            f"FOR EACH STATEMENT EXECUTE FUNCTION enforce_worm_immutability();"
                        )
                    )
            elif self.is_sqlite:
                for tbl in ("audit_logs", "telemetry_readings"):
                    conn.execute(
                        text(
                            f"CREATE TRIGGER IF NOT EXISTS trg_{tbl}_no_update "
                            f"BEFORE UPDATE ON {tbl} "
                            f"BEGIN SELECT RAISE(ABORT, 'IMMUTABLE_RECORD'); END;"
                        )
                    )
                    conn.execute(
                        text(
                            f"CREATE TRIGGER IF NOT EXISTS trg_{tbl}_no_delete "
                            f"BEFORE DELETE ON {tbl} "
                            f"BEGIN SELECT RAISE(ABORT, 'IMMUTABLE_RECORD'); END;"
                        )
                    )

    def _seed_defaults(self) -> None:
        with self.write_session() as db:
            seeded_any_user = False
            for username, display_name, role, scope, raw_pw in DEFAULT_DEMO_USERS:
                existing = db.scalar(select(User).where(User.username == username))
                if not existing:
                    db.add(
                        User(
                            username=username,
                            display_name=display_name,
                            role=role,
                            site_scope=scope,
                            password_hash=hash_password(raw_pw),
                            is_active=True,
                        )
                    )
                    seeded_any_user = True

            for dev_id, site_id, label in DEFAULT_DEVICES:
                existing_dev = db.get(Device, dev_id)
                if not existing_dev:
                    db.add(Device(device_id=dev_id, site_id=site_id, label=label))

            db.flush()
            has_audit = db.scalar(select(func.count(AuditLog.id)))
            if has_audit == 0:
                self.append_audit_log(
                    db,
                    actor_username="system",
                    actor_role="system",
                    action="SYSTEM_BOOT_GENESIS",
                    target_type="database",
                    target_id="postgresql" if self.is_postgres else "sqlite",
                    site_id=SITE_ALL,
                    ip_address="127.0.0.1",
                    details={
                        "worm_triggers": True,
                        "seeded_users": seeded_any_user,
                        "monitored_devices": [d[0] for d in DEFAULT_DEVICES],
                    },
                )

    @contextmanager
    def read_session(self) -> Iterator[Session]:
        db = self.SessionLocal()
        try:
            yield db
        finally:
            db.close()

    @contextmanager
    def write_session(self) -> Iterator[Session]:
        """Serialized write session (RLock + BEGIN IMMEDIATE on SQLite; READ COMMITTED on PostgreSQL)."""
        if self.is_sqlite:
            with self._sqlite_write_lock:
                db = self.SessionLocal()
                try:
                    db.execute(text("BEGIN IMMEDIATE"))
                    yield db
                    db.commit()
                except Exception:
                    db.rollback()
                    raise
                finally:
                    db.close()
        else:
            db = self.SessionLocal()
            try:
                yield db
                db.commit()
            except Exception:
                db.rollback()
                raise
            finally:
                db.close()

    def append_audit_log(
        self,
        db: Session,
        *,
        actor_username: str,
        actor_role: str,
        action: str,
        target_type: str = "system",
        target_id: str = "",
        site_id: str = SITE_ALL,
        ip_address: str = "",
        details: dict[str, Any] | None = None,
    ) -> AuditLog:
        """Append a SHA-256 hash-chained audit record inside the caller's write transaction.

        Should be called at the end of the write transaction right before commit so advisory lock
        hold time on PostgreSQL is sub-millisecond.
        """
        if self.is_postgres:
            db.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": AUDIT_ADVISORY_LOCK_KEY})

        tip = db.execute(
            select(AuditLog.chain_seq, AuditLog.record_hash).order_by(desc(AuditLog.chain_seq)).limit(1)
        ).first()
        if tip is None:
            next_seq = 1
            prev_hash = GENESIS_HASH
        else:
            next_seq = int(tip[0]) + 1
            prev_hash = str(tip[1])

        created_iso = utc_now_iso()
        det_json = canonical_json(details)
        rec_hash = compute_audit_hash(
            next_seq,
            prev_hash,
            created_iso,
            actor_username,
            actor_role,
            action,
            target_type,
            target_id,
            ip_address or "",
            det_json,
        )
        entry = AuditLog(
            chain_seq=next_seq,
            prev_hash=prev_hash,
            record_hash=rec_hash,
            created_at_iso=created_iso,
            actor_username=actor_username,
            actor_role=actor_role,
            action=action,
            target_type=target_type,
            target_id=str(target_id),
            site_id=site_id or SITE_ALL,
            ip_address=ip_address or "",
            details_json=det_json,
        )
        db.add(entry)
        db.flush()
        return entry

    def record_security_audit(
        self,
        *,
        actor_username: str,
        actor_role: str,
        action: str,
        target_type: str = "endpoint",
        target_id: str = "",
        site_id: str = SITE_ALL,
        ip_address: str = "",
        details: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Independent commit path for ACCESS_DENIED / TAMPER_ATTEMPT / LOGIN_FAILED.

        Commits immediately on a dedicated short-lived session so subsequent HTTPException(403/401)
        can NEVER roll back security audit logs.
        """
        with self.write_session() as db:
            entry = self.append_audit_log(
                db,
                actor_username=actor_username,
                actor_role=actor_role,
                action=action,
                target_type=target_type,
                target_id=target_id,
                site_id=site_id,
                ip_address=ip_address,
                details=details,
            )
            return entry.to_dict()

    def verify_audit_chain(self) -> dict[str, Any]:
        """Cryptographically recompute the entire SHA-256 audit chain from Genesis (streaming)."""
        checked = 0
        expected_prev = GENESIS_HASH
        head_hash = GENESIS_HASH
        with self.read_session() as db:
            stmt = select(AuditLog).order_by(AuditLog.chain_seq.asc()).execution_options(yield_per=1000)
            for row in db.scalars(stmt):
                checked += 1
                if row.chain_seq != checked:
                    return {
                        "valid": False,
                        "checked_records": checked,
                        "broken_at_seq": row.chain_seq,
                        "reason": f"chain_seq_gap: expected {checked}, got {row.chain_seq}",
                        "head_hash": head_hash,
                    }
                if row.prev_hash != expected_prev:
                    return {
                        "valid": False,
                        "checked_records": checked,
                        "broken_at_seq": row.chain_seq,
                        "reason": "prev_hash_mismatch",
                        "head_hash": head_hash,
                    }
                recomputed = compute_audit_hash(
                    row.chain_seq,
                    row.prev_hash,
                    row.created_at_iso,
                    row.actor_username,
                    row.actor_role,
                    row.action,
                    row.target_type,
                    row.target_id,
                    row.ip_address,
                    row.details_json,
                )
                if recomputed != row.record_hash:
                    return {
                        "valid": False,
                        "checked_records": checked,
                        "broken_at_seq": row.chain_seq,
                        "reason": "record_hash_tampered",
                        "head_hash": head_hash,
                    }
                expected_prev = row.record_hash
                head_hash = row.record_hash

        return {
            "valid": True,
            "checked_records": checked,
            "broken_at_seq": None,
            "reason": "ALL_RECORDS_INTACT",
            "head_hash": head_hash,
            "verified_at_iso": utc_now_iso(),
        }

    def check_db_health(self) -> dict[str, Any]:
        t0 = time.perf_counter()
        try:
            with self.read_session() as db:
                db.execute(text("SELECT 1"))
                telemetry_count = int(db.scalar(select(func.count(TelemetryReading.id))) or 0)
                audit_count = int(db.scalar(select(func.count(AuditLog.id))) or 0)
                if self.is_postgres:
                    trig_count = int(
                        db.scalar(
                            text(
                                "SELECT count(*) FROM pg_trigger "
                                "WHERE tgname IN ('trg_audit_logs_worm_row','trg_audit_logs_worm_trunc',"
                                "'trg_telemetry_readings_worm_row','trg_telemetry_readings_worm_trunc')"
                            )
                        )
                        or 0
                    )
                    worm_ok = trig_count >= 4
                else:
                    trig_count = int(
                        db.scalar(
                            text(
                                "SELECT count(*) FROM sqlite_master WHERE type='trigger' "
                                "AND name IN ('trg_audit_logs_no_update','trg_audit_logs_no_delete',"
                                "'trg_telemetry_readings_no_update','trg_telemetry_readings_no_delete')"
                            )
                        )
                        or 0
                    )
                    worm_ok = trig_count >= 4
            return {
                "engine": "PostgreSQL 16" if self.is_postgres else "SQLite (WAL)",
                "status": "UP",
                "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "worm_triggers_active": worm_ok,
                "telemetry_count": telemetry_count,
                "audit_count": audit_count,
            }
        except Exception as exc:
            return {
                "engine": "PostgreSQL 16" if self.is_postgres else "SQLite (WAL)",
                "status": "DOWN",
                "latency_ms": None,
                "worm_triggers_active": False,
                "error": str(exc)[:180],
            }

    def export_gdp_csv(self, site_scope: str = SITE_ALL, limit_telemetry: int = 2000) -> bytes:
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow([
            "record_type",
            "id",
            "site_id",
            "device_id",
            "timestamp_utc",
            "temp_c_or_peak",
            "mkt_c",
            "severity_or_status",
            "details_or_capa",
        ])

        with self.read_session() as db:
            inc_stmt = select(Incident).order_by(Incident.opened_at.desc())
            tel_stmt = select(TelemetryReading).order_by(TelemetryReading.recorded_at.desc()).limit(limit_telemetry)
            if site_scope != SITE_ALL:
                inc_stmt = inc_stmt.where(Incident.site_id == site_scope)
                tel_stmt = tel_stmt.where(TelemetryReading.site_id == site_scope)

            for inc in db.scalars(inc_stmt):
                ts_iso = datetime.fromtimestamp(inc.opened_at, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                detail = (
                    f"type={inc.incident_type}; lot={inc.quarantine_lot or '-'}; "
                    f"qa={inc.qa_decision or 'PENDING'}; root={inc.capa_root_cause or '-'}; action={inc.capa_action or '-'}"
                )
                writer.writerow([
                    "INCIDENT",
                    inc.id,
                    sanitize_csv_cell(inc.site_id),
                    sanitize_csv_cell(inc.device_id),
                    ts_iso,
                    sanitize_csv_cell(inc.peak_temp),
                    sanitize_csv_cell(inc.mkt_celsius),
                    sanitize_csv_cell(f"{inc.severity}/{inc.status}"),
                    sanitize_csv_cell(detail),
                ])

            for r in db.scalars(tel_stmt):
                ts_iso = datetime.fromtimestamp(r.recorded_at, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                writer.writerow([
                    "TELEMETRY",
                    r.id,
                    sanitize_csv_cell(r.site_id),
                    sanitize_csv_cell(r.device_id),
                    ts_iso,
                    sanitize_csv_cell(r.temp),
                    "",
                    sanitize_csv_cell(f"{r.severity}{'/MAINT' if r.in_maintenance else ''}"),
                    sanitize_csv_cell(f"seq={r.seq}; P{r.kafka_partition}@{r.kafka_offset}; z={r.z_score}"),
                ])

        return ("\ufeff" + buf.getvalue()).encode("utf-8")

    def export_compliance_json(self, site_scope: str = SITE_ALL) -> dict[str, Any]:
        chain_check = self.verify_audit_chain()
        with self.read_session() as db:
            dev_stmt = select(Device).order_by(Device.site_id, Device.device_id)
            inc_stmt = select(Incident).order_by(Incident.opened_at.desc()).limit(500)
            aud_stmt = select(AuditLog).order_by(AuditLog.chain_seq.desc()).limit(500)
            if site_scope != SITE_ALL:
                dev_stmt = dev_stmt.where(Device.site_id == site_scope)
                inc_stmt = inc_stmt.where(Incident.site_id == site_scope)
                aud_stmt = aud_stmt.where(AuditLog.site_id.in_([site_scope, SITE_ALL]))

            return {
                "generated_at_iso": utc_now_iso(),
                "site_scope": site_scope,
                "audit_chain_verification": chain_check,
                "devices": [d.to_dict() for d in db.scalars(dev_stmt)],
                "incidents": [i.to_dict() for i in db.scalars(inc_stmt)],
                "audit_logs": [a.to_dict() for a in db.scalars(aud_stmt)],
            }

    def create_backup_snapshot(self) -> dict[str, Any]:
        """Create atomic hot backup (.sql.gz via pg_dump on PostgreSQL, else transactional .json.gz)."""
        ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        pg_dump_bin = shutil.which("pg_dump")

        if self.is_postgres and pg_dump_bin:
            url = make_url(self.database_url)
            filename = f"coldchain_pg_{ts_tag}.sql.gz"
            final_path = self.backup_dir / filename
            tmp_path = self.backup_dir / f".{filename}.tmp"
            env = os.environ.copy()
            if url.password:
                env["PGPASSWORD"] = str(url.password)
            cmd = [
                pg_dump_bin,
                "--no-owner",
                "--no-privileges",
                "-h",
                url.host or "localhost",
                "-p",
                str(url.port or 5432),
                "-U",
                url.username or "postgres",
                url.database or "coldchain",
            ]
            try:
                proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
                assert proc.stdout is not None
                with gzip.open(tmp_path, "wb", compresslevel=6) as gz_f:
                    while True:
                        chunk = proc.stdout.read(65536)
                        if not chunk:
                            break
                        gz_f.write(chunk)
                _, stderr_b = proc.communicate(timeout=60)
                if proc.returncode != 0:
                    tmp_path.unlink(missing_ok=True)
                    raise RuntimeError(f"pg_dump failed ({proc.returncode}): {stderr_b.decode('utf-8', 'replace')[:300]}")
                os.replace(tmp_path, final_path)
                method = "pg_dump_gzip"
            except Exception:
                tmp_path.unlink(missing_ok=True)
                raise
        else:
            filename = f"coldchain_snapshot_{ts_tag}.json.gz"
            final_path = self.backup_dir / filename
            tmp_path = self.backup_dir / f".{filename}.tmp"
            try:
                with self.read_session() as db:
                    if self.is_postgres:
                        db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
                    payload = {
                        "backup_created_at_iso": utc_now_iso(),
                        "engine": "postgresql" if self.is_postgres else "sqlite",
                        "devices": [d.to_dict() for d in db.scalars(select(Device))],
                        "incidents": [i.to_dict() for i in db.scalars(select(Incident).order_by(Incident.id.asc()))],
                        "telemetry_readings": [
                            r.to_dict() for r in db.scalars(select(TelemetryReading).order_by(TelemetryReading.id.asc()).limit(5000))
                        ],
                        "dlq_events": [e.to_dict() for e in db.scalars(select(DlqEvent).order_by(DlqEvent.id.asc()).limit(1000))],
                        "audit_logs": [a.to_dict() for a in db.scalars(select(AuditLog).order_by(AuditLog.chain_seq.asc()))],
                    }
                with gzip.open(tmp_path, "wt", encoding="utf-8", compresslevel=6) as gz_f:
                    json.dump(payload, gz_f, ensure_ascii=False)
                os.replace(tmp_path, final_path)
                method = "transactional_json_gzip"
            except Exception:
                tmp_path.unlink(missing_ok=True)
                raise

        sha256_hex = hashlib.sha256(final_path.read_bytes()).hexdigest()
        size_bytes = final_path.stat().st_size
        return {
            "filename": filename,
            "method": method,
            "size_bytes": size_bytes,
            "sha256": sha256_hex,
            "created_at_iso": utc_now_iso(),
        }

    def list_backups(self) -> list[dict[str, Any]]:
        items = []
        for p in sorted(self.backup_dir.iterdir(), key=lambda x: x.stat().st_mtime, reverse=True):
            if p.is_file() and (p.name.endswith(".sql.gz") or p.name.endswith(".json.gz")) and not p.name.startswith("."):
                st = p.stat()
                items.append({
                    "filename": p.name,
                    "size_bytes": st.st_size,
                    "modified_at": round(st.st_mtime, 3),
                })
        return items
