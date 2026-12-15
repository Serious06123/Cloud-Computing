"""Kafka Consumer Worker + GDP Anomaly Engine + Maintenance Suppression + Incident Coalescing.

Reuses ColdChainAnomalyDetector from anomaly_detector.py, persists idempotently into PostgreSQL/SQLite,
and emits scoped realtime events into the SSE bus.
"""

from __future__ import annotations

import json
import math
import os
import random
import threading
import time
from typing import Any, Callable
import urllib.request

from sqlalchemy import desc, select
from sqlalchemy.exc import IntegrityError

from anomaly_detector import ColdChainAnomalyDetector
from portal import (
    ACTIVE_INCIDENT_STATUSES,
    INCIDENT_OPEN,
    MONITORED_KAFKA_TOPICS,
    normalize_site_id,
)
from portal.database import (
    Device,
    DlqEvent,
    Incident,
    PortalDatabase,
    TelemetryReading,
    compute_mkt,
    utc_now_ts,
)

try:
    from confluent_kafka import Consumer, KafkaError
except Exception:  # pragma: no cover
    Consumer = None  # type: ignore[assignment]
    KafkaError = None  # type: ignore[assignment]


class PortalKafkaWorker:
    """Consumes iot.temperature, iot.device.status, iot.temperature.dlq into PortalDatabase."""

    def __init__(
        self,
        portal_db: PortalDatabase,
        kafka_bootstrap: str,
        group_id: str = "enterprise-portal-group",
        demo_mode: bool = False,
        webhook_url: str = "",
        on_event: Callable[[dict[str, Any]], None] | None = None,
    ):
        self.portal_db = portal_db
        self.kafka_bootstrap = kafka_bootstrap
        self.group_id = group_id
        self.demo_mode = demo_mode
        self.webhook_url = (webhook_url or "").strip()
        self.on_event = on_event

        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._detector = ColdChainAnomalyDetector(min_temp=2.0, max_temp=8.0, window_size=15, z_threshold=3.0, roc_threshold=0.6)
        self._consecutive_warnings: dict[str, int] = {}
        self._last_webhook_at: dict[str, float] = {}
        self._demo_seq = 0

    def reset_device_baseline_sample(self, device_id: str) -> None:
        """Clear _last_sample on maintenance exit so normal recovery does not trigger false THERMAL_DRIFT_RATE."""
        with self._lock:
            self._detector._last_sample.pop(device_id, None)
            self._consecutive_warnings.pop(device_id, None)

    def warmup_from_db(self) -> None:
        """Pre-seed Rolling Z-Score baseline with up to 15 recent NORMAL non-maintenance samples per device."""
        with self.portal_db.read_session() as db:
            devices = list(db.scalars(select(Device)))
            for dev in devices:
                rows = list(
                    db.scalars(
                        select(TelemetryReading)
                        .where(
                            TelemetryReading.device_id == dev.device_id,
                            TelemetryReading.severity == "NORMAL",
                            TelemetryReading.in_maintenance.is_(False),
                        )
                        .order_by(desc(TelemetryReading.recorded_at))
                        .limit(15)
                    )
                )
                rows.reverse()
                with self._lock:
                    for r in rows:
                        self._detector.evaluate(dev.device_id, r.temp, r.recorded_at)

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self.warmup_from_db()
        self._stop_event.clear()
        target = self._run_demo_loop if self.demo_mode else self._run_kafka_loop
        self._thread = threading.Thread(target=target, name="portal-kafka-worker", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=4)

    def _emit(self, event_type: str, site_id: str, payload: dict[str, Any]) -> None:
        if self.on_event:
            self.on_event({"type": event_type, "site_id": site_id, "data": payload, "ts": utc_now_ts()})

    def _send_webhook_async(self, title: str, detail: dict[str, Any]) -> None:
        if not self.webhook_url:
            return

        dev_id = str(detail.get("device_id") or "unknown")
        self._last_webhook_at[dev_id] = utc_now_ts()

        def _post():
            try:
                is_lwt = title == "P1_LWT_OFFLINE" or detail.get("incident_type") == "LWT_OFFLINE"
                is_low = detail.get("incident_type") == "LOW_TEMP_BREACH"
                site = detail.get("site_id") or "N/A"
                inc_id = detail.get("id")
                temp_val = detail.get("trigger_temp")
                peak_val = detail.get("peak_temp")
                min_val = detail.get("min_temp")
                mkt_val = detail.get("mkt_celsius")
                reason = detail.get("trigger_reason") or "GDP excursion"
                inc_status = detail.get("status") or "OPEN"
                portal_url = os.environ.get("PORTAL_PUBLIC_URL", "http://40.81.201.84:8090").strip()

                if is_lwt:
                    headline = f"🚨 [P1 MẤT ĐIỆN LWT] Tủ `{dev_id}` ({site}) vừa mất kết nối đột ngột!"
                elif is_low:
                    disp = min_val if min_val is not None else temp_val
                    headline = f"🚨 [P1 ĐÔNG BĂNG GDP] Tủ `{dev_id}` ({site}) xuống **{disp}°C** (ngưỡng 2–8°C)!"
                else:
                    disp = peak_val if peak_val is not None else temp_val
                    headline = f"🚨 [P1 QUÁ NHIỆT GDP] Tủ `{dev_id}` ({site}) chạm **{disp}°C** (ngưỡng 2–8°C)!"

                fields = [
                    {"name": "Tủ bảo quản", "value": f"`{dev_id}` ({site})", "inline": True},
                    {"name": "Sự cố / Trạng thái", "value": f"#{inc_id} · **{inc_status}**", "inline": True},
                    {"name": "Mức độ", "value": "**P1_CRITICAL (AUTO_HOLD)**", "inline": True},
                ]
                if temp_val is not None:
                    ext_val = min_val if is_low and min_val is not None else peak_val
                    ext_label = "Thấp nhất" if is_low else "Đỉnh"
                    fields.append({"name": f"Nhiệt độ đo / {ext_label}", "value": f"{temp_val}°C / **{ext_val}°C**", "inline": True})
                if mkt_val is not None:
                    fields.append({"name": "MKT (USP <1079>)", "value": f"{mkt_val}°C", "inline": True})
                fields.append({"name": "Nguyên nhân", "value": f"`{reason}`", "inline": False})
                fields.append({"name": "Xử lý trên Portal", "value": portal_url, "inline": False})

                payload = {
                    "username": "ColdChain GDP Alert Bot",
                    "content": headline,
                    "embeds": [
                        {
                            "title": "CẢNH BÁO CHUỖI LẠNH VACCINE CHUẨN WHO GDP",
                            "color": 0xBE123C,
                            "fields": fields,
                            "footer": {"text": "Azure 2-VM IoT MQTT + Apache Kafka + PostgreSQL 16 WORM"},
                        }
                    ],
                }
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                req = urllib.request.Request(
                    self.webhook_url,
                    data=body,
                    headers={"Content-Type": "application/json", "User-Agent": "ColdChainPortal/2.0"},
                    method="POST",
                )
                urllib.request.urlopen(req, timeout=4.0).read()
            except Exception as exc:
                print(f"[webhook] alert delivery failed for {dev_id}: {exc}", flush=True)

        threading.Thread(target=_post, daemon=True).start()

    def _ensure_device(self, db, device_id: str, site_id: str) -> Device:
        dev = db.get(Device, device_id)
        if dev is None:
            dev = Device(device_id=device_id, site_id=site_id, label=f"Cảm biến {device_id} ({site_id})", status="ONLINE")
            db.add(dev)
            db.flush()
        return dev

    def process_temperature_event(
        self,
        data: dict[str, Any],
        *,
        kafka_topic: str = "iot.temperature",
        kafka_partition: int = 0,
        kafka_offset: int = -1,
        key_fallback: str | None = None,
    ) -> dict[str, Any] | None:
        """Process 1 validated temperature reading with idempotency, maintenance suppression, coalescing & MKT."""
        device_id = str(data.get("device_id") or key_fallback or "").strip()
        if not device_id or "temp" not in data:
            return None
        try:
            temp = float(data["temp"])
        except (TypeError, ValueError):
            return None
        if not math.isfinite(temp):
            return None

        site_id = normalize_site_id(data.get("site_id"), device_id)
        seq = int(data.get("seq") or 0)
        now_ts = utc_now_ts()
        recorded_at = float(data.get("bridge_ts") or data.get("ts") or now_ts)

        # Avoid duplicate negative offsets colliding in tests/demo mode
        if kafka_offset < 0:
            kafka_offset = int(time.time() * 1_000_000)

        opened_or_updated_incident: dict[str, Any] | None = None
        new_p1_webhook = False

        with self.portal_db.write_session() as db:
            dev = self._ensure_device(db, device_id, site_id)
            site_id = dev.site_id
            in_maint = dev.is_in_maintenance(now_ts)

            if in_maint:
                severity = "MAINTENANCE"
                reasons = ["MAINTENANCE_SUPPRESSED"]
                z_score = None
                delta_temp = None
            else:
                with self._lock:
                    eval_res = self._detector.evaluate(device_id, temp, recorded_at)
                severity = eval_res["severity"]
                reasons = list(eval_res["reasons"])
                z_score = eval_res["z_score"]
                delta_temp = eval_res["delta_temp"]

            reading = TelemetryReading(
                device_id=device_id,
                site_id=site_id,
                seq=seq,
                temp=round(temp, 3),
                severity=severity,
                z_score=z_score,
                delta_temp=delta_temp,
                reasons_json=json.dumps(reasons, ensure_ascii=False),
                in_maintenance=in_maint,
                kafka_topic=kafka_topic,
                kafka_partition=kafka_partition,
                kafka_offset=kafka_offset,
                recorded_at=recorded_at,
                ingested_at=now_ts,
            )
            db.add(reading)
            try:
                db.flush()
            except IntegrityError:
                db.rollback()
                return None

            dev.status = "ONLINE"
            dev.last_temp = round(temp, 3)
            dev.last_severity = severity
            dev.last_z_score = z_score
            dev.last_seen_ts = recorded_at

            if not in_maint:
                if severity == "CRITICAL":
                    self._consecutive_warnings[device_id] = 0
                    inc_type = "HIGH_TEMP_BREACH" if temp > dev.max_temp else "LOW_TEMP_BREACH"
                    inc, created_p1 = self._upsert_active_incident(
                        db,
                        dev=dev,
                        incident_type=inc_type,
                        severity="P1_CRITICAL",
                        temp=temp,
                        reason=", ".join(reasons),
                        event_ts=now_ts,
                    )
                    dev.quarantine_status = "AUTO_HOLD" if dev.quarantine_status == "CLEAR" else dev.quarantine_status
                    opened_or_updated_incident = inc.to_dict()
                    new_p1_webhook = created_p1
                elif severity == "WARNING":
                    self._consecutive_warnings[device_id] = self._consecutive_warnings.get(device_id, 0) + 1
                    strong_early = ("Z_SCORE_ANOMALY" in reasons and "THERMAL_DRIFT_RATE" in reasons)
                    if self._consecutive_warnings[device_id] >= 2 or strong_early:
                        inc, _ = self._upsert_active_incident(
                            db,
                            dev=dev,
                            incident_type="EARLY_WARNING_ZSCORE",
                            severity="P2_WARNING",
                            temp=temp,
                            reason=", ".join(reasons),
                            event_ts=now_ts,
                        )
                        if dev.quarantine_status == "CLEAR":
                            dev.quarantine_status = "MONITORING"
                        opened_or_updated_incident = inc.to_dict()
                else:
                    self._consecutive_warnings[device_id] = 0
                    # Update MKT if an active incident exists on this device
                    active_inc = self._get_active_incident(db, device_id)
                    if active_inc is not None:
                        self._refresh_incident_metrics(db, active_inc, temp, now_ts)
                        opened_or_updated_incident = active_inc.to_dict()

            reading_dict = reading.to_dict()
            dev_dict = dev.to_dict()

        self._emit("telemetry", site_id, {"reading": reading_dict, "device": dev_dict})
        if opened_or_updated_incident:
            self._emit("incident", site_id, opened_or_updated_incident)
            cooldown_ok = (now_ts - self._last_webhook_at.get(device_id, 0.0)) >= 25.0
            if new_p1_webhook or (severity == "CRITICAL" and not in_maint and cooldown_ok):
                self._send_webhook_async("P1_CRITICAL_COLDCHAIN", opened_or_updated_incident)

        return reading_dict

    def process_status_event(
        self,
        data: dict[str, Any],
        *,
        key_fallback: str | None = None,
    ) -> dict[str, Any] | None:
        """Process iot.device.status (ONLINE, OFFLINE via LWT, OFFLINE_GRACEFUL)."""
        device_id = str(data.get("device_id") or key_fallback or "").strip()
        if not device_id:
            return None
        site_id = normalize_site_id(data.get("site_id"), device_id)
        dev_status = str(data.get("status") or "UNKNOWN").upper()
        reason = str(data.get("reason") or "")
        now_ts = utc_now_ts()

        inc_dict: dict[str, Any] | None = None
        new_p1 = False

        with self.portal_db.write_session() as db:
            dev = self._ensure_device(db, device_id, site_id)
            site_id = dev.site_id
            dev.status = dev_status
            dev.last_seen_ts = now_ts

            # Only unexpected LWT OFFLINE triggers P1 (ignore OFFLINE_GRACEFUL and maintenance)
            if dev_status == "OFFLINE" and not dev.is_in_maintenance(now_ts):
                inc, created_p1 = self._upsert_active_incident(
                    db,
                    dev=dev,
                    incident_type="LWT_OFFLINE",
                    severity="P1_CRITICAL",
                    temp=dev.last_temp,
                    reason=reason or "unexpected_disconnect_lwt",
                    event_ts=now_ts,
                )
                if dev.quarantine_status == "CLEAR":
                    dev.quarantine_status = "AUTO_HOLD"
                inc_dict = inc.to_dict()
                new_p1 = created_p1
            dev_dict = dev.to_dict()

        self._emit("device_status", site_id, dev_dict)
        if inc_dict:
            self._emit("incident", site_id, inc_dict)
            cooldown_ok = (now_ts - self._last_webhook_at.get(device_id, 0.0)) >= 25.0
            if new_p1 or cooldown_ok:
                self._send_webhook_async("P1_LWT_OFFLINE", inc_dict)
        return dev_dict

    def process_dlq_event(
        self,
        data: dict[str, Any],
        *,
        kafka_partition: int = 0,
        kafka_offset: int = -1,
    ) -> dict[str, Any] | None:
        device_id = str(data.get("device_id") or "unknown").strip()
        site_id = normalize_site_id(data.get("site_id"), device_id)
        if kafka_offset < 0:
            kafka_offset = int(time.time() * 1_000_000)

        with self.portal_db.write_session() as db:
            ev = DlqEvent(
                site_id=site_id,
                device_id=device_id,
                error_reason=str(data.get("error_reason") or "unknown_dlq_error")[:250],
                raw_payload=str(data.get("raw_payload") or "")[:1000],
                kafka_partition=kafka_partition,
                kafka_offset=kafka_offset,
                dlq_ts=float(data.get("dlq_ts") or utc_now_ts()),
            )
            db.add(ev)
            try:
                db.flush()
            except IntegrityError:
                db.rollback()
                return None
            ev_dict = ev.to_dict()

        self._emit("dlq", site_id, ev_dict)
        return ev_dict

    def _get_active_incident(self, db, device_id: str) -> Incident | None:
        return db.scalar(
            select(Incident)
            .where(Incident.device_id == device_id, Incident.status.in_(ACTIVE_INCIDENT_STATUSES))
            .limit(1)
        )

    def _refresh_incident_metrics(self, db, inc: Incident, temp: float | None, now_ts: float) -> None:
        inc.updated_at = now_ts
        if temp is not None:
            inc.sample_count = int(inc.sample_count or 0) + 1
            inc.peak_temp = round(max(inc.peak_temp, temp), 3) if inc.peak_temp is not None else round(temp, 3)
            inc.min_temp_observed = (
                round(min(inc.min_temp_observed, temp), 3) if inc.min_temp_observed is not None else round(temp, 3)
            )
        temps = list(
            db.scalars(
                select(TelemetryReading.temp).where(
                    TelemetryReading.device_id == inc.device_id,
                    TelemetryReading.recorded_at >= inc.opened_at - 1.0,
                )
            )
        )
        if temps:
            inc.mkt_celsius = compute_mkt(temps)
        elif temp is not None:
            inc.mkt_celsius = compute_mkt([temp])

    def _upsert_active_incident(
        self,
        db,
        *,
        dev: Device,
        incident_type: str,
        severity: str,
        temp: float | None,
        reason: str,
        event_ts: float,
    ) -> tuple[Incident, bool]:
        existing = self._get_active_incident(db, dev.device_id)
        if existing is not None:
            upgraded_to_p1 = False
            if severity == "P1_CRITICAL" and existing.severity != "P1_CRITICAL":
                existing.severity = "P1_CRITICAL"
                existing.incident_type = incident_type
                existing.trigger_reason = reason[:250]
                upgraded_to_p1 = True
                self.portal_db.append_audit_log(
                    db,
                    actor_username="system_alert_engine",
                    actor_role="system",
                    action="INCIDENT_ESCALATED_P1",
                    target_type="incident",
                    target_id=str(existing.id),
                    site_id=dev.site_id,
                    ip_address="127.0.0.1",
                    details={"device_id": dev.device_id, "temp": temp, "reason": reason},
                )
            self._refresh_incident_metrics(db, existing, temp, event_ts)
            db.flush()
            return existing, upgraded_to_p1

        inc = Incident(
            device_id=dev.device_id,
            site_id=dev.site_id,
            incident_type=incident_type,
            severity=severity,
            status=INCIDENT_OPEN,
            trigger_temp=round(temp, 3) if temp is not None else None,
            peak_temp=round(temp, 3) if temp is not None else None,
            min_temp_observed=round(temp, 3) if temp is not None else None,
            sample_count=1 if temp is not None else 0,
            trigger_reason=reason[:250],
            mkt_celsius=compute_mkt([temp]) if temp is not None else None,
            opened_at=event_ts,
            updated_at=event_ts,
        )
        db.add(inc)
        db.flush()
        self.portal_db.append_audit_log(
            db,
            actor_username="system_alert_engine",
            actor_role="system",
            action="INCIDENT_OPENED",
            target_type="incident",
            target_id=str(inc.id),
            site_id=dev.site_id,
            ip_address="127.0.0.1",
            details={
                "device_id": dev.device_id,
                "incident_type": incident_type,
                "severity": severity,
                "temp": temp,
                "reason": reason,
            },
        )
        return inc, (severity == "P1_CRITICAL")

    def _run_kafka_loop(self) -> None:
        if Consumer is None or not self.kafka_bootstrap:
            return

        consumer = Consumer({
            "bootstrap.servers": self.kafka_bootstrap,
            "group.id": self.group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": 15000,
        })
        consumer.subscribe(list(MONITORED_KAFKA_TOPICS))

        try:
            while not self._stop_event.is_set():
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    if KafkaError and msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    continue

                topic = msg.topic()
                partition = msg.partition()
                offset = msg.offset()
                key_str = msg.key().decode("utf-8", errors="replace") if msg.key() else None
                try:
                    payload = json.loads(msg.value().decode("utf-8", errors="replace"))
                except Exception:
                    consumer.commit(message=msg, asynchronous=False)
                    continue

                try:
                    if topic == "iot.temperature":
                        self.process_temperature_event(
                            payload,
                            kafka_topic=topic,
                            kafka_partition=partition,
                            kafka_offset=offset,
                            key_fallback=key_str,
                        )
                    elif topic == "iot.device.status":
                        self.process_status_event(payload, key_fallback=key_str)
                    elif topic == "iot.temperature.dlq":
                        self.process_dlq_event(payload, kafka_partition=partition, kafka_offset=offset)
                    consumer.commit(message=msg, asynchronous=False)
                except Exception:
                    # Leave uncommitted on transient DB error so Kafka replays safely
                    time.sleep(0.5)
        finally:
            try:
                consumer.close()
            except Exception:
                pass

    def _run_demo_loop(self) -> None:
        """Generates smooth cold-chain readings for local offline testing (--demo-mode)."""
        devices = [
            ("hcm-fridge-01", "site-hcm", 4.5, 0.0),
            ("hcm-fridge-02", "site-hcm", 4.9, 1.3),
            ("hn-fridge-01", "site-hn", 4.2, 2.5),
        ]
        while not self._stop_event.is_set():
            self._demo_seq += 1
            now = utc_now_ts()
            for idx, (dev_id, site_id, base, phase) in enumerate(devices):
                temp = round(base + 0.35 * math.sin(self._demo_seq * 0.3 + phase) + random.uniform(-0.1, 0.1), 2)
                self.process_temperature_event(
                    {"device_id": dev_id, "site_id": site_id, "seq": self._demo_seq, "temp": temp, "ts": now},
                    kafka_topic="iot.temperature",
                    kafka_partition=idx,
                    kafka_offset=self._demo_seq * 10 + idx,
                )
            self._stop_event.wait(2.5)
