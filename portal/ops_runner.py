"""Admin-Only Allowlisted Cloud Ops & SOC Module (ZERO arbitrary shell execution).

Provides:
  1. Read-only SSH Brute-Force Bot Analytics from host /var/log/auth.log* (mounted :ro with adm group)
  2. Strict allowlisted script runners: EXP-9 Security Audit, Pipeline Unit Tests, Kafka Topic Offsets
  3. Managed MQTTS TLSv1.3 -> Kafka Bridge lifecycle (start/stop/live log tail)
  4. Real MQTTS TLSv1.3 live scenario triggers (normal batch, P1 overtemp spike, Poison Pill DLQ, LWT offline)
"""

from __future__ import annotations

from collections import Counter, deque
import gzip
import json
import math
import os
from pathlib import Path
import random
import re
import ssl
import subprocess
import sys
import threading
import time
from typing import Any

from portal import MONITORED_KAFKA_TOPICS

try:
    import paho.mqtt.client as mqtt
except Exception:  # pragma: no cover
    mqtt = None  # type: ignore[assignment]

try:
    from confluent_kafka import Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient
except Exception:  # pragma: no cover
    Consumer = None  # type: ignore[assignment]
    TopicPartition = None  # type: ignore[assignment]
    AdminClient = None  # type: ignore[assignment]


RE_INVALID_USER = re.compile(r"Invalid user\s+(\S+)\s+from\s+([0-9a-fA-F:.]+)")
RE_FAILED_PW = re.compile(r"Failed password for (?:invalid user\s+)?(\S+)\s+from\s+([0-9a-fA-F:.]+)")
RE_PREAUTH_USER = re.compile(
    r"(?:Disconnected from|Connection closed by)\s+(?:invalid|authenticating)\s+user\s+(\S+)\s+([0-9a-fA-F:.]+)\s+port\s+\d+\s+\[preauth\]"
)
RE_PREAUTH_NOUSER = re.compile(
    r"(?:Connection closed by|Disconnected from|Connection reset by)\s+([0-9a-fA-F:.]+)\s+port\s+\d+\s+\[preauth\]"
)
RE_AUTH_MAX = re.compile(r"maximum authentication attempts exceeded for (?:invalid user\s+)?(\S+)\s+from\s+([0-9a-fA-F:.]+)")
RE_ACCEPTED_KEY = re.compile(r"Accepted publickey for\s+(\S+)\s+from\s+([0-9a-fA-F:.]+)")
RE_ACCEPTED_PW = re.compile(r"Accepted password for\s+(\S+)\s+from\s+([0-9a-fA-F:.]+)")


def _iter_log_lines(log_dir: Path):
    """Yield (source_filename, line) across auth.log, auth.log.1, and auth.log.*.gz (newest last)."""
    candidates: list[Path] = []
    if not log_dir.is_dir():
        return
    for name in sorted(os.listdir(log_dir), reverse=True):
        if name == "auth.log" or name.startswith("auth.log."):
            p = log_dir / name
            if p.is_file():
                candidates.append(p)
    # Process oldest rotated files first, ending with current auth.log
    candidates.sort(key=lambda p: (0 if p.name != "auth.log" else 1, p.name))

    for p in candidates:
        try:
            if p.name.endswith(".gz"):
                with gzip.open(p, "rt", encoding="utf-8", errors="replace") as fh:
                    for line in fh:
                        yield p.name, line.rstrip("\r\n")
            else:
                with open(p, "r", encoding="utf-8", errors="replace") as fh:
                    for line in fh:
                        yield p.name, line.rstrip("\r\n")
        except OSError:
            continue


def parse_ssh_auth_logs(log_dir: str | Path, max_recent: int = 35) -> dict[str, Any]:
    """Parse Ubuntu/Debian sshd auth.log files (read-only) for brute-force bot telemetry."""
    base = Path(log_dir)
    if not base.is_dir():
        return {
            "available": False,
            "log_dir": str(base),
            "note": "Host auth.log directory not mounted (expected /host_logs/auth.log on Azure VM-2).",
            "total_blocked_attempts": 0,
            "current_log_attempts": 0,
            "unique_attacker_ips": 0,
            "accepted_publickey_logins": 0,
            "accepted_password_logins": 0,
            "files_scanned": [],
            "top_ips": [],
            "top_usernames": [],
            "recent_events": [],
        }

    ip_counter: Counter[str] = Counter()
    user_counter: Counter[str] = Counter()
    recent: deque[dict[str, str]] = deque(maxlen=max_recent)
    files_seen: set[str] = set()
    total_blocked = 0
    current_blocked = 0
    accepted_key = 0
    accepted_pw = 0

    for fname, line in _iter_log_lines(base):
        files_seen.add(fname)
        if "sshd" not in line:
            continue

        if RE_ACCEPTED_KEY.search(line):
            accepted_key += 1
            continue
        if RE_ACCEPTED_PW.search(line):
            accepted_pw += 1
            continue

        matched_user = ""
        matched_ip = ""
        event_kind = ""

        m = RE_FAILED_PW.search(line)
        if m:
            matched_user, matched_ip = m.group(1), m.group(2)
            event_kind = "FAILED_PASSWORD"
        else:
            m = RE_INVALID_USER.search(line)
            if m:
                matched_user, matched_ip = m.group(1), m.group(2)
                event_kind = "INVALID_USER"
            else:
                m = RE_PREAUTH_USER.search(line)
                if m:
                    matched_user, matched_ip = m.group(1), m.group(2)
                    event_kind = "PREAUTH_BLOCKED"
                else:
                    m = RE_AUTH_MAX.search(line)
                    if m:
                        matched_user, matched_ip = m.group(1), m.group(2)
                        event_kind = "MAX_ATTEMPTS"
                    else:
                        m = RE_PREAUTH_NOUSER.search(line)
                        if m:
                            matched_user, matched_ip = "(no-user)", m.group(1)
                            event_kind = "PREAUTH_PROBE"

        if not event_kind:
            continue

        total_blocked += 1
        if fname == "auth.log":
            current_blocked += 1
        if matched_ip:
            ip_counter[matched_ip] += 1
        if matched_user and matched_user != "(no-user)":
            user_counter[matched_user] += 1

        ts_prefix = line.split(" ", 1)[0] if " " in line else ""
        recent.append({
            "file": fname,
            "timestamp": ts_prefix[:26],
            "kind": event_kind,
            "ip": matched_ip,
            "username": matched_user,
            "raw": line[:240],
        })

    recent_list = list(recent)
    recent_list.reverse()
    return {
        "available": len(files_seen) > 0,
        "log_dir": str(base),
        "files_scanned": sorted(files_seen),
        "total_blocked_attempts": total_blocked,
        "current_log_attempts": current_blocked,
        "unique_attacker_ips": len(ip_counter),
        "accepted_publickey_logins": accepted_key,
        "accepted_password_logins": accepted_pw,
        "top_ips": [{"ip": ip, "count": cnt} for ip, cnt in ip_counter.most_common(10)],
        "top_usernames": [{"username": u, "count": cnt} for u, cnt in user_counter.most_common(10)],
        "recent_events": recent_list,
    }


class CloudOpsManager:
    """Manages allowlisted scripts, Bridge process lifecycle, and real MQTTS TLSv1.3 demo triggers."""

    def __init__(
        self,
        *,
        app_root: Path,
        kafka_bootstrap: str,
        edge_host: str = "74.176.209.42",
        cafile: str = "mosquitto/certs/ca.crt",
        host_log_dir: str = "/host_logs",
    ):
        self.app_root = app_root
        self.kafka_bootstrap = kafka_bootstrap
        self.edge_host = edge_host
        self.cafile = str((app_root / cafile).resolve()) if not os.path.isabs(cafile) else cafile
        self.host_log_dir = Path(host_log_dir)

        self._run_lock = threading.Lock()
        self._bridge_lock = threading.Lock()
        self._bridge_proc: subprocess.Popen | None = None
        self._bridge_logs: deque[str] = deque(maxlen=80)
        self._bridge_started_at: float | None = None

        self._feed_lock = threading.Lock()
        self._feed_stop_ev = threading.Event()
        self._feed_thread: threading.Thread | None = None
        self._feed_started_at: float | None = None
        self._feed_interval_sec: float = 3.0
        self._feed_messages_sent: int = 0
        self._feed_last_sent_at: float | None = None
        self._feed_last_error: str | None = None

    def get_live_feed_status(self) -> dict[str, Any]:
        with self._feed_lock:
            running = self._feed_thread is not None and self._feed_thread.is_alive() and not self._feed_stop_ev.is_set()
            return {
                "running": running,
                "interval_sec": self._feed_interval_sec,
                "devices": ["hcm-fridge-01", "hcm-fridge-02", "hn-fridge-01"],
                "started_at": self._feed_started_at if running else None,
                "messages_sent": self._feed_messages_sent,
                "last_sent_at": self._feed_last_sent_at,
                "last_error": self._feed_last_error,
            }

    def start_live_feed(self, interval_sec: float = 3.0) -> dict[str, Any]:
        """Start continuous real MQTTS TLSv1.3 publishers for all 3 vaccine fridges (auto-starts Bridge)."""
        if mqtt is None:
            raise RuntimeError("paho-mqtt unavailable")
        if not Path(self.cafile).is_file():
            raise RuntimeError(f"Thiếu chứng chỉ CA TLS tại {self.cafile}")

        interval = max(1.5, min(float(interval_sec), 30.0))

        # Auto-start Bridge so continuous MQTTS traffic immediately reaches Kafka -> Portal
        if not self.get_bridge_status()["running"]:
            self.start_bridge()

        with self._feed_lock:
            if self._feed_thread is not None and self._feed_thread.is_alive() and not self._feed_stop_ev.is_set():
                return {"started": False, "message": "Luồng cảm biến live đang chạy sẵn.", **self.get_live_feed_status()}

            self._feed_stop_ev.clear()
            self._feed_interval_sec = interval
            self._feed_started_at = round(time.time(), 3)
            self._feed_last_error = None
            t = threading.Thread(
                target=self._live_feed_loop,
                args=(interval,),
                name="portal-mqtts-live-feed",
                daemon=True,
            )
            self._feed_thread = t
            t.start()

        time.sleep(0.6)
        return {
            "started": True,
            "message": f"Đã bật luồng cảm biến MQTTS TLSv1.3 liên tục (3 tủ · {interval:.0f}s/chu kỳ).",
            **self.get_live_feed_status(),
        }

    def stop_live_feed(self) -> dict[str, Any]:
        with self._feed_lock:
            t = self._feed_thread
            was_running = t is not None and t.is_alive()
            self._feed_stop_ev.set()
        if t is not None and t.is_alive():
            t.join(timeout=4.0)
        return {
            "stopped": was_running,
            "message": "Đã dừng luồng cảm biến liên tục." if was_running else "Luồng cảm biến hiện không chạy.",
            **self.get_live_feed_status(),
        }

    def _live_feed_loop(self, interval_sec: float) -> None:
        fleet = [
            {
                "device_id": "hcm-fridge-01",
                "site_id": "site-hcm",
                "port": 1883,
                "user": "hcm-fridge-01",
                "pw": os.getenv("MQTT_HCM01_PASS", "HcmFridge01@2026!"),
                "base": 4.45,
                "amp": 0.28,
                "phase": 0.0,
            },
            {
                "device_id": "hcm-fridge-02",
                "site_id": "site-hcm",
                "port": 1883,
                "user": "hcm-fridge-02",
                "pw": os.getenv("MQTT_HCM02_PASS", "HcmFridge02@2026!"),
                "base": 5.05,
                "amp": 0.26,
                "phase": 2.1,
            },
            {
                "device_id": "hn-fridge-01",
                "site_id": "site-hn",
                "port": 1884,
                "user": "hn-fridge-01",
                "pw": os.getenv("MQTT_HN01_PASS", "HnFridge01@2026!"),
                "base": 4.10,
                "amp": 0.22,
                "phase": 4.2,
            },
        ]

        clients: dict[str, Any] = {}
        seqs: dict[str, int] = {d["device_id"]: int(time.time()) % 100000 for d in fleet}
        tick = 0
        last_bridge_retry = 0.0

        def _connect_device(d: dict[str, Any]):
            dev_id = d["device_id"]
            c = mqtt.Client(
                callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                client_id=f"live-{dev_id}-{int(time.time() * 10) % 10000}",
                protocol=mqtt.MQTTv311,
            )
            c.username_pw_set(d["user"], d["pw"])
            c.tls_set(ca_certs=self.cafile, cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS_CLIENT)
            c.will_set(
                f"iot/sensors/{dev_id}/status",
                json.dumps({"device_id": dev_id, "site_id": d["site_id"], "status": "OFFLINE", "reason": "unexpected_disconnect_lwt"}),
                qos=1,
                retain=True,
            )
            c.connect(self.edge_host, d["port"], keepalive=30)
            c.loop_start()
            # Announce ONLINE cleanly so any prior LWT OFFLINE clears like a real powered fridge
            online_payload = json.dumps({
                "device_id": dev_id,
                "site_id": d["site_id"],
                "status": "ONLINE",
                "reason": "sensor_online",
                "ts": round(time.time(), 3),
            })
            c.publish(f"iot/sensors/{dev_id}/status", online_payload, qos=1, retain=True)
            return c

        try:
            for d in fleet:
                if self._feed_stop_ev.is_set():
                    break
                try:
                    clients[d["device_id"]] = _connect_device(d)
                except Exception as exc:
                    with self._feed_lock:
                        self._feed_last_error = f"{d['device_id']}: {exc}"

            while not self._feed_stop_ev.is_set():
                tick += 1
                now_ts = round(time.time(), 3)
                # Self-heal Bridge if it exited during cold VM boot while Kafka was still warming up
                if not self.get_bridge_status()["running"] and (now_ts - last_bridge_retry) >= 10.0:
                    last_bridge_retry = now_ts
                    try:
                        self.start_bridge()
                    except Exception as exc:
                        with self._feed_lock:
                            self._feed_last_error = f"bridge_restart: {exc}"
                for d in fleet:
                    if self._feed_stop_ev.is_set():
                        break
                    dev_id = d["device_id"]
                    c = clients.get(dev_id)
                    if c is None or not c.is_connected():
                        try:
                            if c is not None:
                                c.loop_stop()
                                c.disconnect()
                        except Exception:
                            pass
                        try:
                            c = _connect_device(d)
                            clients[dev_id] = c
                        except Exception as exc:
                            with self._feed_lock:
                                self._feed_last_error = f"{dev_id}: {exc}"
                            continue

                    # Realistic refrigeration compressor micro-cycle inside WHO GDP 2.0-8.0C
                    wave = math.sin(tick * 0.25 + d["phase"]) * d["amp"]
                    noise = random.uniform(-0.06, 0.06)
                    temp_val = round(d["base"] + wave + noise, 2)
                    seqs[dev_id] += 1
                    payload = json.dumps({
                        "device_id": dev_id,
                        "site_id": d["site_id"],
                        "profile": "coldchain",
                        "seq": seqs[dev_id],
                        "temp": temp_val,
                        "unit": "C",
                        "ts": now_ts,
                    })
                    try:
                        info = c.publish(f"iot/sensors/{dev_id}/temp", payload, qos=1)
                        info.wait_for_publish(timeout=4.0)
                        with self._feed_lock:
                            self._feed_messages_sent += 1
                            self._feed_last_sent_at = now_ts
                            self._feed_last_error = None
                    except Exception as exc:
                        with self._feed_lock:
                            self._feed_last_error = f"{dev_id}: {exc}"

                self._feed_stop_ev.wait(timeout=interval_sec)
        finally:
            for c in clients.values():
                try:
                    c.loop_stop()
                    c.disconnect()
                except Exception:
                    pass

    def get_bridge_status(self) -> dict[str, Any]:
        with self._bridge_lock:
            running = self._bridge_proc is not None and self._bridge_proc.poll() is None
            pid = self._bridge_proc.pid if running and self._bridge_proc else None
            rc = None if running or self._bridge_proc is None else self._bridge_proc.returncode
            return {
                "running": running,
                "pid": pid,
                "exit_code": rc,
                "started_at": self._bridge_started_at if running else None,
                "ca_cert_exists": Path(self.cafile).is_file(),
                "recent_logs": list(self._bridge_logs),
            }

    def start_bridge(self) -> dict[str, Any]:
        bridge_pass = os.getenv("MQTT_BRIDGE_PASS", "Bridge@Core2026!")
        bridge_user = os.getenv("MQTT_BRIDGE_USER", "bridge-core")
        brokers = os.getenv("MQTT_EDGE_BROKERS", f"site-hcm={self.edge_host}:1883,site-hn={self.edge_host}:1884")

        with self._bridge_lock:
            if self._bridge_proc is not None and self._bridge_proc.poll() is None:
                return {"started": False, "message": "Bridge đang chạy sẵn.", **self.get_bridge_status()}
            if not Path(self.cafile).is_file():
                raise RuntimeError(f"Thiếu chứng chỉ CA TLS tại {self.cafile}")

            self._bridge_logs.clear()
            cmd = [
                sys.executable,
                "-u",
                str(self.app_root / "bridge.py"),
                "--mqtt-brokers",
                brokers,
                "--mqtt-tls",
                "--mqtt-cafile",
                self.cafile,
                "--mqtt-user",
                bridge_user,
                "--mqtt-pass",
                bridge_pass,
                "--kafka-broker",
                self.kafka_bootstrap,
            ]
            proc = subprocess.Popen(
                cmd,
                cwd=str(self.app_root),
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
            self._bridge_proc = proc
            self._bridge_started_at = round(time.time(), 3)

            def _drain():
                assert proc.stdout is not None
                for line in proc.stdout:
                    with self._bridge_lock:
                        self._bridge_logs.append(line.rstrip("\r\n"))

            threading.Thread(target=_drain, name="bridge-log-reader", daemon=True).start()

        time.sleep(1.0)
        return {"started": True, "message": "Đã khởi chạy MQTTS TLSv1.3 → Kafka Bridge.", **self.get_bridge_status()}

    def stop_bridge(self) -> dict[str, Any]:
        with self._bridge_lock:
            proc = self._bridge_proc
            if proc is None or proc.poll() is not None:
                return {"stopped": False, "message": "Bridge hiện không chạy.", "running": False, "recent_logs": list(self._bridge_logs)}
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
            self._bridge_logs.append("[OPS] Bridge stopped gracefully via Web Portal.")
        return {"stopped": True, "message": "Đã dừng Bridge an toàn.", **self.get_bridge_status()}

    def inspect_kafka_topics(self) -> dict[str, Any]:
        if AdminClient is None or Consumer is None or TopicPartition is None:
            return {"available": False, "topics": [], "error": "confluent_kafka unavailable"}

        t0 = time.perf_counter()
        admin = AdminClient({"bootstrap.servers": self.kafka_bootstrap, "socket.timeout.ms": 2500})
        meta = admin.list_topics(timeout=3.0)
        cons = Consumer({
            "bootstrap.servers": self.kafka_bootstrap,
            "group.id": "portal-ops-inspector",
            "enable.auto.commit": False,
        })
        topics_out = []
        try:
            for tname in MONITORED_KAFKA_TOPICS:
                t_meta = meta.topics.get(tname)
                if not t_meta or t_meta.error is not None:
                    topics_out.append({"topic": tname, "exists": False, "total_messages": 0, "partitions": []})
                    continue
                parts = []
                total_msgs = 0
                for pid, pm in sorted(t_meta.partitions.items()):
                    low, high = cons.get_watermark_offsets(TopicPartition(tname, pid), timeout=2.5)
                    msg_cnt = max(0, int(high) - int(low))
                    total_msgs += msg_cnt
                    parts.append({
                        "partition": pid,
                        "leader": pm.leader,
                        "replicas": list(pm.replicas or []),
                        "isr": list(pm.isrs or []),
                        "low_offset": int(low),
                        "high_offset": int(high),
                        "messages": msg_cnt,
                    })
                topics_out.append({
                    "topic": tname,
                    "exists": True,
                    "total_messages": total_msgs,
                    "partitions": parts,
                })
        finally:
            cons.close()

        return {
            "available": True,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
            "broker_count": len(meta.brokers or {}),
            "topics": topics_out,
        }

    def run_allowlisted_script(self, script_name: str) -> dict[str, Any]:
        """Run ONLY pre-approved, parameterized scripts (NO arbitrary shell)."""
        if script_name == "kafka_topic_offsets":
            info = self.inspect_kafka_topics()
            lines = [
                f"=== KAFKA 3-BROKER KRAFT WATERMARK OFFSETS (Brokers={info.get('broker_count', 0)}, {info.get('elapsed_ms', 0)} ms) ==="
            ]
            for t in info.get("topics", []):
                lines.append(f"\nTopic: {t['topic']} | Total Messages = {t['total_messages']}")
                for p in t.get("partitions", []):
                    lines.append(
                        f"  - P{p['partition']} | Leader=kafka-{p['leader']} | ISR={p['isr']}/{p['replicas']} "
                        f"| Offsets=[{p['low_offset']}..{p['high_offset']}] ({p['messages']} msgs)"
                    )
            return {
                "script": script_name,
                "exit_code": 0 if info.get("available") else 1,
                "elapsed_ms": info.get("elapsed_ms", 0),
                "stdout": "\n".join(lines),
                "data": info,
            }

        if not self._run_lock.acquire(blocking=False):
            raise RuntimeError("Một kịch bản kiểm chứng khác đang chạy — vui lòng chờ hoàn tất (vài giây).")

        try:
            t0 = time.perf_counter()
            if script_name == "exp9_security_audit":
                if not Path(self.cafile).is_file():
                    raise RuntimeError(f"Không tìm thấy chứng chỉ CA tại {self.cafile}")
                cmd = [
                    sys.executable,
                    str(self.app_root / "security_audit_exp9.py"),
                    "--host",
                    self.edge_host,
                    "--cafile",
                    self.cafile,
                    "--kafka-broker",
                    self.kafka_bootstrap,
                ]
                timeout_s = 45
                run_cwd = str(self.app_root / "data") if (self.app_root / "data").is_dir() else str(self.app_root)
            elif script_name == "unit_tests":
                test_file = self.app_root / "tests" / "test_pipeline_logic.py"
                if not test_file.is_file():
                    raise RuntimeError("Không tìm thấy tests/test_pipeline_logic.py")
                cmd = [sys.executable, "-m", "unittest", str(test_file), "-v"]
                timeout_s = 20
                run_cwd = str(self.app_root)
            else:
                raise ValueError(f"Unsupported allowlisted script: {script_name}")

            proc = subprocess.run(
                cmd,
                cwd=run_cwd,
                capture_output=True,
                text=True,
                timeout=timeout_s,
            )
            combined = (proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")
            return {
                "script": script_name,
                "exit_code": proc.returncode,
                "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
                "stdout": combined.strip()[-8000:],
            }
        finally:
            self._run_lock.release()

    def trigger_live_mqtt_scenario(self, scenario: str) -> dict[str, Any]:
        """Publish authentic MQTTS TLSv1.3 messages to VM-1 Edge using per-device ACL accounts."""
        if mqtt is None:
            raise RuntimeError("paho-mqtt unavailable")
        if not Path(self.cafile).is_file():
            raise RuntimeError(f"Không tìm thấy chứng chỉ CA tại {self.cafile}")

        t0 = time.perf_counter()
        sent_summary: list[str] = []

        def _publish_with_tls(port: int, user: str, pw: str, topic: str, payloads: list[str]):
            client = mqtt.Client(
                callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                client_id=f"portal-ops-{user}-{int(time.time() * 100) % 10000}",
                protocol=mqtt.MQTTv311,
            )
            client.username_pw_set(user, pw)
            client.tls_set(ca_certs=self.cafile, cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS_CLIENT)
            client.connect(self.edge_host, port, keepalive=20)
            client.loop_start()
            time.sleep(0.35)
            try:
                for p in payloads:
                    client.publish(topic, p, qos=1).wait_for_publish(timeout=5)
                    time.sleep(0.12)
            finally:
                client.loop_stop()
                client.disconnect()

        now = round(time.time(), 3)
        seq_base = int(now) % 100000

        if scenario == "normal_batch":
            hcm_msgs = [
                json.dumps({"device_id": "hcm-fridge-01", "site_id": "site-hcm", "profile": "coldchain", "seq": seq_base + i, "temp": t, "unit": "C", "ts": round(now + i * 0.2, 3)})
                for i, t in enumerate([4.4, 4.5, 4.6], start=1)
            ]
            hn_msgs = [
                json.dumps({"device_id": "hn-fridge-01", "site_id": "site-hn", "profile": "coldchain", "seq": seq_base + i, "temp": t, "unit": "C", "ts": round(now + i * 0.2, 3)})
                for i, t in enumerate([4.2, 4.3], start=1)
            ]
            _publish_with_tls(1883, "hcm-fridge-01", os.getenv("MQTT_HCM01_PASS", "HcmFridge01@2026!"), "iot/sensors/hcm-fridge-01/temp", hcm_msgs)
            _publish_with_tls(1884, "hn-fridge-01", os.getenv("MQTT_HN01_PASS", "HnFridge01@2026!"), "iot/sensors/hn-fridge-01/temp", hn_msgs)
            sent_summary = [
                "MQTTS TLSv1.3 -> 74.176.209.42:1883 (hcm-fridge-01): 3 mẫu GDP chuẩn (4.4°C, 4.5°C, 4.6°C)",
                "MQTTS TLSv1.3 -> 74.176.209.42:1884 (hn-fridge-01): 2 mẫu GDP chuẩn (4.2°C, 4.3°C)",
            ]
        elif scenario == "overtemp_spike":
            msg = json.dumps({"device_id": "hcm-fridge-01", "site_id": "site-hcm", "profile": "coldchain", "seq": seq_base + 1, "temp": 9.5, "unit": "C", "ts": now})
            _publish_with_tls(1883, "hcm-fridge-01", os.getenv("MQTT_HCM01_PASS", "HcmFridge01@2026!"), "iot/sensors/hcm-fridge-01/temp", [msg])
            sent_summary = [
                "MQTTS TLSv1.3 -> 74.176.209.42:1883 (hcm-fridge-01): Bơm quá nhiệt 9.5°C (vượt ngưỡng GDP 8.0°C -> kích hoạt P1_CRITICAL + AUTO_HOLD)"
            ]
        elif scenario == "poison_pill_dlq":
            _publish_with_tls(1883, "hcm-fridge-01", os.getenv("MQTT_HCM01_PASS", "HcmFridge01@2026!"), "iot/sensors/hcm-fridge-01/temp", ["{corrupt_json_poison_pill_demo"])
            sent_summary = [
                "MQTTS TLSv1.3 -> 74.176.209.42:1883 (hcm-fridge-01): Gửi gói lỗi '{corrupt_json_poison_pill_demo' -> Bridge đẩy vào Dead Letter Queue (iot.temperature.dlq)"
            ]
        elif scenario == "lwt_disconnect":
            lwt_msg = json.dumps({"device_id": "hcm-fridge-01", "site_id": "site-hcm", "status": "OFFLINE", "reason": "unexpected_disconnect_lwt", "ts": now})
            _publish_with_tls(1883, "hcm-fridge-01", os.getenv("MQTT_HCM01_PASS", "HcmFridge01@2026!"), "iot/sensors/hcm-fridge-01/status", [lwt_msg])
            sent_summary = [
                "MQTTS TLSv1.3 -> 74.176.209.42:1883 (hcm-fridge-01): Phát bản tin LWT OFFLINE (unexpected_disconnect_lwt -> kích hoạt P1_CRITICAL)"
            ]
        else:
            raise ValueError(f"Unknown scenario: {scenario}")

        return {
            "scenario": scenario,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
            "bridge_running": self.get_bridge_status()["running"],
            "details": sent_summary,
        }
