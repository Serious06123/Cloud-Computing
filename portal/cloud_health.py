"""Background Cloud HA Health Poller (VM-1 HAProxy/Mosquitto + VM-2 Kafka 3-Broker KRaft + PostgreSQL 16).

Strictly allowlists the 3 operational Kafka topics (iot.temperature, iot.device.status, iot.temperature.dlq)
so legacy RF=1 benchmark topics on VM-2 never trigger false HA_CRITICAL alerts during broker failover demos.
"""

from __future__ import annotations

import csv
import io
import socket
import threading
import time
from typing import Any, Callable
import urllib.request

from portal import MONITORED_KAFKA_TOPICS
from portal.database import PortalDatabase, utc_now_iso

try:
    from confluent_kafka.admin import AdminClient
except Exception:  # pragma: no cover
    AdminClient = None  # type: ignore[assignment]


EXPECTED_BROKER_IDS = (1, 2, 3)


def parse_haproxy_csv(raw_csv: str) -> dict[str, Any]:
    """Parse HAProxy ';csv' stats (strips leading '# ' on header line)."""
    lines = [ln for ln in raw_csv.splitlines() if ln.strip()]
    if not lines:
        return {"status": "DOWN", "backends": [], "algorithm": "leastconn"}
    if lines[0].startswith("# "):
        lines[0] = lines[0][2:]
    elif lines[0].startswith("#"):
        lines[0] = lines[0][1:]

    reader = csv.DictReader(io.StringIO("\n".join(lines)))
    backends = []
    frontend_status = "UNKNOWN"
    backend_summary_status = "UNKNOWN"
    algo = "leastconn"

    for row in reader:
        px = (row.get("pxname") or "").strip()
        sv = (row.get("svname") or "").strip()
        st = (row.get("status") or "").strip()
        if px == "mqtt_tls_frontend" and sv == "FRONTEND":
            frontend_status = st
        elif px == "mqtt_tls_brokers" and sv == "BACKEND":
            backend_summary_status = st
            algo = (row.get("algo") or "leastconn").strip() or "leastconn"
        elif px == "mqtt_tls_brokers" and sv not in ("FRONTEND", "BACKEND", ""):
            backends.append({
                "name": sv,
                "status": "UP" if st.upper().startswith("UP") else "DOWN",
                "raw_status": st,
                "check_status": (row.get("check_status") or "").strip(),
                "scur": int(row.get("scur") or 0),
                "stot": int(row.get("stot") or 0),
                "addr": (row.get("addr") or "").strip(),
            })

    return {
        "status": "UP" if frontend_status == "OPEN" or backend_summary_status == "UP" else "DEGRADED",
        "frontend_status": frontend_status,
        "backend_status": backend_summary_status,
        "algorithm": algo,
        "backends": backends,
    }


def compute_ha_verdict(edge: dict[str, Any], kafka: dict[str, Any], db: dict[str, Any]) -> tuple[str, str]:
    """Compute overall Cloud HA posture from Edge + Kafka + DB status."""
    db_up = db.get("status") == "UP"
    brokers = kafka.get("brokers", [])
    brokers_up = sum(1 for b in brokers if b.get("status") == "UP")
    backends = edge.get("backends", [])
    edge_backends_up = sum(1 for b in backends if b.get("status") == "UP")
    edge_lb_up = edge.get("status") in ("UP", "DEGRADED")

    min_isr_ok = True
    for t_info in kafka.get("topics", []):
        for p in t_info.get("partitions", []):
            if p.get("isr_count", 0) < 2 and t_info.get("replication_factor", 1) >= 2:
                min_isr_ok = False

    if not db_up or brokers_up < 2 or not min_isr_ok:
        return (
            "HA_CRITICAL",
            f"Quorum/DB at risk (Kafka UP={brokers_up}/3, DB={db.get('status')}, Edge UP={edge_backends_up}/{len(backends) or 2})",
        )
    if brokers_up == 3 and edge_lb_up and edge_backends_up >= 2:
        return (
            "HA_HEALTHY",
            "Full Multi-Node Cloud HA Active (VM-1 Edge 2/2 UP + VM-2 Kafka 3/3 ISR + PostgreSQL WORM UP)",
        )
    return (
        "HA_DEGRADED_SURVIVING",
        f"Failover Active — Zero Data Loss (Kafka UP={brokers_up}/3 min.ISR=2 OK, Edge UP={edge_backends_up}/{len(backends) or 2})",
    )


class CloudHealthPoller:
    """Polls HAProxy Edge, Kafka 3-Broker KRaft, and DB health every few seconds."""

    def __init__(
        self,
        portal_db: PortalDatabase,
        kafka_bootstrap: str,
        haproxy_stats_url: str,
        poll_interval_sec: float = 3.0,
        demo_mode: bool = False,
        monitored_topics: tuple[str, ...] = MONITORED_KAFKA_TOPICS,
        on_update: Callable[[dict[str, Any]], None] | None = None,
    ):
        self.portal_db = portal_db
        self.kafka_bootstrap = kafka_bootstrap
        self.haproxy_stats_url = haproxy_stats_url
        self.poll_interval_sec = poll_interval_sec
        self.demo_mode = demo_mode
        self.monitored_topics = monitored_topics
        self.on_update = on_update

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._admin = None
        self._demo_down_brokers: set[int] = set()
        self._demo_down_edge: set[str] = set()

        self._snapshot: dict[str, Any] = {
            "verdict": "INITIALIZING",
            "summary": "Đang khởi tạo kiểm tra sức khỏe cụm Cloud HA...",
            "last_checked_at": utc_now_iso(),
            "stale": False,
            "edge": {
                "status": "UNKNOWN",
                "endpoint": haproxy_stats_url,
                "algorithm": "leastconn",
                "backends": [
                    {"name": "mosquitto-hcm", "status": "UNKNOWN", "check_status": "", "scur": 0, "stot": 0},
                    {"name": "mosquitto-hn", "status": "UNKNOWN", "check_status": "", "scur": 0, "stot": 0},
                ],
            },
            "kafka": {
                "bootstrap": kafka_bootstrap,
                "brokers": [{"id": i, "name": f"iot-kafka-{i}", "status": "UNKNOWN", "host": ""} for i in EXPECTED_BROKER_IDS],
                "topics": [],
                "monitored_allowlist": list(monitored_topics),
            },
            "database": portal_db.check_db_health(),
        }

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self.poll_once()
        self._thread = threading.Thread(target=self._run_loop, name="cloud-health-poller", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=3)

    def get_snapshot(self) -> dict[str, Any]:
        with self._lock:
            return dict(self._snapshot)

    def set_demo_node_state(self, node_name: str, is_up: bool) -> dict[str, Any]:
        """Used only in --demo-mode to simulate broker/edge failover locally."""
        with self._lock:
            if node_name.startswith("iot-kafka-"):
                bid = int(node_name.rsplit("-", 1)[1])
                if is_up:
                    self._demo_down_brokers.discard(bid)
                else:
                    self._demo_down_brokers.add(bid)
            elif node_name in ("mosquitto-hcm", "mosquitto-hn"):
                if is_up:
                    self._demo_down_edge.discard(node_name)
                else:
                    self._demo_down_edge.add(node_name)
        return self.poll_once()

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                snap = self.poll_once()
                if self.on_update:
                    self.on_update(snap)
            except Exception:
                pass
            self._stop_event.wait(self.poll_interval_sec)

    def _poll_haproxy(self) -> dict[str, Any]:
        if self.demo_mode:
            backends = []
            for name in ("mosquitto-hcm", "mosquitto-hn"):
                up = name not in self._demo_down_edge
                backends.append({
                    "name": name,
                    "status": "UP" if up else "DOWN",
                    "raw_status": "UP" if up else "DOWN",
                    "check_status": "L4OK" if up else "L4CON",
                    "scur": 2 if up else 0,
                    "stot": 124 if up else 124,
                    "addr": "demo-edge:8883",
                })
            up_cnt = sum(1 for b in backends if b["status"] == "UP")
            return {
                "status": "UP" if up_cnt > 0 else "DOWN",
                "endpoint": self.haproxy_stats_url or "demo://haproxy:8404/stats;csv",
                "algorithm": "leastconn",
                "backends": backends,
            }

        if not self.haproxy_stats_url:
            return {"status": "UNCONFIGURED", "endpoint": "", "algorithm": "leastconn", "backends": []}

        try:
            req = urllib.request.Request(self.haproxy_stats_url, headers={"User-Agent": "ColdChainPortal/2.0"})
            with urllib.request.urlopen(req, timeout=2.0) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
            parsed = parse_haproxy_csv(raw)
            parsed["endpoint"] = self.haproxy_stats_url
            return parsed
        except Exception as exc:
            return {
                "status": "DOWN",
                "endpoint": self.haproxy_stats_url,
                "algorithm": "leastconn",
                "error": str(exc)[:160],
                "backends": [
                    {"name": "mosquitto-hcm", "status": "UNKNOWN", "check_status": "UNREACHABLE", "scur": 0, "stot": 0},
                    {"name": "mosquitto-hn", "status": "UNKNOWN", "check_status": "UNREACHABLE", "scur": 0, "stot": 0},
                ],
            }

    def _poll_kafka(self) -> dict[str, Any]:
        if self.demo_mode:
            up_ids = [bid for bid in EXPECTED_BROKER_IDS if bid not in self._demo_down_brokers]
            brokers = [
                {
                    "id": bid,
                    "name": f"iot-kafka-{bid}",
                    "status": "UP" if bid in up_ids else "DOWN",
                    "host": f"kafka-{bid}:29092",
                }
                for bid in EXPECTED_BROKER_IDS
            ]
            topics = []
            for tname, pcount in (("iot.temperature", 3), ("iot.device.status", 1), ("iot.temperature.dlq", 1)):
                parts = []
                for pid in range(pcount):
                    leader = up_ids[pid % len(up_ids)] if up_ids else -1
                    parts.append({
                        "partition": pid,
                        "leader": leader,
                        "replicas": [1, 2, 3],
                        "isr": list(up_ids),
                        "isr_count": len(up_ids),
                    })
                topics.append({
                    "topic": tname,
                    "exists": True,
                    "partition_count": pcount,
                    "replication_factor": 3,
                    "min_isr_ok": all(p["isr_count"] >= 2 for p in parts),
                    "partitions": parts,
                })
            return {
                "bootstrap": "demo://kafka-1,kafka-2,kafka-3",
                "brokers": brokers,
                "topics": topics,
                "monitored_allowlist": list(self.monitored_topics),
            }

        if AdminClient is None or not self.kafka_bootstrap:
            return {
                "bootstrap": self.kafka_bootstrap,
                "brokers": [{"id": i, "name": f"iot-kafka-{i}", "status": "DOWN", "host": ""} for i in EXPECTED_BROKER_IDS],
                "topics": [],
                "monitored_allowlist": list(self.monitored_topics),
                "error": "Kafka client unavailable",
            }

        try:
            if self._admin is None:
                self._admin = AdminClient({
                    "bootstrap.servers": self.kafka_bootstrap,
                    "socket.timeout.ms": 2000,
                    "metadata.max.age.ms": 3000,
                })
            meta = self._admin.list_topics(timeout=2.5)
            live_brokers = meta.brokers or {}
            bootstrap_map: dict[int, tuple[str, int]] = {}
            for idx, entry in enumerate(self.kafka_bootstrap.split(","), start=1):
                entry = entry.strip()
                if ":" in entry:
                    h, p_s = entry.rsplit(":", 1)
                    try:
                        bootstrap_map[idx] = (h.strip(), int(p_s))
                    except ValueError:
                        pass

            brokers = []
            for bid in EXPECTED_BROKER_IDS:
                b_obj = live_brokers.get(bid)
                probe_host, probe_port = (b_obj.host, b_obj.port) if b_obj is not None else bootstrap_map.get(bid, ("", 0))
                tcp_ok = False
                if probe_host and probe_port:
                    try:
                        with socket.create_connection((probe_host, probe_port), timeout=1.0):
                            tcp_ok = True
                    except OSError:
                        tcp_ok = False
                is_up = (b_obj is not None) and tcp_ok
                brokers.append({
                    "id": bid,
                    "name": f"iot-kafka-{bid}",
                    "status": "UP" if is_up else "DOWN",
                    "host": f"{probe_host}:{probe_port}" if probe_host else "",
                })

            topics = []
            for tname in self.monitored_topics:
                t_meta = meta.topics.get(tname)
                if t_meta is None or t_meta.error is not None:
                    topics.append({
                        "topic": tname,
                        "exists": False,
                        "partition_count": 0,
                        "replication_factor": 0,
                        "min_isr_ok": True,
                        "partitions": [],
                    })
                    continue
                parts = []
                rf = 0
                for pid, p_meta in sorted(t_meta.partitions.items()):
                    replicas = list(p_meta.replicas or [])
                    isrs = list(p_meta.isrs or [])
                    rf = max(rf, len(replicas))
                    parts.append({
                        "partition": pid,
                        "leader": p_meta.leader,
                        "replicas": replicas,
                        "isr": isrs,
                        "isr_count": len(isrs),
                    })
                topics.append({
                    "topic": tname,
                    "exists": True,
                    "partition_count": len(parts),
                    "replication_factor": rf,
                    "min_isr_ok": all(p["isr_count"] >= 2 for p in parts) if rf >= 2 else True,
                    "partitions": parts,
                })

            return {
                "bootstrap": self.kafka_bootstrap,
                "brokers": brokers,
                "topics": topics,
                "monitored_allowlist": list(self.monitored_topics),
            }
        except Exception as exc:
            self._admin = None
            return {
                "bootstrap": self.kafka_bootstrap,
                "brokers": [{"id": i, "name": f"iot-kafka-{i}", "status": "DOWN", "host": ""} for i in EXPECTED_BROKER_IDS],
                "topics": [],
                "monitored_allowlist": list(self.monitored_topics),
                "error": str(exc)[:180],
            }

    def poll_once(self) -> dict[str, Any]:
        edge = self._poll_haproxy()
        kafka = self._poll_kafka()
        db = self.portal_db.check_db_health()
        verdict, summary = compute_ha_verdict(edge, kafka, db)
        snap = {
            "verdict": verdict,
            "summary": summary,
            "last_checked_at": utc_now_iso(),
            "stale": False,
            "edge": edge,
            "kafka": kafka,
            "database": db,
        }
        with self._lock:
            self._snapshot = snap
        return snap
