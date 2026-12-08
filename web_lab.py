#!/usr/bin/env python3
"""
Web Control & Learning Lab cho he thong IoT MQTT -> Bridge -> Apache Kafka.
Cho phep dieu khien toan bo 4 thi nghiem qua trinh duyet:
  - Chay / Dung lai (Pause) / Tiep tuc (Resume) / Quay lai bat ky buoc nao
  - Bat/tat tung thanh phan (Sensor, Bridge Key/No-Key, Alert #1/#2, Storage)
  - Gia lap qua nhiet (--spike-sensor) va rut dien dot ngot (kill -9 -> LWT)
  - Theo doi truc quan phan phoi Partition, Rebalance, Offset Replay va Log thoi gian thuc
"""

import argparse
from collections import defaultdict, deque
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from urllib.parse import parse_qs, urlparse

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
UI_FILE = os.path.join(BASE_DIR, "web_ui", "index.html")
LEARN_FILE = os.path.join(BASE_DIR, "kien_thuc_mqtt_kafka.html")
STORAGE_FILE = os.path.join(BASE_DIR, "telemetry_storage.jsonl")

STEPS_META = {
    1: {
        "id": 1,
        "title": "Bước 1: Đa cảm biến & Partition Key",
        "short": "Partition Key",
        "goal": "Quan sát cách Partition Key (device_id) giữ dữ liệu của mỗi cảm biến đi vào cố định 1 Partition, so với chế độ --no-key khiến tin bị rải ngẫu nhiên qua P0/P1/P2.",
        "watch": [
            "Nhìn bảng Partition P0 / P1 / P2: khi Key BẬT, mỗi sensor chỉ xuất hiện ở đúng 1 cột.",
            "Bấm nút 'Thử tắt Key (--no-key)' rồi xem cột Partition của cùng 1 sensor nhảy loạn xạ sang cả 3 cột.",
            "Bấm 'Bật lại Key (device_id)' trước khi sang Bước 2.",
        ],
    },
    2: {
        "id": 2,
        "title": "Bước 2: Đa Consumer Group & Quá nhiệt",
        "short": "Đa Group & Alert",
        "goal": "Minh họa 2 Consumer Group độc lập (alert-service-group và db-writer-group) cùng đọc 100% luồng dữ liệu song song mà không tranh tin của nhau.",
        "watch": [
            "Cả Alert #1 và Storage cùng tăng bộ đếm bản tin độc lập.",
            "Bấm 'Bơm quá nhiệt 86.5°C (sensor-03)' để thấy Alert #1 báo đỏ [CANH BAO QUA NHIET] trong khi Storage vẫn lưu bình thường.",
        ],
    },
    3: {
        "id": 3,
        "title": "Bước 3: Chịu lỗi & Đọc bù Offset (Replay)",
        "short": "Fault Tolerance",
        "goal": "Kiểm chứng độ bền của Kafka: khi dịch vụ Storage tạm dừng (sập), Kafka vẫn giữ dữ liệu; khi bật lại, Storage tự đọc bù đủ 100% bản tin bị lỡ đúng thứ tự Seq & Offset.",
        "watch": [
            "Bấm 'Tắt tạm Storage (giả lập sập)' và chờ ~10-20 giây trong khi Sensor + Bridge vẫn chạy.",
            "Bấm 'Bật lại Storage (đọc bù Offset)' và xem log Storage xả dồn toàn bộ các Seq bị lỡ nối tiếp Offset cũ.",
            "Có thể mở Kafka UI (:8080) mục Consumers để thấy Consumer Lag tăng lên rồi tụt về 0.",
        ],
    },
    4: {
        "id": 4,
        "title": "Bước 4: Rebalance & Mất điện đột ngột (LWT)",
        "short": "Rebalance & LWT",
        "goal": "Thử 2 cơ chế quan trọng: (1) Tự động chia tải Partition khi thêm Consumer cùng group (Rebalance), (2) Phát hiện cảm biến rút điện đột ngột qua MQTT Last Will & Testament (LWT).",
        "watch": [
            "Bấm 'Thêm Alert Consumer #2' để thấy cả Alert #1 và #2 in log [REBALANCE - ASSIGNED] chia nhau 3 Partition.",
            "Bấm 'Rút điện Sensor (kill -9)' rồi quan sát đồng hồ đếm ~15 giây (1.5 × keepalive=10s) để bắt bản tin LWT OFFLINE.",
        ],
    },
}

RE_KAFKA_OK = re.compile(
    r"\[KAFKA OK\] Topic=(\S+)\s+\|\s+Key=(\S+)\s+-> Partition=(\d+) \| Offset=(\d+)"
)
RE_SENSOR_SEND = re.compile(
    r"\[SEND\] (\S+) \| Seq=(\d+) \| Temp=\s*([\d.]+)°C"
)
RE_REBALANCE_ASSIGN = re.compile(
    r"\[REBALANCE - ASSIGNED\].*duoc giao:\s*(.+)$"
)
RE_REBALANCE_REVOKE = re.compile(
    r"\[REBALANCE - REVOKED\]"
)
RE_LWT_ALERT = re.compile(
    r"\[LWT CANH BAO MAT KET NOI\] (\S+)"
)
RE_STORAGE_SAVE = re.compile(
    r"\[DA LUU DB\] (\S+) \| Seq=(\d+) \| Temp=\s*([\d.]+)°C \| P(\d+)@(\d+) \| Latency=([\d.]+)ms"
)
RE_ALERT_HOT = re.compile(
    r"\[CANH BAO QUA NHIET\] (\S+) \| Seq=(\d+) \| Temp=\s*([\d.]+)°C"
)
RE_ALERT_OK = re.compile(
    r"\[BINH THUONG\]\s+(\S+) \| Seq=(\d+) \| Temp=\s*([\d.]+)°C"
)


class LabController:
    """Quan ly vong doi tien trinh, buoc hoc tap va thong ke thoi gian thuc."""

    def __init__(self):
        self.lock = threading.RLock()
        self.procs = {}  # role -> {"proc": Popen, "cmd": [...], "started_at": float, "intentional_stop": bool}
        self.logs = deque(maxlen=800)
        self.next_log_id = 1

        # Trang thai quy trinh hoc
        self.current_step = 1
        self.status = "idle"  # idle | running | paused
        self.config = {
            "no_key": False,
            "sensors": ["sensor-01", "sensor-02", "sensor-03"],
            "spike_sensor": None,
            "spike_temp": 86.5,
            "keepalive": 10,
            "interval": 2.0,
            "from_beginning": False,
        }
        # Snapshot cac role dang chay truoc khi bam Dung lai (Pause)
        self.paused_roles = []
        self.lwt_killed_at = None
        self._services_cache = {"mosquitto": False, "kafka": False, "kafka_ui": False}
        self._services_checked_at = 0.0

        self._init_metrics()
        self._append_log("system", "Web Lab Controller đã sẵn sàng. Hãy chọn Bước 1 hoặc bấm 'Bắt đầu / Tiếp tục'.")

    def _init_metrics(self):
        self.metrics = {
            "bridge_count": 0,
            "alert_count": 0,
            "storage_count": 0,
            "last_latency_ms": None,
            "partitions": {
                "sensor-01": {"0": 0, "1": 0, "2": 0, "last": None},
                "sensor-02": {"0": 0, "1": 0, "2": 0, "last": None},
                "sensor-03": {"0": 0, "1": 0, "2": 0, "last": None},
                "NONE": {"0": 0, "1": 0, "2": 0, "last": None},
            },
            "sensors": {
                "sensor-01": {"seq": 0, "temp": None, "status": "IDLE", "overheat": False, "ts": None},
                "sensor-02": {"seq": 0, "temp": None, "status": "IDLE", "overheat": False, "ts": None},
                "sensor-03": {"seq": 0, "temp": None, "status": "IDLE", "overheat": False, "ts": None},
            },
            "rebalance": {
                "alert1": [],
                "alert2": [],
            },
            "lwt_events": [],
        }

    def _append_log(self, role, text):
        with self.lock:
            entry = {
                "id": self.next_log_id,
                "ts": time.strftime("%H:%M:%S"),
                "role": role,
                "text": text,
            }
            self.next_log_id += 1
            self.logs.append(entry)
            self._parse_metrics(role, text)

    def _parse_metrics(self, role, text):
        if role == "bridge":
            m = RE_KAFKA_OK.search(text)
            if m:
                topic, key_str, part, _offset = m.groups()
                self.metrics["bridge_count"] += 1
                if topic == "iot.temperature":
                    bucket = self.metrics["partitions"].setdefault(
                        key_str, {"0": 0, "1": 0, "2": 0, "last": None}
                    )
                    bucket[part] = bucket.get(part, 0) + 1
                    bucket["last"] = int(part)

        elif role == "sensor":
            m = RE_SENSOR_SEND.search(text)
            if m:
                dev, seq, temp = m.groups()
                s = self.metrics["sensors"].setdefault(
                    dev, {"seq": 0, "temp": None, "status": "ONLINE", "overheat": False, "ts": None}
                )
                temp_val = float(temp)
                s["seq"] = int(seq)
                s["temp"] = temp_val
                s["overheat"] = temp_val > 80.0
                s["status"] = "ONLINE"
                s["ts"] = time.strftime("%H:%M:%S")
                self.lwt_killed_at = None

        elif role in ("alert1", "alert2"):
            m_assign = RE_REBALANCE_ASSIGN.search(text)
            if m_assign:
                parts = [p.strip() for p in m_assign.group(1).split(",") if p.strip()]
                self.metrics["rebalance"][role] = parts
            elif RE_REBALANCE_REVOKE.search(text):
                self.metrics["rebalance"][role] = []
            elif RE_LWT_ALERT.search(text):
                dev = RE_LWT_ALERT.search(text).group(1)
                if dev in self.metrics["sensors"]:
                    self.metrics["sensors"][dev]["status"] = "OFFLINE (LWT!)"
                self.metrics["lwt_events"].append({"ts": time.strftime("%H:%M:%S"), "device": dev})
                self.metrics["lwt_events"] = self.metrics["lwt_events"][-10:]
                self.lwt_killed_at = None
            elif "-> OFFLINE_GRACEFUL" in text or "-> ONLINE" in text:
                parts = text.split("->")
                if len(parts) == 2:
                    left = parts[0].strip().split()[-1]
                    st = parts[1].strip().split("|")[0].strip()
                    if left in self.metrics["sensors"] and self.metrics["sensors"][left]["status"] != "OFFLINE (LWT!)":
                        self.metrics["sensors"][left]["status"] = st
            elif RE_ALERT_HOT.search(text) or RE_ALERT_OK.search(text):
                self.metrics["alert_count"] += 1

        elif role == "storage":
            m = RE_STORAGE_SAVE.search(text)
            if m:
                self.metrics["storage_count"] += 1
                self.metrics["last_latency_ms"] = float(m.group(6))

    def _build_cmd(self, role):
        py = sys.executable
        if role == "bridge":
            cmd = [py, "-u", os.path.join(BASE_DIR, "bridge.py")]
            if self.config["no_key"]:
                cmd.append("--no-key")
            return cmd

        if role == "sensor":
            cmd = [
                py, "-u", os.path.join(BASE_DIR, "sensor.py"),
                "--sensors", *self.config["sensors"],
                "--keepalive", str(self.config["keepalive"]),
                "--interval", str(self.config["interval"]),
            ]
            if self.config["spike_sensor"]:
                cmd.extend(["--spike-sensor", self.config["spike_sensor"]])
                cmd.extend(["--spike-temp", str(self.config["spike_temp"])])
            return cmd

        if role in ("alert1", "alert2"):
            cmd = [
                py, "-u", os.path.join(BASE_DIR, "consumer.py"),
                "--group", "alert-service-group",
                "--mode", "alert",
            ]
            if self.config["from_beginning"] and role == "alert1":
                cmd.append("--from-beginning")
            return cmd

        if role == "storage":
            cmd = [
                py, "-u", os.path.join(BASE_DIR, "consumer.py"),
                "--group", "db-writer-group",
                "--mode", "storage",
            ]
            if self.config["from_beginning"]:
                cmd.append("--from-beginning")
            return cmd

        raise ValueError(f"Unknown role: {role}")

    def _is_running(self, role):
        info = self.procs.get(role)
        return info is not None and info["proc"].poll() is None

    def _reader_thread(self, role, proc_info):
        proc = proc_info["proc"]
        try:
            for line in iter(proc.stdout.readline, ""):
                cleaned = line.rstrip("\r\n")
                if cleaned:
                    self._append_log(role, cleaned)
        except Exception as e:
            self._append_log("system", f"[{role}] Lỗi đọc luồng log: {e}")
        finally:
            code = proc.poll()
            with self.lock:
                if role in ("alert1", "alert2") and not self._is_running(role):
                    self.metrics["rebalance"][role] = []
                if self.procs.get(role) is proc_info:
                    del self.procs[role]
                    if not proc_info.get("intentional_stop"):
                        self._append_log("system", f"[{role}] Tiến trình đã kết thúc (exit={code}).")
                    if not self.procs and self.status == "running":
                        self.status = "idle"

    def start_role(self, role):
        with self.lock:
            if self._is_running(role):
                return {"started": False, "reason": "already_running"}
            cmd = self._build_cmd(role)
            env = os.environ.copy()
            env["PYTHONUNBUFFERED"] = "1"
            env["PYTHONIOENCODING"] = "utf-8"

            creationflags = 0
            if os.name == "nt":
                creationflags = subprocess.CREATE_NEW_PROCESS_GROUP

            proc = subprocess.Popen(
                cmd,
                cwd=BASE_DIR,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                env=env,
                creationflags=creationflags,
            )
            info = {
                "proc": proc,
                "cmd": " ".join(os.path.basename(c) if i == 1 else c for i, c in enumerate(cmd)),
                "pid": proc.pid,
                "started_at": time.time(),
                "intentional_stop": False,
            }
            self.procs[role] = info
            self._append_log("system", f"▶ Khởi chạy {role} (PID={proc.pid})")
            t = threading.Thread(target=self._reader_thread, args=(role, info), daemon=True)
            t.start()
            return {"started": True, "pid": proc.pid}

    def stop_role(self, role, force_kill=False):
        with self.lock:
            info = self.procs.get(role)
            if not info or info["proc"].poll() is not None:
                self.procs.pop(role, None)
                return {"stopped": False, "reason": "not_running"}

            proc = info["proc"]
            info["intentional_stop"] = True

            if force_kill:
                self._append_log("system", f"⚡ Cưỡng bức ngắt {role} (kill -9 / PID={proc.pid}) để mô phỏng mất điện!")
                proc.kill()
                if role == "sensor":
                    self.lwt_killed_at = time.time()
            else:
                self._append_log("system", f"⏹ Đang dừng an toàn {role} (PID={proc.pid})...")
                try:
                    if os.name == "nt":
                        proc.terminate()
                    else:
                        proc.send_signal(signal.SIGINT)
                except Exception:
                    proc.terminate()

        # Cho tien trinh dung ben ngoai lock de khong chan HTTP poll
        try:
            proc.wait(timeout=4)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=2)

        with self.lock:
            if role in ("alert1", "alert2"):
                self.metrics["rebalance"][role] = []
            if role == "sensor" and not force_kill:
                for dev in self.config["sensors"]:
                    if dev in self.metrics["sensors"]:
                        self.metrics["sensors"][dev]["status"] = "OFFLINE_GRACEFUL"
        return {"stopped": True, "force_kill": force_kill}

    def restart_role(self, role):
        self.stop_role(role, force_kill=False)
        return self.start_role(role)

    def _desired_roles_for_step(self, step):
        if step == 1:
            return ["bridge", "sensor"]
        if step == 2:
            return ["bridge", "sensor", "alert1", "storage"]
        if step == 3:
            return ["bridge", "sensor", "alert1", "storage"]
        if step == 4:
            return ["bridge", "sensor", "alert1", "alert2"]
        return []

    def _apply_step_defaults(self, step):
        if step == 1:
            self.config["no_key"] = False
            self.config["spike_sensor"] = None
            self.config["from_beginning"] = False
        elif step == 2:
            self.config["no_key"] = False
            self.config["from_beginning"] = True
        elif step == 3:
            self.config["no_key"] = False
            self.config["spike_sensor"] = None
            self.config["from_beginning"] = False
        elif step == 4:
            self.config["no_key"] = False
            self.config["spike_sensor"] = None
            self.config["from_beginning"] = False

    def go_to_step(self, step, auto_start=True):
        if step not in STEPS_META:
            raise ValueError("Bước không hợp lệ (chỉ hỗ trợ 1..4)")

        with self.lock:
            prev_step = self.current_step
            self.current_step = step
            self.lwt_killed_at = None
            self._apply_step_defaults(step)
            desired = self._desired_roles_for_step(step)
            self._append_log("system", f"🧭 Chuyển từ Bước {prev_step} ➔ Bước {step}: {STEPS_META[step]['title']}")

        # Dung nhung role khong thuoc buoc moi
        for role in list(self.procs.keys()):
            if role not in desired:
                self.stop_role(role, force_kill=False)

        # Khoi dong lai bridge/sensor neu cau hinh thay doi (vd tu --no-key hoac --spike)
        if auto_start:
            if "bridge" in desired and self._is_running("bridge"):
                self.restart_role("bridge")
            if "sensor" in desired and self._is_running("sensor"):
                self.restart_role("sensor")

            for role in desired:
                if not self._is_running(role):
                    self.start_role(role)
                    if role == "bridge":
                        time.sleep(0.8)

            with self.lock:
                self.status = "running"
                self.paused_roles = []
        else:
            with self.lock:
                self.status = "paused" if any(self._is_running(r) for r in desired) else "idle"
                self.paused_roles = list(desired)
        return self.get_state()

    def pause_workflow(self):
        with self.lock:
            running_roles = [r for r in ("sensor", "bridge", "alert1", "alert2", "storage") if self._is_running(r)]
            if not running_roles:
                self.status = "paused"
                if not self.paused_roles:
                    self.paused_roles = self._desired_roles_for_step(self.current_step)
                self._append_log("system", "⏸ Quy trình đang ở trạng thái Tạm dừng.")
                return self.get_state()

            self.paused_roles = list(running_roles)
            self._append_log("system", f"⏸ Tạm dừng quy trình ở Bước {self.current_step} (đã lưu: {', '.join(running_roles)}).")

        # Dung sensor truoc de tranh Phat sinh du lieu trong luc dung
        for role in running_roles:
            self.stop_role(role, force_kill=False)

        with self.lock:
            self.status = "paused"
        return self.get_state()

    def resume_workflow(self):
        with self.lock:
            roles = list(self.paused_roles) if self.paused_roles else self._desired_roles_for_step(self.current_step)
            self._append_log("system", f"▶ Tiếp tục quy trình tại Bước {self.current_step} ({', '.join(roles)}).")

        # Dam bao bridge chay truoc sensor
        ordered = [r for r in ("bridge", "alert1", "alert2", "storage", "sensor") if r in roles]
        for role in ordered:
            if not self._is_running(role):
                self.start_role(role)
                if role == "bridge":
                    time.sleep(0.8)

        with self.lock:
            self.status = "running"
            self.paused_roles = []
        return self.get_state()

    def reset_all(self, clear_storage=True):
        for role in list(self.procs.keys()):
            self.stop_role(role, force_kill=False)
        with self.lock:
            self.status = "idle"
            self.paused_roles = []
            self.lwt_killed_at = None
            self.config["no_key"] = False
            self.config["spike_sensor"] = None
            self._init_metrics()
            if clear_storage and os.path.exists(STORAGE_FILE):
                try:
                    os.remove(STORAGE_FILE)
                except OSError:
                    pass
            self._append_log("system", "🔄 Đã dừng toàn bộ tiến trình và dọn sạch bộ đếm / telemetry_storage.jsonl.")
        return self.get_state()

    def set_partition_key_mode(self, no_key: bool):
        with self.lock:
            self.config["no_key"] = bool(no_key)
            # Reset dem partition de nhin ro su khac biet ngay lap tuc
            for dev in list(self.metrics["partitions"].keys()):
                self.metrics["partitions"][dev] = {"0": 0, "1": 0, "2": 0, "last": None}
            mode_txt = "TẮT (--no-key, rải ngẫu nhiên)" if no_key else "BẬT (key=device_id, cố định Partition)"
            self._append_log("system", f"🔑 Chuyển chế độ Bridge Partition Key -> {mode_txt}")
        if self._is_running("bridge") or self.status == "running":
            self.restart_role("bridge")
        return self.get_state()

    def set_spike(self, enabled: bool, sensor_id="sensor-03", temp=86.5):
        with self.lock:
            self.config["spike_sensor"] = sensor_id if enabled else None
            self.config["spike_temp"] = float(temp)
            msg = f"🔥 Bật bơm quá nhiệt {temp}°C cho {sensor_id}" if enabled else "❄️ Trả nhiệt độ cảm biến về bình thường (~30°C)"
            self._append_log("system", msg)
        if self._is_running("sensor") or self.status == "running":
            self.restart_role("sensor")
        return self.get_state()

    def get_state(self, since_log_id=0):
        with self.lock:
            procs_state = {}
            for role in ("bridge", "sensor", "alert1", "alert2", "storage"):
                info = self.procs.get(role)
                alive = info is not None and info["proc"].poll() is None
                procs_state[role] = {
                    "running": alive,
                    "pid": info["pid"] if alive else None,
                    "uptime_s": round(time.time() - info["started_at"], 1) if alive else 0,
                }

            lwt_wait = None
            if self.lwt_killed_at is not None:
                lwt_wait = round(time.time() - self.lwt_killed_at, 1)

            logs_delta = [entry for entry in self.logs if entry["id"] > since_log_id]
            storage_lines = 0
            if os.path.exists(STORAGE_FILE):
                try:
                    with open(STORAGE_FILE, "r", encoding="utf-8") as f:
                        storage_lines = sum(1 for _ in f)
                except OSError:
                    pass

            now_ts = time.time()
            if now_ts - self._services_checked_at > 3.0:
                self._services_checked_at = now_ts
                self._services_cache = {
                    "mosquitto": self._check_port(1883),
                    "kafka": self._check_port(9092),
                    "kafka_ui": self._check_port(8080),
                }

            return {
                "current_step": self.current_step,
                "step_meta": STEPS_META[self.current_step],
                "all_steps": [STEPS_META[i] for i in (1, 2, 3, 4)],
                "status": self.status,
                "paused_roles": list(self.paused_roles),
                "config": dict(self.config),
                "processes": procs_state,
                "services": dict(self._services_cache),
                "metrics": self.metrics,
                "lwt_elapsed_s": lwt_wait,
                "storage_file_lines": storage_lines,
                "logs": logs_delta,
                "last_log_id": self.next_log_id - 1,
            }

    @staticmethod
    def _check_port(port):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.15):
                return True
        except OSError:
            return False


LAB = LabController()


class LabHTTPHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        # Giam nhieu console server
        return

    def _send_json(self, data, status=HTTPStatus.OK):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        raw = self.rfile.read(length).decode("utf-8")
        return json.loads(raw) if raw.strip() else {}

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path in ("/", "/index.html"):
            if not os.path.exists(UI_FILE):
                self.send_error(HTTPStatus.NOT_FOUND, "Missing web_ui/index.html")
                return
            with open(UI_FILE, "rb") as f:
                content = f.read()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)
            return

        if parsed.path in ("/learn", "/kien_thuc_mqtt_kafka.html"):
            if not os.path.exists(LEARN_FILE):
                self.send_error(HTTPStatus.NOT_FOUND, "Missing kien_thuc_mqtt_kafka.html")
                return
            with open(LEARN_FILE, "rb") as f:
                content = f.read()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)
            return

        if parsed.path == "/api/state":
            qs = parse_qs(parsed.query)
            since = int(qs.get("since", ["0"])[0])
            self._send_json(LAB.get_state(since_log_id=since))
            return

        if parsed.path == "/api/storage":
            lines = []
            if os.path.exists(STORAGE_FILE):
                with open(STORAGE_FILE, "r", encoding="utf-8") as f:
                    lines = [line.strip() for line in f if line.strip()][-30:]
            self._send_json({"lines": lines})
            return

        self.send_error(HTTPStatus.NOT_FOUND, "Not found")

    def do_POST(self):
        parsed = urlparse(self.path)
        try:
            payload = self._read_json()

            if parsed.path == "/api/step":
                step = int(payload.get("step", 1))
                auto_start = bool(payload.get("auto_start", True))
                self._send_json(LAB.go_to_step(step, auto_start=auto_start))
                return

            if parsed.path == "/api/pause":
                self._send_json(LAB.pause_workflow())
                return

            if parsed.path == "/api/resume":
                self._send_json(LAB.resume_workflow())
                return

            if parsed.path == "/api/reset":
                clear_storage = bool(payload.get("clear_storage", True))
                self._send_json(LAB.reset_all(clear_storage=clear_storage))
                return

            if parsed.path == "/api/component":
                role = payload.get("role")
                action = payload.get("action")
                if role not in ("bridge", "sensor", "alert1", "alert2", "storage"):
                    self._send_json({"error": "Invalid role"}, status=HTTPStatus.BAD_REQUEST)
                    return
                if action == "start":
                    LAB.start_role(role)
                elif action == "stop":
                    LAB.stop_role(role, force_kill=False)
                elif action == "kill":
                    LAB.stop_role(role, force_kill=True)
                elif action == "restart":
                    LAB.restart_role(role)
                else:
                    self._send_json({"error": "Invalid action"}, status=HTTPStatus.BAD_REQUEST)
                    return
                self._send_json(LAB.get_state())
                return

            if parsed.path == "/api/config/key":
                no_key = bool(payload.get("no_key", False))
                self._send_json(LAB.set_partition_key_mode(no_key))
                return

            if parsed.path == "/api/config/spike":
                enabled = bool(payload.get("enabled", False))
                sensor_id = payload.get("sensor_id", "sensor-03")
                temp = float(payload.get("temp", 86.5))
                self._send_json(LAB.set_spike(enabled, sensor_id=sensor_id, temp=temp))
                return

            self.send_error(HTTPStatus.NOT_FOUND, "Unknown endpoint")
        except Exception as e:
            self._send_json({"error": str(e)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)


def main():
    parser = argparse.ArgumentParser(description="Web Control & Learning Lab cho IoT MQTT-Kafka")
    parser.add_argument("--host", default="0.0.0.0", help="Dia chi bind (mac dinh: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8090, help="Cong Web Lab (mac dinh: 8090)")
    args = parser.parse_args()

    server = ThreadingHTTPServer((args.host, args.port), LabHTTPHandler)

    def shutdown_handler(signum, frame):
        print("\n[WEB LAB] Đang tắt toàn bộ tiến trình con và đóng server...")
        LAB.reset_all(clear_storage=False)
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    print("=================================================================")
    print(f" IoT MQTT-Kafka Interactive Learning Lab đang chạy tại:")
    print(f"   http://localhost:{args.port}  (hoặc http://<IP_may_ao>:{args.port})")
    print(" Nhấn Ctrl+C để dừng toàn bộ.")
    print("=================================================================")

    try:
        server.serve_forever()
    finally:
        LAB.reset_all(clear_storage=False)
        server.server_close()


if __name__ == "__main__":
    main()
