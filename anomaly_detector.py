#!/usr/bin/env python3
"""
Module kiem dinh du lieu (DLQ Validation) & Phat hien bat thuong nhiet do bang Toan thong ke.
Khong lam dung AI cho 1 bien nhiet do don gian — su dung 3 lop kiem tra minh bach, do tre < 1 ms:
  1. Kiem dinh nguong cung vat ly / chuan GDP kho lanh duoc pham (mac dinh 2.0°C - 8.0°C).
  2. Thong ke truot Rolling Z-Score tren cua so W mau gan nhat cua tung cam bien: z = (T - mu) / sigma.
  3. Toc do bien thien nhiet do (Rate-of-Change, delta_T) phat hien som ro khi lanh truoc khi cham nguong do.
"""

from collections import deque
import json
import math
import statistics


def validate_temperature_payload(raw_bytes, min_valid=-60.0, max_valid=150.0):
    """
    Kiem tra tinh hop le cua goi tin nhiet do truoc khi day vao Kafka topic chinh.
    Tra ve (is_valid: bool, payload_dict_or_None, error_reason_or_None).
    Cac goi loi (Poison Pill) se duoc Bridge dinh tuyen sang Dead Letter Queue (iot.temperature.dlq).
    """
    if not raw_bytes:
        return False, None, "empty_payload"
    try:
        text = raw_bytes.decode("utf-8") if isinstance(raw_bytes, (bytes, bytearray)) else str(raw_bytes)
        obj = json.loads(text)
    except Exception as exc:
        return False, None, f"invalid_json:{type(exc).__name__}"

    if not isinstance(obj, dict):
        return False, None, "payload_not_json_object"

    if "temp" not in obj:
        return False, None, "missing_field:temp"

    temp = obj["temp"]
    if isinstance(temp, bool) or not isinstance(temp, (int, float)):
        return False, None, f"invalid_temp_type:{type(temp).__name__}"

    if math.isnan(temp) or math.isinf(temp):
        return False, None, "non_finite_temp"

    if temp < min_valid or temp > max_valid:
        return False, None, f"out_of_physical_bounds:{temp}"

    return True, obj, None


class ColdChainAnomalyDetector:
    """
    Bo phat hien bat thuong thoi gian thuc theo tung device_id bang Toan hoc & Thong ke.
    """

    def __init__(
        self,
        min_temp=2.0,
        max_temp=8.0,
        window_size=15,
        z_threshold=3.0,
        roc_threshold=0.6,
        min_std=0.15,
        min_samples=5,
    ):
        self.min_temp = float(min_temp)
        self.max_temp = float(max_temp)
        self.window_size = int(window_size)
        self.z_threshold = float(z_threshold)
        self.roc_threshold = float(roc_threshold)
        self.min_std = float(min_std)
        self.min_samples = int(min_samples)

        self._history = {}       # device_id -> deque[float] (cac mau nen truoc do)
        self._last_sample = {}   # device_id -> (temp, ts)

    def evaluate(self, device_id, temp, ts=None):
        """
        Danh gia 1 mau nhiet do moi va tra ve ket qua chi tiet:
          - severity: "CRITICAL" (vi pham nguong cung), "WARNING" (canh bao som Z-score / Drift), "NORMAL"
          - reasons : danh sach ma ly do (vd: ["HIGH_TEMP_BREACH"], ["Z_SCORE_ANOMALY", "THERMAL_DRIFT"])
          - mean, std, z_score, delta_temp
        """
        hist = self._history.setdefault(device_id, deque(maxlen=self.window_size))
        last = self._last_sample.get(device_id)

        reasons = []
        mean_val = None
        std_val = None
        z_score = None
        delta_temp = None

        # 1. Kiem tra nguong cung (GDP 2.0°C - 8.0°C hoac nguong cong nghiep)
        breached = False
        if temp > self.max_temp:
            reasons.append("HIGH_TEMP_BREACH")
            breached = True
        elif temp < self.min_temp:
            reasons.append("LOW_TEMP_BREACH")
            breached = True

        # 2. Tinh Rolling Z-Score dua tren cua so mau nen truoc do (tranh tu lam nhieu cua so)
        if len(hist) >= self.min_samples:
            mean_val = statistics.mean(hist)
            std_val = statistics.pstdev(hist)
            effective_std = max(std_val, self.min_std)
            z_score = (temp - mean_val) / effective_std
            if abs(z_score) >= self.z_threshold:
                reasons.append("Z_SCORE_ANOMALY")

        # 3. Tinh toc do bien thien (Rate-of-Change / Thermal Drift)
        if last is not None:
            prev_temp, _prev_ts = last
            delta_temp = temp - prev_temp
            if abs(delta_temp) >= self.roc_threshold:
                reasons.append("THERMAL_DRIFT_RATE")

        # Cap nhat lich su: chi dua cac mau chua vi pham cung (hoac giai doan khoi dong) vao cua so nen
        # de giu duong co so on dinh khi nhiet do bat dau tang dot ngot
        if not breached and "Z_SCORE_ANOMALY" not in reasons:
            hist.append(float(temp))
        elif len(hist) < self.min_samples:
            hist.append(float(temp))

        self._last_sample[device_id] = (float(temp), ts)

        if breached:
            severity = "CRITICAL"
        elif reasons:
            severity = "WARNING"
        else:
            severity = "NORMAL"

        return {
            "device_id": device_id,
            "temp": round(float(temp), 3),
            "severity": severity,
            "reasons": reasons,
            "mean": round(mean_val, 3) if mean_val is not None else None,
            "std": round(std_val, 3) if std_val is not None else None,
            "z_score": round(z_score, 3) if z_score is not None else None,
            "delta_temp": round(delta_temp, 3) if delta_temp is not None else None,
        }


def parse_mqtt_brokers(brokers_str, default_host="localhost", default_port=1883):
    """
    Phan tich chuoi --mqtt-brokers dang 'site-hcm=10.0.1.10:1883,site-hn=10.0.1.10:1884'.
    Neu khong truyen, dung 1 broker mac dinh tu default_host va default_port.
    """
    if not brokers_str:
        return [("site-default", default_host, int(default_port))]

    result = []
    for idx, raw_item in enumerate(brokers_str.split(","), start=1):
        item = raw_item.strip()
        if not item:
            continue
        if "=" in item:
            site_id, addr = item.split("=", 1)
        else:
            site_id, addr = f"site-{idx}", item
        if ":" in addr:
            host, port_s = addr.rsplit(":", 1)
            port = int(port_s)
        else:
            host, port = addr, 1883
        result.append((site_id.strip(), host.strip(), port))
    return result or [("site-default", default_host, int(default_port))]


def extract_topic_meta(topic, fallback_site="site-default"):
    """
    Ho tro 2 chuan MQTT topic:
      - iot/sensors/<device_id>/<temp|status>
      - iot/<site_id>/sensors/<device_id>/<temp|status>
    Tra ve (site_id, device_id, msg_type) hoac None neu khong khop.
    """
    parts = topic.split("/")
    if len(parts) == 4 and parts[0] == "iot" and parts[1] == "sensors":
        return fallback_site, parts[2], parts[3]
    if len(parts) == 5 and parts[0] == "iot" and parts[2] == "sensors":
        return parts[1], parts[3], parts[4]
    return None
