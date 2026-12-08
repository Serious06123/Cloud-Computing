#!/usr/bin/env python3
"""
Unit tests tu dong (chay trong GitHub Actions CI va cuc bo) cho:
  - Kiem dinh du lieu Poison Pill -> Dead Letter Queue (validate_temperature_payload)
  - Bo phat hien bat thuong nhiet do bang Toan thong ke (ColdChainAnomalyDetector)
  - Logic phan tich cau hinh da broker MQTT va topic da chi nhanh (bridge.py)
"""

import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from anomaly_detector import (
    ColdChainAnomalyDetector,
    extract_topic_meta,
    parse_mqtt_brokers,
    validate_temperature_payload,
)


class TestPayloadValidationDLQ(unittest.TestCase):
    def test_valid_coldchain_payload(self):
        raw = json.dumps({"device_id": "hcm-fridge-01", "temp": 4.6, "seq": 1}).encode("utf-8")
        ok, obj, err = validate_temperature_payload(raw)
        self.assertTrue(ok)
        self.assertIsNone(err)
        self.assertEqual(obj["temp"], 4.6)

    def test_invalid_json_routes_to_dlq(self):
        ok, obj, err = validate_temperature_payload(b"{broken_json")
        self.assertFalse(ok)
        self.assertIsNone(obj)
        self.assertTrue(err.startswith("invalid_json"))

    def test_missing_temp_field_routes_to_dlq(self):
        raw = json.dumps({"device_id": "hcm-fridge-01"}).encode("utf-8")
        ok, _, err = validate_temperature_payload(raw)
        self.assertFalse(ok)
        self.assertEqual(err, "missing_field:temp")

    def test_wrong_type_or_bool_routes_to_dlq(self):
        for bad in ("NaN", True, None, [4.5]):
            raw = json.dumps({"device_id": "hcm-fridge-01", "temp": bad}).encode("utf-8")
            ok, _, err = validate_temperature_payload(raw)
            self.assertFalse(ok)
            self.assertTrue(err.startswith("invalid_temp_type"))

    def test_out_of_physical_bounds_routes_to_dlq(self):
        for bad_temp in (-999.0, 999.5):
            raw = json.dumps({"device_id": "hcm-fridge-01", "temp": bad_temp}).encode("utf-8")
            ok, _, err = validate_temperature_payload(raw)
            self.assertFalse(ok)
            self.assertTrue(err.startswith("out_of_physical_bounds"))


class TestColdChainMathAnomalyDetector(unittest.TestCase):
    def test_early_warning_before_gdp_breach(self):
        det = ColdChainAnomalyDetector(min_temp=2.0, max_temp=8.0, window_size=10, z_threshold=3.0, roc_threshold=0.6)
        # 10 baseline normal readings around 4.5C
        for t in [4.5, 4.4, 4.6, 4.5, 4.5, 4.4, 4.6, 4.5, 4.5, 4.5]:
            res = det.evaluate("hcm-fridge-01", t)
            self.assertEqual(res["severity"], "NORMAL")

        # Refrigerant leak starts: jumps to 5.4C (still < 8.0C GDP limit, but Z-Score > 3 & dT = +0.9C!)
        early = det.evaluate("hcm-fridge-01", 5.4)
        self.assertEqual(early["severity"], "WARNING")
        self.assertIn("Z_SCORE_ANOMALY", early["reasons"])
        self.assertIn("THERMAL_DRIFT_RATE", early["reasons"])
        self.assertGreater(early["z_score"], 3.0)

        # Continues rising past 8.0C -> CRITICAL GDP breach
        breach = det.evaluate("hcm-fridge-01", 8.6)
        self.assertEqual(breach["severity"], "CRITICAL")
        self.assertIn("HIGH_TEMP_BREACH", breach["reasons"])

    def test_low_temp_freeze_breach(self):
        det = ColdChainAnomalyDetector(min_temp=2.0, max_temp=8.0)
        res = det.evaluate("hn-fridge-02", 1.2)
        self.assertEqual(res["severity"], "CRITICAL")
        self.assertIn("LOW_TEMP_BREACH", res["reasons"])


class TestMultiBrokerBridgeHelpers(unittest.TestCase):
    def test_parse_multi_brokers(self):
        parsed = parse_mqtt_brokers("site-hcm=10.0.1.10:1883,site-hn=10.0.1.10:1884", "localhost", 1883)
        self.assertEqual(parsed, [("site-hcm", "10.0.1.10", 1883), ("site-hn", "10.0.1.10", 1884)])

    def test_extract_topic_meta_both_formats(self):
        self.assertEqual(extract_topic_meta("iot/sensors/hcm-fridge-01/temp", "site-hcm"), ("site-hcm", "hcm-fridge-01", "temp"))
        self.assertEqual(extract_topic_meta("iot/site-hn/sensors/hn-fridge-02/status", "fallback"), ("site-hn", "hn-fridge-02", "status"))
        self.assertIsNone(extract_topic_meta("invalid/topic"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
