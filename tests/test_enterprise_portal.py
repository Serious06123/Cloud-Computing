#!/usr/bin/env python3
"""Comprehensive automated test suite for Enterprise Cold-Chain Operations Portal.

Runs cleanly on SQLite locally AND against real PostgreSQL 16 when TEST_DATABASE_URL is set (CI).
Covers:
  - Authentication (Cookie, Bearer, OAuth2 /api/auth/token, logout revoke, rate limit)
  - Least Privilege & Cross-Site Scope Isolation (403 + non-rolled-back ACCESS_DENIED audit)
  - Strict Separation of Duties (SoD across Operator, QA, Admin)
  - Database-level WORM Immutability (UPDATE/DELETE + TRUNCATE on PG) & SHA-256 Hash Chain concurrency
  - GDP Incident State Machine, Coalescing, USP <1079> MKT, LWT, Maintenance suppression
  - SSE scope filtering, Admin lockout, CSV formula-injection defense, HAProxy CSV parser & Hot Backup
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os
import sys
import tempfile
import unittest

from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.exc import DatabaseError, IntegrityError

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from portal import normalize_site_id
from portal.app import SSEEventBus, create_app
from portal.cloud_health import compute_ha_verdict, parse_haproxy_csv
from portal.database import compute_mkt, sanitize_csv_cell
from portal.ops_runner import parse_ssh_auth_logs


class TestEnterprisePortalHelpers(unittest.TestCase):
    def test_normalize_site_id(self):
        self.assertEqual(normalize_site_id("hcm", "hcm-fridge-01"), "site-hcm")
        self.assertEqual(normalize_site_id("HN", "hn-fridge-01"), "site-hn")
        self.assertEqual(normalize_site_id("", "hn-fridge-01"), "site-hn")
        self.assertEqual(normalize_site_id("site-hcm", "x"), "site-hcm")

    def test_mkt_usp_1079(self):
        self.assertIsNone(compute_mkt([]))
        self.assertAlmostEqual(compute_mkt([4.5, 4.5, 4.5]), 4.5, places=3)
        mkt = compute_mkt([4.0, 9.0])
        self.assertIsNotNone(mkt)
        self.assertGreater(mkt, 6.5)  # Arrhenius non-linear weighting > arithmetic mean 6.5

    def test_csv_formula_injection_defense(self):
        self.assertEqual(sanitize_csv_cell("=SUM(A1:A2)"), "'=SUM(A1:A2)")
        self.assertEqual(sanitize_csv_cell("+cmd|' /C calc'!A0"), "'+cmd|' /C calc'!A0")
        self.assertEqual(sanitize_csv_cell("@malicious"), "'@malicious")
        self.assertEqual(sanitize_csv_cell("-2.5"), "-2.5")
        self.assertEqual(sanitize_csv_cell(4.65), "4.65")

    def test_haproxy_csv_parser_strips_hash_prefix(self):
        sample = (
            "# pxname,svname,scur,stot,status,check_status,addr,algo\n"
            "mqtt_tls_frontend,FRONTEND,2,50,OPEN,,,\n"
            "mqtt_tls_brokers,mosquitto-hcm,1,25,UP,L4OK,172.18.0.3:8883,\n"
            "mqtt_tls_brokers,mosquitto-hn,1,25,DOWN,L4CON,172.18.0.2:8883,\n"
            "mqtt_tls_brokers,BACKEND,2,50,UP,,,leastconn\n"
        )
        parsed = parse_haproxy_csv(sample)
        self.assertEqual(parsed["status"], "UP")
        self.assertEqual(parsed["algorithm"], "leastconn")
        self.assertEqual(len(parsed["backends"]), 2)
        self.assertEqual(parsed["backends"][0]["status"], "UP")
        self.assertEqual(parsed["backends"][1]["status"], "DOWN")

        verdict, _ = compute_ha_verdict(
            parsed,
            {
                "brokers": [
                    {"id": 1, "status": "UP"},
                    {"id": 2, "status": "DOWN"},
                    {"id": 3, "status": "UP"},
                ],
                "topics": [{"topic": "iot.temperature", "replication_factor": 3, "partitions": [{"isr_count": 2}]}],
            },
            {"status": "UP"},
        )
        self.assertEqual(verdict, "HA_DEGRADED_SURVIVING")

    def test_sse_scope_filtering(self):
        sub_hcm = {"user_id": 1, "role": "operator", "site_scope": "site-hcm"}
        sub_qa = {"user_id": 3, "role": "qa", "site_scope": "ALL"}
        self.assertTrue(SSEEventBus._allowed_for_subscriber(sub_hcm, "telemetry", "site-hcm"))
        self.assertFalse(SSEEventBus._allowed_for_subscriber(sub_hcm, "telemetry", "site-hn"))
        self.assertFalse(SSEEventBus._allowed_for_subscriber(sub_hcm, "audit", "site-hcm"))
        self.assertTrue(SSEEventBus._allowed_for_subscriber(sub_qa, "audit", "site-hn"))

    def test_ssh_auth_log_parser(self):
        with tempfile.TemporaryDirectory() as td:
            sample = (
                "2026-12-14T10:00:01+00:00 vm sshd[101]: Invalid user admin from 185.220.101.1 port 51234\n"
                "2026-12-14T10:00:02+00:00 vm sshd[101]: Connection closed by invalid user admin 185.220.101.1 port 51234 [preauth]\n"
                "2026-12-14T10:00:05+00:00 vm sshd[102]: Failed password for root from 45.155.205.8 port 42211 ssh2\n"
                "2026-12-14T10:01:00+00:00 vm sshd[103]: Accepted publickey for serious from 14.161.10.5 port 55112 ssh2\n"
            )
            with open(os.path.join(td, "auth.log"), "w", encoding="utf-8") as f:
                f.write(sample)
            parsed = parse_ssh_auth_logs(td)
            self.assertTrue(parsed["available"])
            self.assertEqual(parsed["total_blocked_attempts"], 3)
            self.assertEqual(parsed["unique_attacker_ips"], 2)
            self.assertEqual(parsed["accepted_publickey_logins"], 1)
            self.assertEqual(parsed["accepted_password_logins"], 0)
            self.assertEqual(parsed["top_ips"][0]["ip"], "185.220.101.1")


class TestEnterprisePortalEndToEnd(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.env_pg_url = os.getenv("TEST_DATABASE_URL", "").strip()
        if self.env_pg_url:
            # Reset schema cleanly for isolated PostgreSQL CI tests
            self.db_url = self.env_pg_url
            tmp_app = create_app(
                database_url=self.db_url,
                backup_dir=os.path.join(self.tmpdir.name, "backups"),
                secret_key="test-secret-key-ci",
                demo_mode=True,
                start_workers=False,
            )
            with tmp_app.state.portal_db.engine.begin() as conn:
                for tbl in ("audit_logs", "telemetry_readings", "incidents", "dlq_events", "devices", "users"):
                    conn.execute(text(f"DROP TABLE IF EXISTS {tbl} CASCADE"))
            tmp_app.state.portal_db.engine.dispose()
        else:
            self.db_url = f"sqlite:///{os.path.join(self.tmpdir.name, 'portal_test.db')}"

        self.app = create_app(
            database_url=self.db_url,
            backup_dir=os.path.join(self.tmpdir.name, "backups"),
            secret_key="test-secret-key-fixed-for-tests",
            demo_mode=True,
            start_workers=False,
        )
        self.client = TestClient(self.app)
        self.db = self.app.state.portal_db
        self.worker = self.app.state.kafka_worker

    def tearDown(self):
        self.client.close()
        self.db.engine.dispose()
        self.tmpdir.cleanup()

    def _bearer(self, username: str, password: str) -> dict[str, str]:
        resp = self.client.post("/api/auth/token", data={"username": username, "password": password})
        self.assertEqual(resp.status_code, 200, f"Login failed for {username}: {resp.text}")
        return {"Authorization": f"Bearer {resp.json()['access_token']}"}

    def test_auth_login_oauth_logout_and_rate_limit(self):
        # Unauthenticated rejected
        self.assertEqual(self.client.get("/api/dashboard").status_code, 401)

        # Cookie login + /api/auth/me
        r = self.client.post("/api/auth/login", json={"username": "qa_officer", "password": "QaGdp@2026!"})
        self.assertEqual(r.status_code, 200)
        tok = r.json()["access_token"]
        self.assertEqual(self.client.get("/api/auth/me", headers={"Authorization": f"Bearer {tok}"}).status_code, 200)

        # Logout revokes JTI immediately
        self.assertEqual(self.client.post("/api/auth/logout", headers={"Authorization": f"Bearer {tok}"}).status_code, 200)
        self.assertEqual(self.client.get("/api/auth/me", headers={"Authorization": f"Bearer {tok}"}).status_code, 401)

        # Brute-force rate limit triggers 429 on 11th failed attempt
        for _ in range(10):
            bad = self.client.post("/api/auth/login", json={"username": "operator_hcm", "password": "wrong-password"})
            self.assertEqual(bad.status_code, 401)
        limited = self.client.post("/api/auth/login", json={"username": "operator_hcm", "password": "wrong-password"})
        self.assertEqual(limited.status_code, 429)

    def test_least_privilege_scope_isolation_and_non_rollback_audit(self):
        hcm_h = self._bearer("operator_hcm", "HcmOps@2026!")
        qa_h = self._bearer("qa_officer", "QaGdp@2026!")
        admin_h = self._bearer("admin_ops", "AdminCloud@2026!")

        # Seed readings in both branches
        self.worker.process_temperature_event({"device_id": "hcm-fridge-01", "site_id": "hcm", "temp": 4.5, "seq": 1}, kafka_offset=101)
        self.worker.process_temperature_event({"device_id": "hn-fridge-01", "site_id": "hn", "temp": 9.8, "seq": 1}, kafka_offset=102)

        # operator_hcm sees ONLY site-hcm devices (zero HN leak)
        dash = self.client.get("/api/dashboard", headers=hcm_h).json()
        dev_ids = {d["device_id"] for d in dash["devices"]}
        self.assertIn("hcm-fridge-01", dev_ids)
        self.assertNotIn("hn-fridge-01", dev_ids)

        # Cross-site telemetry read returns 403
        r_cross_tel = self.client.get("/api/telemetry?device_id=hn-fridge-01", headers=hcm_h)
        self.assertEqual(r_cross_tel.status_code, 403)

        # Cross-site incident ACK returns 403
        hn_inc = self.client.get("/api/incidents?site_id=site-hn", headers=qa_h).json()["incidents"][0]
        r_cross_ack = self.client.post(f"/api/incidents/{hn_inc['id']}/ack", json={"note": "Trying cross-site ack"}, headers=hcm_h)
        self.assertEqual(r_cross_ack.status_code, 403)

        # Verify ACCESS_DENIED was persisted (NOT rolled back by HTTPException 403!)
        audits = self.client.get("/api/audit?limit=50", headers=qa_h).json()["audit_logs"]
        denied_events = [a for a in audits if a["action"] == "ACCESS_DENIED" and a["actor_username"] == "operator_hcm"]
        self.assertGreaterEqual(len(denied_events), 2)

        # Strict SoD checks
        self.assertEqual(self.client.get("/api/audit", headers=hcm_h).status_code, 403)
        self.assertEqual(self.client.get("/api/export/gdp.csv", headers=hcm_h).status_code, 403)
        self.assertEqual(self.client.get("/api/export/gdp.csv", headers=admin_h).status_code, 403)  # Strict SoD: QA only
        self.assertEqual(self.client.post("/api/backup", headers=qa_h).status_code, 403)  # Strict SoD: Admin only
        self.assertEqual(
            self.client.post("/api/devices/hcm-fridge-01/maintenance", json={"enabled": True}, headers=qa_h).status_code,
            403,
        )
        self.assertEqual(
            self.client.post(
                f"/api/incidents/{hn_inc['id']}/qa-resolve",
                json={
                    "decision": "RELEASE",
                    "capa_root_cause": "Admin attempting unauthorized QA release",
                    "capa_action": "Should be rejected by Separation of Duties",
                },
                headers=admin_h,
            ).status_code,
            403,
        )

    def test_gdp_incident_lifecycle_coalescing_and_maintenance_suppression(self):
        hcm_h = self._bearer("operator_hcm", "HcmOps@2026!")
        qa_h = self._bearer("qa_officer", "QaGdp@2026!")
        admin_h = self._bearer("admin_ops", "AdminCloud@2026!")

        # 1. Over-temp excursion opens 1 P1 incident; second spike coalesces into same incident
        self.worker.process_temperature_event({"device_id": "hcm-fridge-01", "temp": 9.2, "seq": 10}, kafka_offset=201)
        self.worker.process_temperature_event({"device_id": "hcm-fridge-01", "temp": 10.4, "seq": 11}, kafka_offset=202)
        incs = self.client.get("/api/incidents?site_id=site-hcm", headers=hcm_h).json()["incidents"]
        self.assertEqual(len(incs), 1)
        inc_id = incs[0]["id"]
        self.assertEqual(incs[0]["status"], "OPEN")
        self.assertEqual(incs[0]["severity"], "P1_CRITICAL")
        self.assertEqual(incs[0]["peak_temp"], 10.4)
        self.assertIsNotNone(incs[0]["mkt_celsius"])

        # 2. QA cannot resolve before Quarantine (409 Conflict)
        r_early_qa = self.client.post(
            f"/api/incidents/{inc_id}/qa-resolve",
            json={
                "decision": "RELEASE",
                "capa_root_cause": "Attempting premature QA close before quarantine",
                "capa_action": "Workflow must enforce QUARANTINED prerequisite",
            },
            headers=qa_h,
        )
        self.assertEqual(r_early_qa.status_code, 409)

        # 3. Operator ACK -> QUARANTINE -> QA RELEASE + CAPA
        self.assertEqual(
            self.client.post(f"/api/incidents/{inc_id}/ack", json={"note": "Checked fridge door"}, headers=hcm_h).status_code,
            200,
        )
        r_q = self.client.post(
            f"/api/incidents/{inc_id}/quarantine",
            json={"quarantine_lot": "LOT-HCM-2026-01", "note": "Moved to backup freezer #2"},
            headers=hcm_h,
        )
        self.assertEqual(r_q.status_code, 200)
        self.assertEqual(r_q.json()["incident"]["status"], "QUARANTINED")

        r_qa = self.client.post(
            f"/api/incidents/{inc_id}/qa-resolve",
            json={
                "decision": "RELEASE",
                "capa_root_cause": "Door left ajar for 4 minutes during restocking",
                "capa_action": "MKT verified within manufacturer stability limit; added door chime",
            },
            headers=qa_h,
        )
        self.assertEqual(r_qa.status_code, 200)
        self.assertEqual(r_qa.json()["incident"]["status"], "CLOSED_RELEASED")

        # 4. Maintenance mode suppresses false P1 incident while still persisting telemetry
        self.assertEqual(
            self.client.post(
                "/api/devices/hcm-fridge-02/maintenance",
                json={"enabled": True, "reason": "Annual calibration", "duration_minutes": 30},
                headers=admin_h,
            ).status_code,
            200,
        )
        res_m = self.worker.process_temperature_event({"device_id": "hcm-fridge-02", "temp": 11.2, "seq": 1}, kafka_offset=301)
        self.assertIsNotNone(res_m)
        self.assertTrue(res_m["in_maintenance"])
        incs_f2 = [i for i in self.client.get("/api/incidents", headers=qa_h).json()["incidents"] if i["device_id"] == "hcm-fridge-02"]
        self.assertEqual(len(incs_f2), 0)

        # Exit maintenance -> normal 4.5C sample does not trigger false THERMAL_DRIFT_RATE
        self.assertEqual(
            self.client.post("/api/devices/hcm-fridge-02/maintenance", json={"enabled": False}, headers=admin_h).status_code,
            200,
        )
        res_after = self.worker.process_temperature_event({"device_id": "hcm-fridge-02", "temp": 4.5, "seq": 2}, kafka_offset=302)
        self.assertEqual(res_after["severity"], "NORMAL")

    def test_worm_triggers_sha256_concurrency_export_backup_and_user_lock(self):
        qa_h = self._bearer("qa_officer", "QaGdp@2026!")
        admin_h = self._bearer("admin_ops", "AdminCloud@2026!")
        hn_h = self._bearer("operator_hn", "HnOps@2026!")

        # 1. DELETE /api/audit blocked even for Admin + TAMPER_ATTEMPT_BLOCKED recorded
        self.assertEqual(self.client.delete("/api/audit", headers=admin_h).status_code, 403)

        # 2. Direct DB UPDATE/DELETE blocked by WORM triggers (and TRUNCATE on PostgreSQL)
        self.worker.process_temperature_event({"device_id": "hcm-fridge-01", "temp": 4.6, "seq": 1}, kafka_offset=401)
        with self.assertRaises((IntegrityError, DatabaseError)):
            with self.db.engine.begin() as conn:
                conn.execute(text("UPDATE audit_logs SET action = 'HACKED' WHERE chain_seq = 1"))
        with self.assertRaises((IntegrityError, DatabaseError)):
            with self.db.engine.begin() as conn:
                conn.execute(text("DELETE FROM audit_logs WHERE chain_seq = 1"))
        with self.assertRaises((IntegrityError, DatabaseError)):
            with self.db.engine.begin() as conn:
                conn.execute(text("DELETE FROM telemetry_readings"))
        if self.db.is_postgres:
            with self.assertRaises(DatabaseError):
                with self.db.engine.begin() as conn:
                    conn.execute(text("TRUNCATE TABLE audit_logs"))

        # 3. Concurrent audit appends never fork the SHA-256 hash chain
        def _append_worker(i: int):
            self.db.record_security_audit(
                actor_username=f"thread_{i}",
                actor_role="system",
                action="CONCURRENT_TEST",
                target_id=str(i),
                ip_address="127.0.0.1",
            )

        with ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(_append_worker, range(12)))

        verify = self.client.get("/api/audit/verify", headers=qa_h).json()
        self.assertTrue(verify["valid"], f"Audit chain broken: {verify}")
        self.assertGreaterEqual(verify["checked_records"], 14)

        # 4. GDP CSV export (QA) + Hot Backup snapshot (Admin) + Path traversal blocked
        csv_resp = self.client.get("/api/export/gdp.csv", headers=qa_h)
        self.assertEqual(csv_resp.status_code, 200)
        self.assertTrue(csv_resp.content.startswith(b"\xef\xbb\xbf"))

        bkp_resp = self.client.post("/api/backup", headers=admin_h)
        self.assertEqual(bkp_resp.status_code, 200)
        fname = bkp_resp.json()["backup"]["filename"]
        dl = self.client.get(f"/api/backups/{fname}", headers=admin_h)
        self.assertEqual(dl.status_code, 200)
        raw_content = gzip.decompress(dl.content)
        self.assertGreater(len(raw_content), 20)
        self.assertIn(self.client.get("/api/backups/..%2Fportal.db", headers=admin_h).status_code, (400, 404))

        # 5. Admin locks operator_hn -> existing token immediately rejected (401)
        users = self.client.get("/api/users", headers=admin_h).json()["users"]
        hn_user = next(u for u in users if u["username"] == "operator_hn")
        admin_user = next(u for u in users if u["username"] == "admin_ops")
        self.assertEqual(self.client.post(f"/api/users/{admin_user['id']}/toggle", headers=admin_h).status_code, 400)
        self.assertEqual(self.client.post(f"/api/users/{hn_user['id']}/toggle", headers=admin_h).status_code, 200)
        self.assertEqual(self.client.get("/api/dashboard", headers=hn_h).status_code, 401)

    def test_ops_soc_admin_only_rbac_and_strict_allowlist(self):
        hcm_h = self._bearer("operator_hcm", "HcmOps@2026!")
        qa_h = self._bearer("qa_officer", "QaGdp@2026!")
        admin_h = self._bearer("admin_ops", "AdminCloud@2026!")

        # Operator & QA strictly blocked (403) from SOC SSH logs, script runner & live sensor feed
        self.assertEqual(self.client.get("/api/ops/ssh-bots", headers=hcm_h).status_code, 403)
        self.assertEqual(self.client.get("/api/ops/ssh-bots", headers=qa_h).status_code, 403)
        self.assertEqual(self.client.post("/api/ops/run", json={"script": "unit_tests"}, headers=qa_h).status_code, 403)
        self.assertEqual(self.client.post("/api/ops/live-feed/start", headers=hcm_h).status_code, 403)
        self.assertEqual(self.client.post("/api/ops/live-feed/stop", headers=qa_h).status_code, 403)

        # Admin allowed to inspect Ops status (including live_feed), SSH bots & run allowlisted unit_tests
        r_st = self.client.get("/api/ops/status", headers=admin_h)
        self.assertEqual(r_st.status_code, 200)
        self.assertIn("live_feed", r_st.json())
        self.assertEqual(self.client.post("/api/ops/live-feed/stop", headers=admin_h).status_code, 200)
        r_ssh = self.client.get("/api/ops/ssh-bots", headers=admin_h)
        self.assertEqual(r_ssh.status_code, 200)
        r_ut = self.client.post("/api/ops/run", json={"script": "unit_tests"}, headers=admin_h)
        self.assertEqual(r_ut.status_code, 200)
        self.assertEqual(r_ut.json()["exit_code"], 0)

        # Arbitrary / non-allowlisted command rejected by Pydantic validation (422)
        r_bad = self.client.post("/api/ops/run", json={"script": "rm -rf /"}, headers=admin_h)
        self.assertEqual(r_bad.status_code, 422)

    def test_admin_iam_create_update_user_and_least_privilege_guard(self):
        hcm_h = self._bearer("operator_hcm", "HcmOps@2026!")
        admin_h = self._bearer("admin_ops", "AdminCloud@2026!")

        # Non-admin blocked (403)
        self.assertEqual(
            self.client.post(
                "/api/users",
                json={"username": "new_op", "display_name": "New Op", "password": "StrongPass@2026!", "role": "operator", "site_scope": "site-hcm"},
                headers=hcm_h,
            ).status_code,
            403,
        )

        # Operator with site_scope=ALL rejected (400 Least Privilege)
        self.assertEqual(
            self.client.post(
                "/api/users",
                json={"username": "bad_op", "display_name": "Bad Op", "password": "StrongPass@2026!", "role": "operator", "site_scope": "ALL"},
                headers=admin_h,
            ).status_code,
            400,
        )

        # Create valid operator_hcm_02 (201) + duplicate rejected (409)
        r_create = self.client.post(
            "/api/users",
            json={"username": "operator_hcm_02", "display_name": "Thủ kho ca đêm HCM", "password": "NightShift@2026!", "role": "operator", "site_scope": "site-hcm"},
            headers=admin_h,
        )
        self.assertEqual(r_create.status_code, 201)
        new_uid = r_create.json()["user"]["id"]
        self.assertEqual(
            self.client.post(
                "/api/users",
                json={"username": "operator_hcm_02", "display_name": "Dup", "password": "NightShift@2026!", "role": "operator", "site_scope": "site-hcm"},
                headers=admin_h,
            ).status_code,
            409,
        )

        # New user logs in immediately and is strictly isolated to site-hcm
        new_h = self._bearer("operator_hcm_02", "NightShift@2026!")
        self.assertEqual(self.client.get("/api/telemetry?device_id=hn-fridge-01", headers=new_h).status_code, 403)

        # Admin upgrades role to qa + resets password -> login with new password works
        r_upd = self.client.patch(
            f"/api/users/{new_uid}",
            json={"role": "qa", "site_scope": "ALL", "new_password": "QaUpgraded@2026!"},
            headers=admin_h,
        )
        self.assertEqual(r_upd.status_code, 200)
        self.assertEqual(r_upd.json()["user"]["role"], "qa")
        self.assertEqual(r_upd.json()["user"]["site_scope"], "ALL")
        qa_new_h = self._bearer("operator_hcm_02", "QaUpgraded@2026!")
        self.assertEqual(self.client.get("/api/telemetry?device_id=hn-fridge-01", headers=qa_new_h).status_code, 200)


if __name__ == "__main__":
    unittest.main(verbosity=2)
