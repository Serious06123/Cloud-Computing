# IoT Cold-Chain Data Pipeline & Enterprise Operations Portal (MQTT TLSv1.3 + Apache Kafka 3-Broker KRaft + PostgreSQL 16 WORM trên Microsoft Azure)

Đồ án môn **Điện toán Đám mây (COMP 1313 — Học kỳ 1, Năm học 2026–2027)**, Khoa CNTT, Trường Đại học Sư phạm TP.HCM.
- **Sinh viên:** Phang Anh Kỳ (`49.01.104.079` — Lớp `49.01.CNTTA`)
- **Đề tài số 34:** *Tìm hiểu và triển khai luồng dữ liệu IoT kết hợp MQTT và Apache Kafka (Demo giám sát nhiệt độ chuỗi lạnh đa chi nhánh trên Microsoft Azure)*
- **Giảng viên hướng dẫn:** ThS. Âu Bửu Long

---

## Kiến trúc 2 VM trên Microsoft Azure (`Japan East`, 9 Containers)

1. **VM-1 Edge (`vm-edge-mqtt` — `74.176.209.42`, `docker-compose.edge.yml`, 3 containers):**
   - `iot-mosquitto-hcm` (`:1883 -> 8883`), `iot-mosquitto-hn` (`:1884 -> 8883`): **MQTTS TLSv1.3 + SHA512 Auth + Per-Device ACL** (cấm ẩn danh, cấm plaintext, cô lập từng tủ vaccine).
   - `iot-haproxy-mqtt` (`:1880`, `:8883`, `:8404/stats`): TCP Layer-4 **TLS Passthrough** Load Balancer (`leastconn` + `tcp-check`).
2. **VM-2 Core (`vm-iot-mqtt-kafka` — `40.81.201.84`, `docker-compose.ha.yml`, 6 containers):**
   - `iot-kafka-1`, `iot-kafka-2`, `iot-kafka-3`: Cụm **Apache Kafka 3.9.0 KRaft HA** (`RF=3, min.ISR=2`, 3 topics vận hành: `iot.temperature`, `iot.device.status`, `iot.temperature.dlq`; cổng `9092–9094` đóng kín trên Azure NSG).
   - `iot-kafka-ui` (`:8080`): Quan sát cụm Kafka 3 node, Topics, Partitions & Consumer Groups.
   - `iot-postgres` (`postgres:16-alpine`, cổng `5432` chỉ mở nội bộ Docker): Lưu trữ bền vững với **PL/pgSQL WORM Triggers** chặn `UPDATE`/`DELETE`/`TRUNCATE` trên `audit_logs` & `telemetry_readings`.
   - `iot-enterprise-portal` (`:8090`, Multi-Stage **FastAPI + React Vite/Tailwind + Swagger `/docs`**):
     - **Live Dashboard & Cloud HA Status** (biểu đồ nhiệt độ realtime SSE + vùng GDP `2.0–8.0°C` + trạng thái sống/chết 5 node Edge/Core + PostgreSQL WORM).
     - **RBAC Least Privilege + Site Scope Isolation + Separation of Duties** (`operator_hcm`, `operator_hn`, `qa_officer`, `admin_ops`, PBKDF2-SHA256 `200,000` vòng, HMAC-SHA256 JWT + JTI revocation, 0 mật khẩu plaintext trong Frontend bundle).
     - **GDP Incident / Quarantine / QA Release-Reject + CAPA** kèm công thức **MKT USP `<1079>`** và **Maintenance Mode**.
     - **SHA-256 Tamper-Evident Audit Hash Chain** (`pg_advisory_xact_lock`), **Export GDP CSV/JSON** (QA) và **Hot `pg_dump` v17 Backup** (Admin).
     - **Admin Cloud Ops & SOC Console:** Giám sát trực tiếp bot brute-force SSH từ `/var/log/auth.log*` (`:ro`, non-root group `adm`), điều khiển `bridge.py`, bắn kịch bản MQTTS TLSv1.3 thật và chạy 1-click `EXP-9` / Kafka Offsets / Unit Tests.

---

## Khởi chạy nhanh

### 1. Chạy Kiểm thử tự động (20/20 Unit & API Tests)
```bash
pip install -r requirements.txt
python -m unittest discover -s tests -v
```

### 2. Chạy Offline Demo Mode cục bộ (không cần Azure VM)
```bash
cd portal_ui && npm ci && npm run build && cd ..
python enterprise_portal.py --demo-mode --port 8090
# Mở http://localhost:8090 và Swagger http://localhost:8090/docs
```

### 3. Triển khai Production 2 VM Azure
```bash
# VM-1 Edge:
cd mosquitto && bash generate_certs_and_auth.sh && cd ..
docker compose -f docker-compose.edge.yml up -d

# VM-2 Core (tạo .env từ .env.example trước, chmod 600 .env):
docker compose -f docker-compose.ha.yml up -d --build
```

### 4. Kiểm chứng CI/CD GitHub Actions (5/5 Jobs)
Mỗi commit đẩy lên `main` tự động chạy 5 job trong [.github/workflows/ci.yml](.github/workflows/ci.yml):
1. `Python Syntax & Unit Tests` (20/20 tests trên SQLite WAL + WORM)
2. `PostgreSQL 16 WORM Triggers, Advisory Lock & RBAC Integration`
3. `React (Vite + Tailwind) Production Build`
4. `Validate Docker Compose (4 manifests) & Multi-Stage Build + Smoke Test`
5. `Terraform IaC Format & Syntax Check`
