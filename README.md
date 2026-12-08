# Demo Luồng Dữ Liệu IoT: MQTT (Mosquitto) + Bridge + Apache Kafka (KRaft)

## 1. Khởi động hạ tầng Docker
```bash
docker compose up -d
docker compose ps
```

Truy cập **Kafka UI** trên trình duyệt tại: `http://localhost:8080` (hoặc `http://<IP_may_ao>:8080`).

## 2. Cài đặt thư viện Python

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 3. Giao diện Web điều khiển toàn bộ bài học (Khuyên dùng)

Thay vì mở 4–5 terminal thủ công, chạy 1 lệnh duy nhất:

```bash
python3 web_lab.py
```

Sau đó mở trình duyệt truy cập `http://localhost:8090` (hoặc `http://<IP_may_ao>:8090`, nhớ mở cổng `sudo ufw allow 8090/tcp` nếu bật UFW) để:
- Chuyển/quay lại bất kỳ bước nào trong 4 thí nghiệm.
- Bấm **Dừng lại**, **Tiếp tục**, **Reset sạch** hoặc bật/tắt từng thành phần riêng lẻ.
- Thử tắt/bật Partition Key, bơm quá nhiệt `86.5°C`, giả lập sập Storage để đọc bù Offset, và rút điện Sensor (`kill -9`) để quan sát LWT trực tiếp.

## 4. Hoặc chạy thủ công từng Terminal (4 thí nghiệm kiểm chứng)

### Thí nghiệm 1: Luồng đa cảm biến & Partition Key

* Terminal 1 (Bridge): `python3 bridge.py`
* Terminal 2 (3 cảm biến): `python3 sensor.py --sensors sensor-01 sensor-02 sensor-03`
* Quan sát log `[KAFKA OK]` thấy mỗi cảm biến rơi cố định vào 1 Partition.
* Thử dừng Bridge và chạy lại `python3 bridge.py --no-key` để thấy cảm biến bị rải ngẫu nhiên qua các Partition.

### Thí nghiệm 2: Đa Consumer Group & Cảnh báo quá nhiệt

* Terminal 3 (Nhóm cảnh báo): `python3 consumer.py --group alert-service-group --mode alert --from-beginning`
* Terminal 4 (Nhóm lưu trữ): `python3 consumer.py --group db-writer-group --mode storage --from-beginning`
* Terminal 2 (Bơm quá nhiệt cho sensor-03):
`python3 sensor.py --sensors sensor-01 sensor-02 sensor-03 --spike-sensor sensor-03 --spike-temp 86.5`

### Thí nghiệm 3: Chịu lỗi (Fault Tolerance) & Đọc bù (Replay Offset)

* Nhấn `Ctrl+C` tắt Terminal 4 (`db-writer-group`) trong 20 giây khi cảm biến vẫn chạy.
* Bật lại: `python3 consumer.py --group db-writer-group --mode storage`
* Quan sát hệ thống tự kéo lại toàn bộ các bản tin bị lỡ đúng thứ tự `Seq` và `Offset`.

### Thí nghiệm 4: Chia tải (Rebalance) & Phát hiện mất điện đột ngột (LWT)

* Mở thêm một Terminal chạy cùng group: `python3 consumer.py --group alert-service-group --mode alert` để xem log `[REBALANCE - ASSIGNED]` tự chia 3 Partition cho 2 tiến trình.
* Lấy `PID` in ở đầu Terminal 2 (`sensor.py`) rồi gõ `kill -9 <PID>` -> sau ~15 giây Mosquitto sẽ tự kích hoạt bản tin **LWT OFFLINE** đi qua Bridge sang Kafka và hiện cảnh báo đỏ trên Consumer.
