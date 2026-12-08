#!/usr/bin/env python3
"""
Kafka Consumer tieu thu luong du lieu nhiet do va trang thai thiet bi.
Ho tro 3 che do:
  - alert   : Phat hien bat thuong bang Toan thong ke (Nguong cung + Rolling Z-Score + Rate-of-Change) & LWT OFFLINE
  - storage : Ghi lich su vao tep JSONL (telemetry_storage.jsonl) kem Manual Offset Commit
  - dlq     : Giam sat hang doi loi Dead Letter Queue (iot.temperature.dlq)
"""

import argparse
import json
import os
import signal
import time
from confluent_kafka import Consumer, KafkaError

from anomaly_detector import ColdChainAnomalyDetector

running = True


def handle_signal(signum, frame):
    global running
    print("\n[CONSUMER] Dang dung Consumer an toan...")
    running = False


def main():
    parser = argparse.ArgumentParser(description="Kafka Consumer xu ly luong nhiet do IoT")
    parser.add_argument("--kafka-broker", default="localhost:9092", help="Kafka Bootstrap Servers")
    parser.add_argument("--group", default="alert-service-group", help="Ten Consumer Group")
    parser.add_argument("--mode", choices=["alert", "storage", "dlq"], default="alert", help="Che do xu ly")
    parser.add_argument("--profile", choices=["industrial", "coldchain"], default="industrial", help="Bo nguong kiem tra")
    parser.add_argument("--threshold", type=float, default=80.0, help="Nguong qua nhiet cho che do industrial (°C)")
    parser.add_argument("--min-temp", type=float, default=2.0, help="Nguong thap GDP cho che do coldchain (°C)")
    parser.add_argument("--max-temp", type=float, default=8.0, help="Nguong cao GDP cho che do coldchain (°C)")
    parser.add_argument("--topics", nargs="+", default=None, help="Danh sach Topic can doc")
    parser.add_argument("--from-beginning", action="store_true", help="Doc tu Offset 0 neu la Consumer Group moi")
    parser.add_argument("--output-file", default="telemetry_storage.jsonl", help="File luu tru khi chay che do storage")
    parser.add_argument("--slow-ms", type=float, default=0.0, help="Gia lap do tre xu ly (ms) de quan sat Consumer Lag")
    args = parser.parse_args()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    if args.topics:
        topics = args.topics
    elif args.mode == "dlq":
        topics = ["iot.temperature.dlq"]
    else:
        topics = ["iot.temperature", "iot.device.status"]

    if args.profile == "coldchain":
        detector = ColdChainAnomalyDetector(min_temp=args.min_temp, max_temp=args.max_temp, roc_threshold=0.6)
    else:
        detector = ColdChainAnomalyDetector(min_temp=-50.0, max_temp=args.threshold, roc_threshold=10.0)

    offset_reset = "earliest" if args.from_beginning else "latest"

    consumer = Consumer({
        "bootstrap.servers": args.kafka_broker,
        "group.id": args.group,
        "auto.offset.reset": offset_reset,
        "enable.auto.commit": False,
    })

    def on_assign(c, partitions):
        assigned = [f"{p.topic}[P{p.partition}]" for p in partitions]
        print(f"\n>>> [REBALANCE - ASSIGNED] Group='{args.group}' (PID={os.getpid()}) duoc giao: {', '.join(assigned)}\n")

    def on_revoke(c, partitions):
        revoked = [f"{p.topic}[P{p.partition}]" for p in partitions]
        print(f"\n<<< [REBALANCE - REVOKED]  Group='{args.group}' (PID={os.getpid()}) thu hoi: {', '.join(revoked)}\n")

    consumer.subscribe(topics, on_assign=on_assign, on_revoke=on_revoke)

    print("=========================================================================")
    print(f" KAFKA CONSUMER | Mode={args.mode.upper()} | Profile={args.profile} | Group={args.group} | PID={os.getpid()}")
    print(f" Topics={topics} | auto.offset.reset={offset_reset}")
    print("=========================================================================")

    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"[CONSUMER ERROR] {msg.error()}")
                continue

            if args.slow_ms > 0:
                time.sleep(args.slow_ms / 1000.0)

            topic = msg.topic()
            partition = msg.partition()
            offset = msg.offset()
            raw_val = msg.value().decode("utf-8", errors="replace")

            try:
                data = json.loads(raw_val)
            except json.JSONDecodeError:
                print(f"[RAW] {topic}[P{partition}@{offset}]: {raw_val}")
                consumer.commit(message=msg, asynchronous=False)
                continue

            if args.mode == "dlq" or topic.endswith(".dlq"):
                print(
                    f"[DLQ MONITOR] Site={data.get('site_id','?')} | Dev={data.get('device_id','?')} "
                    f"| Reason={data.get('error_reason','?')} | Raw={data.get('raw_payload','')[:60]} | P{partition}@{offset}"
                )
                consumer.commit(message=msg, asynchronous=False)
                continue

            now = time.time()
            latency_ms = round((now - data.get("ts", now)) * 1000, 1)
            site_id = data.get("site_id", "default")

            if topic == "iot.device.status":
                status = data.get("status", "UNKNOWN")
                dev = data.get("device_id", "?")
                if status == "OFFLINE":
                    print(f"[LWT CANH BAO MAT KET NOI][{site_id}] {dev} DA NGUNG HOAT DONG! ({data.get('reason')}) | P{partition}@{offset}")
                else:
                    print(f"[TRANG THAI THIET BI][{site_id}] {dev} -> {status} | P{partition}@{offset}")
            else:
                dev = data.get("device_id", "?")
                seq = data.get("seq", 0)
                temp = data.get("temp", 0.0)

                if args.mode == "alert":
                    res = detector.evaluate(dev, temp, data.get("ts"))
                    z_str = f"z={res['z_score']:+.2f}" if res["z_score"] is not None else "z=init"
                    d_str = f"dT={res['delta_temp']:+.2f}" if res["delta_temp"] is not None else "dT=0"
                    if res["severity"] == "CRITICAL":
                        print(
                            f"[CANH BAO NGHIEM TRONG][{site_id}] {dev} | Seq={seq:03d} | Temp={temp:5.2f}°C "
                            f"| {','.join(res['reasons'])} ({z_str}, {d_str}) | P{partition}@{offset} | Latency={latency_ms}ms"
                        )
                    elif res["severity"] == "WARNING":
                        print(
                            f"[CANH BAO SOM TOAN HOC][{site_id}] {dev} | Seq={seq:03d} | Temp={temp:5.2f}°C "
                            f"| {','.join(res['reasons'])} ({z_str}, {d_str}) | P{partition}@{offset} | Latency={latency_ms}ms"
                        )
                    else:
                        print(
                            f"[BINH THUONG][{site_id}]          {dev} | Seq={seq:03d} | Temp={temp:5.2f}°C "
                            f"({z_str}) | P{partition}@{offset} | Latency={latency_ms}ms"
                        )
                else:
                    with open(args.output_file, "a", encoding="utf-8") as f:
                        record = {"partition": partition, "offset": offset, "latency_ms": latency_ms, **data}
                        f.write(json.dumps(record, ensure_ascii=False) + "\n")
                    print(f"[DA LUU DB][{site_id}] {dev} | Seq={seq:03d} | Temp={temp:5.2f}°C | P{partition}@{offset} | Latency={latency_ms}ms -> {args.output_file}")

            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()
        print("[CONSUMER] Da dong ket noi Kafka.")


if __name__ == "__main__":
    main()
