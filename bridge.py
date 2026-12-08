#!/usr/bin/env python3
"""
Ung dung cau noi MQTT-to-Kafka Bridge (ho tro Da Broker MQTT, Kafka 3-Broker HA va Dead Letter Queue).
Vai tro:
  1. Tu dong tao Kafka Topics (iot.temperature, iot.device.status, iot.temperature.dlq)
     voi Replication Factor thich ung theo so broker thuc te (RF=3, min.ISR=2 khi chay cum 3 node).
  2. Dang ky (Subscribe) song song tu 1 hoac nhieu MQTT Broker (vd: site-hcm:1883, site-hn:1884)
     voi Persistent Session (clean_session=False, QoS 1).
  3. Kiem dinh goi tin (validate_temperature_payload): goi loi/Poison Pill chuyen sang DLQ de khong sap luong.
  4. Lam giau du lieu (site_id, bridge_ts), gan Partition Key = device_id (hoac --no-key) va day vao Kafka.
"""

import argparse
import json
import signal
import ssl
import time
import paho.mqtt.client as mqtt
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from anomaly_detector import extract_topic_meta, parse_mqtt_brokers, validate_temperature_payload

running = True


def handle_signal(signum, frame):
    global running
    print("\n[BRIDGE] Dang dung cau noi va xa not bo dem Kafka (flush)...")
    running = False


def ensure_kafka_topics(bootstrap_servers, temp_topic, status_topic, dlq_topic, num_partitions, req_rf=0):
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    meta = admin.list_topics(timeout=10)
    existing = meta.topics
    broker_count = max(1, len(meta.brokers))
    rf = min(req_rf, broker_count) if req_rf > 0 else min(3, broker_count)
    topic_cfg = {"min.insync.replicas": "2"} if rf >= 3 else {}

    to_create = []
    if temp_topic not in existing:
        to_create.append(NewTopic(temp_topic, num_partitions=num_partitions, replication_factor=rf, config=topic_cfg))
    if status_topic not in existing:
        to_create.append(NewTopic(status_topic, num_partitions=1, replication_factor=rf, config=topic_cfg))
    if dlq_topic and dlq_topic not in existing:
        to_create.append(NewTopic(dlq_topic, num_partitions=1, replication_factor=rf, config=topic_cfg))

    if to_create:
        futures = admin.create_topics(to_create)
        for topic, fut in futures.items():
            try:
                fut.result()
                print(f"[KAFKA ADMIN] Da tao moi Topic '{topic}' (Brokers={broker_count}, RF={rf})")
            except Exception as e:
                print(f"[KAFKA ADMIN] Thong bao khi tao Topic '{topic}': {e}")
    else:
        p_count = len(existing[temp_topic].partitions)
        print(f"[KAFKA ADMIN] Topic '{temp_topic}' da san sang ({p_count} Partitions, Brokers={broker_count}).")


def main():
    parser = argparse.ArgumentParser(description="MQTT-to-Kafka Bridge (Multi-Broker + HA + DLQ)")
    parser.add_argument("--mqtt-host", default="localhost", help="Dia chi Mosquitto Broker (che do 1 broker)")
    parser.add_argument("--mqtt-port", type=int, default=1883, help="Cong Mosquitto (che do 1 broker)")
    parser.add_argument(
        "--mqtt-brokers",
        default="",
        help="Danh sach nhieu MQTT broker: 'site-hcm=10.0.0.5:1883,site-hn=10.0.0.5:1884'",
    )
    parser.add_argument("--kafka-broker", default="localhost:9092", help="Kafka Bootstrap Servers (co the nhieu node phan tach bang dau phay)")
    parser.add_argument("--temp-topic", default="iot.temperature", help="Ten Kafka Topic du lieu nhiet do")
    parser.add_argument("--status-topic", default="iot.device.status", help="Ten Kafka Topic trang thai/LWT")
    parser.add_argument("--dlq-topic", default="iot.temperature.dlq", help="Ten Kafka Topic Dead Letter Queue cho goi tin loi")
    parser.add_argument("--partitions", type=int, default=3, help="So Partition cho Topic nhiet do (mac dinh: 3)")
    parser.add_argument("--replication-factor", type=int, default=0, help="Replication Factor (0 = tu dong theo so broker, toi da 3)")
    parser.add_argument("--no-key", action="store_true", help="Tat Partition Key (dung de thi nghiem so sanh mat thu tu)")
    parser.add_argument("--mqtt-user", default="", help="Tai khoan xac thuc MQTT (vd: bridge-core)")
    parser.add_argument("--mqtt-pass", default="", help="Mat khau xac thuc MQTT")
    parser.add_argument("--mqtt-tls", action="store_true", help="Bat ma hoa MQTTS (TLS 1.2/1.3)")
    parser.add_argument("--mqtt-cafile", default="", help="Duong dan chung chi CA (ca.crt) khi bat TLS")
    args = parser.parse_args()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    brokers = parse_mqtt_brokers(args.mqtt_brokers, args.mqtt_host, args.mqtt_port)
    ensure_kafka_topics(
        args.kafka_broker,
        args.temp_topic,
        args.status_topic,
        args.dlq_topic,
        args.partitions,
        req_rf=args.replication_factor,
    )

    producer = Producer({
        "bootstrap.servers": args.kafka_broker,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 10,
        "retries": 10,
    })

    def delivery_report(err, msg):
        if err is not None:
            print(f"[KAFKA ERROR] Ghi that bai: {err}")
        else:
            key_str = msg.key().decode("utf-8") if msg.key() else "NONE"
            print(
                f"[KAFKA OK] Topic={msg.topic():20s} | Key={key_str:14s} "
                f"-> Partition={msg.partition()} | Offset={msg.offset()}"
            )

    mqtt_clients = []
    for site_id, m_host, m_port in brokers:
        def make_callbacks(s_id, h, p):
            def on_connect(client, userdata, flags, reason_code, properties):
                if reason_code == 0:
                    print(f"[BRIDGE][{s_id}] Da ket noi Mosquitto ({h}:{p})")
                    client.subscribe([
                        ("iot/sensors/+/temp", 1),
                        ("iot/sensors/+/status", 1),
                        ("iot/+/sensors/+/temp", 1),
                        ("iot/+/sensors/+/status", 1),
                    ])
                    key_mode = "TAT (key=None)" if args.no_key else "BAT (key=device_id)"
                    print(f"[BRIDGE][{s_id}] Lang nghe wildcard + DLQ={args.dlq_topic} | Partition Key: {key_mode}")
                else:
                    print(f"[BRIDGE][{s_id}] Loi ket noi Mosquitto: {reason_code}")

            def on_message(client, userdata, msg):
                parsed = extract_topic_meta(msg.topic, fallback_site=s_id)
                if not parsed:
                    return
                site_name, device_id, msg_type = parsed
                kafka_key = None if args.no_key else device_id.encode("utf-8")

                if msg_type == "temp":
                    ok, payload_obj, err_reason = validate_temperature_payload(msg.payload)
                    if not ok:
                        dlq_record = {
                            "site_id": site_name,
                            "device_id": device_id,
                            "source_topic": msg.topic,
                            "mqtt_broker": f"{h}:{p}",
                            "error_reason": err_reason,
                            "raw_payload": msg.payload.decode("utf-8", errors="replace"),
                            "dlq_ts": round(time.time(), 3),
                        }
                        print(f"[DLQ ROUTE][{site_name}] Goi loi tu {device_id} ({err_reason}) -> {args.dlq_topic}")
                        producer.produce(
                            topic=args.dlq_topic,
                            key=device_id.encode("utf-8"),
                            value=json.dumps(dlq_record, ensure_ascii=False).encode("utf-8"),
                            on_delivery=delivery_report,
                        )
                        producer.poll(0)
                        return

                    payload_obj.setdefault("site_id", site_name)
                    payload_obj["mqtt_broker"] = f"{h}:{p}"
                    payload_obj["bridge_ts"] = round(time.time(), 3)
                    out_bytes = json.dumps(payload_obj, ensure_ascii=False).encode("utf-8")
                    target_topic = args.temp_topic
                else:
                    try:
                        payload_obj = json.loads(msg.payload.decode("utf-8"))
                        payload_obj.setdefault("site_id", site_name)
                        payload_obj["mqtt_broker"] = f"{h}:{p}"
                        payload_obj["bridge_ts"] = round(time.time(), 3)
                        out_bytes = json.dumps(payload_obj, ensure_ascii=False).encode("utf-8")
                    except Exception:
                        out_bytes = msg.payload
                    target_topic = args.status_topic

                producer.produce(
                    topic=target_topic,
                    key=kafka_key,
                    value=out_bytes,
                    on_delivery=delivery_report,
                )
                producer.poll(0)

            return on_connect, on_message

        on_conn, on_msg = make_callbacks(site_id, m_host, m_port)
        cid = f"mqtt-kafka-bridge-{site_id}" if len(brokers) > 1 else "mqtt-kafka-bridge"
        c = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=cid,
            clean_session=False,
            protocol=mqtt.MQTTv311,
        )
        c.on_connect = on_conn
        c.on_message = on_msg
        if args.mqtt_user:
            c.username_pw_set(args.mqtt_user, args.mqtt_pass)
        if args.mqtt_tls or args.mqtt_cafile:
            ca = args.mqtt_cafile if args.mqtt_cafile else None
            c.tls_set(ca_certs=ca, cert_reqs=ssl.CERT_REQUIRED if ca else ssl.CERT_NONE, tls_version=ssl.PROTOCOL_TLS_CLIENT)
        c.reconnect_delay_set(min_delay=1, max_delay=10)
        c.connect(m_host, m_port, keepalive=30)
        c.loop_start()
        mqtt_clients.append(c)

    try:
        while running:
            producer.poll(0.2)
    finally:
        for c in mqtt_clients:
            c.loop_stop()
            c.disconnect()
        remaining = producer.flush(timeout=5)
        print(f"[BRIDGE] Da dung an toan. So ban tin con ket trong buffer: {remaining}")


if __name__ == "__main__":
    main()
