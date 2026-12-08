#!/usr/bin/env python3
"""
Gia lap thiet bi bien IoT (cam bien nhiet do) gui du lieu qua MQTT (Mosquitto / HAProxy).
Ho tro 2 kich ban:
  - coldchain  : Chuoi kho lanh duoc pham / vaccine chuan GDP (2.0°C - 8.0°C), mo phong ro khi lanh (--drift-sensor)
  - industrial : Giam sat dong co / tu dien cong nghiep (~30°C, qua nhiet > 80°C)
"""

import argparse
import json
import math
import os
import random
import signal
import ssl
import threading
import time
import paho.mqtt.client as mqtt

stop_event = threading.Event()


def handle_sigint(signum, frame):
    print("\n[SENSOR] Nhan tin hieu dung (Ctrl+C). Dang ngat ket noi an toan...")
    stop_event.set()


def run_sensor(
    device_id,
    broker_host,
    broker_port,
    qos,
    keepalive,
    interval,
    spike_temp=None,
    profile="industrial",
    site_id="site-hcm",
    drift=False,
    mqtt_user="",
    mqtt_pass="",
    mqtt_tls=False,
    mqtt_cafile="",
):
    topic_temp = f"iot/sensors/{device_id}/temp"
    topic_status = f"iot/sensors/{device_id}/status"

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=device_id,
        protocol=mqtt.MQTTv311,
    )

    lwt_payload = json.dumps({
        "device_id": device_id,
        "site_id": site_id,
        "status": "OFFLINE",
        "reason": "unexpected_disconnect_lwt",
        "ts": round(time.time(), 3),
    })
    client.will_set(topic=topic_status, payload=lwt_payload, qos=1, retain=True)

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code == 0:
            print(f"[{site_id}][{device_id}] Da ket noi MQTT ({broker_host}:{broker_port}) | KeepAlive={keepalive}s | QoS={qos}")
            online_payload = json.dumps({
                "device_id": device_id,
                "site_id": site_id,
                "status": "ONLINE",
                "ts": round(time.time(), 3),
            })
            c.publish(topic_status, online_payload, qos=1, retain=True)
        else:
            print(f"[{device_id}] Loi ket noi MQTT, ma loi: {reason_code}")

    client.on_connect = on_connect
    if mqtt_user:
        client.username_pw_set(mqtt_user, mqtt_pass)
    if mqtt_tls or mqtt_cafile:
        ca = mqtt_cafile if mqtt_cafile else None
        client.tls_set(ca_certs=ca, cert_reqs=ssl.CERT_REQUIRED if ca else ssl.CERT_NONE, tls_version=ssl.PROTOCOL_TLS_CLIENT)
    client.reconnect_delay_set(min_delay=1, max_delay=5)
    client.connect(broker_host, broker_port, keepalive=keepalive)
    client.loop_start()

    seq = 0
    phase = random.uniform(0, 2 * math.pi)
    drift_temp = 4.6

    try:
        while not stop_event.is_set():
            seq += 1
            if spike_temp is not None:
                temp = round(spike_temp + random.uniform(-0.4, 0.6), 2)
            elif profile == "coldchain":
                if drift and seq > 8:
                    # Mo phong ro khi lanh / ho cua tu vaccine tang nhiet dan
                    drift_temp = min(11.5, drift_temp + random.uniform(0.55, 0.85))
                    temp = round(drift_temp, 2)
                else:
                    # Nhiet do kho lanh duoc pham on dinh trong vung chuan GDP 2.0 - 8.0°C (quanh 4.5°C)
                    temp = round(4.5 + 0.55 * math.sin(seq * 0.35 + phase) + random.uniform(-0.15, 0.15), 2)
            else:
                temp = round(30.0 + 4.5 * math.sin(seq * 0.3 + phase) + random.uniform(-0.5, 0.5), 2)

            payload = {
                "device_id": device_id,
                "site_id": site_id,
                "profile": profile,
                "seq": seq,
                "temp": temp,
                "unit": "C",
                "ts": round(time.time(), 3),
            }
            info = client.publish(topic_temp, json.dumps(payload), qos=qos)
            info.wait_for_publish(timeout=5)

            if profile == "coldchain":
                tag = " [VUOT NGUONG GDP!]" if (temp > 8.0 or temp < 2.0) else ""
            else:
                tag = " [QUA NHIET!]" if temp > 80.0 else ""

            print(f"[SEND][{site_id}] {device_id} | Seq={seq:03d} | Temp={temp:5.2f}°C -> {topic_temp}{tag}")
            stop_event.wait(interval)
    finally:
        offline_graceful = json.dumps({
            "device_id": device_id,
            "site_id": site_id,
            "status": "OFFLINE_GRACEFUL",
            "ts": round(time.time(), 3),
        })
        client.publish(topic_status, offline_graceful, qos=1, retain=True)
        client.loop_stop()
        client.disconnect()


def main():
    parser = argparse.ArgumentParser(description="Gia lap cam bien nhiet do IoT gui du lieu qua MQTT")
    parser.add_argument("--broker", default="localhost", help="Dia chi Mosquitto/HAProxy Broker")
    parser.add_argument("--port", type=int, default=1883, help="Cong MQTT (1883=HCM, 1884=HN, 1880=HAProxy)")
    parser.add_argument("--site", default="site-hcm", help="Ma chi nhanh (vd: site-hcm, site-hn)")
    parser.add_argument("--profile", choices=["industrial", "coldchain"], default="industrial", help="Che do mo phong nhiet do")
    parser.add_argument("--sensors", nargs="+", default=["sensor-01"], help="Danh sach ten cam bien")
    parser.add_argument("--qos", type=int, choices=[0, 1, 2], default=1, help="Muc MQTT QoS (0, 1, hoac 2)")
    parser.add_argument("--keepalive", type=int, default=10, help="Chu ky Keep-Alive tinh bang giay")
    parser.add_argument("--interval", type=float, default=2.0, help="Chu ky gui du lieu tinh bang giay")
    parser.add_argument("--spike-sensor", default=None, help="Ten cam bien muon bom nhiet do qua nguong")
    parser.add_argument("--spike-temp", type=float, default=86.5, help="Muc nhiet do qua nguong mo phong")
    parser.add_argument("--drift-sensor", default=None, help="Ten cam bien mo phong ro khi lanh tang nhiet dan (coldchain)")
    parser.add_argument("--mqtt-user", default="", help="Tai khoan xac thuc MQTT (vd: hcm-fridge-01)")
    parser.add_argument("--mqtt-pass", default="", help="Mat khau xac thuc MQTT")
    parser.add_argument("--mqtt-tls", action="store_true", help="Bat ma hoa MQTTS (TLS 1.2/1.3)")
    parser.add_argument("--mqtt-cafile", default="", help="Duong dan chung chi CA (ca.crt) khi bat TLS")
    args = parser.parse_args()

    signal.signal(signal.SIGINT, handle_sigint)
    signal.signal(signal.SIGTERM, handle_sigint)

    print("============================================================")
    print(f" IoT SENSOR SIMULATOR | Site={args.site} | Profile={args.profile} | PID={os.getpid()}")
    print(f" (Meo thi nghiem LWT: mo terminal khac go: kill -9 {os.getpid()})")
    print("============================================================")

    threads = []
    for dev_id in args.sensors:
        s_temp = args.spike_temp if dev_id == args.spike_sensor else None
        is_drift = (dev_id == args.drift_sensor)
        t = threading.Thread(
            target=run_sensor,
            args=(
                dev_id, args.broker, args.port, args.qos, args.keepalive, args.interval,
                s_temp, args.profile, args.site, is_drift,
                args.mqtt_user, args.mqtt_pass, args.mqtt_tls, args.mqtt_cafile,
            ),
            daemon=True,
        )
        t.start()
        threads.append(t)

    while not stop_event.is_set():
        time.sleep(0.5)

    for t in threads:
        t.join(timeout=3)
    print("[SENSOR] Da dung toan bo cam bien.")


if __name__ == "__main__":
    main()
