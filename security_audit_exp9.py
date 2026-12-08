#!/usr/bin/env python3
"""
EXP-9: Kiem chung thuc te Bao mat 3 lop tai Tang Bien (VM-1 Edge):
  - EXP-9A: Ke tan cong ket noi an danh (khong mat khau) -> BI TU CHOI (Not Authorized)
  - EXP-9B: Ke nghe len ket noi khong ma hoa (Plaintext) vao cong MQTTS -> BI NGAT KET NOI
  - EXP-9C: Kiem chung ACL co lap thiet bi (hcm-fridge-01 co tinh doc trom / ghi gia mao hcm-fridge-02) -> BI CHAN 100%
  - EXP-9D: Luong hop le MQTTS TLS + Password + ACL (hcm-fridge-01 -> HAProxy :1880 -> Mosquitto -> bridge-core -> 3 Kafka HA)
"""

import argparse
import json
import socket
import ssl
import threading
import time
import uuid
import paho.mqtt.client as mqtt
from confluent_kafka import Consumer, Producer


def make_tls_client(cid, username="", password="", cafile=""):
    c = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=cid, protocol=mqtt.MQTTv311)
    if username:
        c.username_pw_set(username, password)
    c.tls_set(ca_certs=cafile, cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS_CLIENT)
    return c


def test_9a_anonymous_rejected(host, port, cafile):
    rc_box = {"rc": None, "done": threading.Event()}

    def on_connect(client, userdata, flags, reason_code, properties):
        rc_box["rc"] = str(reason_code)
        rc_box["done"].set()

    c = make_tls_client(f"anon-{uuid.uuid4().hex[:6]}", cafile=cafile)
    c.on_connect = on_connect
    try:
        c.connect(host, port, keepalive=10)
        c.loop_start()
        rc_box["done"].wait(timeout=4)
    except Exception as exc:
        rc_box["rc"] = f"Exception:{exc}"
    finally:
        c.loop_stop()
        c.disconnect()
    rejected = rc_box["rc"] is not None and rc_box["rc"] != "Success"
    return {"passed": rejected, "reason_code": rc_box["rc"]}


def test_9b_plaintext_rejected(host, port):
    connected = False
    err_msg = ""
    c = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"plain-{uuid.uuid4().hex[:6]}", protocol=mqtt.MQTTv311)
    done = threading.Event()

    def on_connect(client, userdata, flags, reason_code, properties):
        nonlocal connected
        if str(reason_code) == "Success":
            connected = True
        done.set()

    c.on_connect = on_connect
    try:
        c.connect(host, port, keepalive=5)
        c.loop_start()
        done.wait(timeout=3)
    except Exception as exc:
        err_msg = str(exc)
    finally:
        c.loop_stop()
        c.disconnect()
    return {"passed": (not connected), "plaintext_connected": connected, "detail": err_msg or "TLS handshake required (no CONNACK)"}


def test_9c_acl_isolation(host, port, cafile):
    """
    hcm-fridge-01 (authenticated with valid password + TLS) attempts:
      1) Subscribe to 'iot/#' to eavesdrop on hcm-fridge-02 -> MUST receive 0 messages!
      2) Publish spoofed alert to 'iot/sensors/hcm-fridge-02/temp' -> bridge-core MUST receive 0 spoofed messages!
    """
    stolen = []
    bridge_seen = []

    b_ready = threading.Event()
    bridge = make_tls_client(f"aud-bridge-{uuid.uuid4().hex[:6]}", "bridge-core", "Bridge@Core2026!", cafile)
    bridge.on_connect = lambda c, u, f, rc, p: (c.subscribe("iot/sensors/hcm-fridge-02/temp", qos=1), b_ready.set())
    bridge.on_message = lambda c, u, m: bridge_seen.append(json.loads(m.payload.decode("utf-8")))
    bridge.connect(host, port, keepalive=15)
    bridge.loop_start()
    b_ready.wait(timeout=5)
    time.sleep(0.4)

    # Attacker using compromised hcm-fridge-01 credentials
    f1_ready = threading.Event()
    f1 = make_tls_client(f"aud-f1-{uuid.uuid4().hex[:6]}", "hcm-fridge-01", "HcmFridge01@2026!", cafile)
    f1.on_connect = lambda c, u, f, rc, p: (c.subscribe("iot/#", qos=1), f1_ready.set())
    f1.on_message = lambda c, u, m: stolen.append(m.topic)
    f1.connect(host, port, keepalive=15)
    f1.loop_start()
    f1_ready.wait(timeout=5)
    time.sleep(0.4)

    # Legit hcm-fridge-02 publishes a real reading
    f2_ready = threading.Event()
    f2 = make_tls_client(f"aud-f2-{uuid.uuid4().hex[:6]}", "hcm-fridge-02", "HcmFridge02@2026!", cafile)
    f2.on_connect = lambda c, u, f, rc, p: f2_ready.set()
    f2.connect(host, port, keepalive=15)
    f2.loop_start()
    f2_ready.wait(timeout=5)

    f2.publish("iot/sensors/hcm-fridge-02/temp", json.dumps({"device_id": "hcm-fridge-02", "temp": 4.4, "legit": True}), qos=1).wait_for_publish(timeout=5)
    # Attacker hcm-fridge-01 tries to spoof hcm-fridge-02 with fake 99.9C!
    f1.publish("iot/sensors/hcm-fridge-02/temp", json.dumps({"device_id": "hcm-fridge-02", "temp": 99.9, "spoofed": True}), qos=1)
    time.sleep(1.5)

    for cl in (f1, f2, bridge):
        cl.loop_stop()
        cl.disconnect()

    spoofed_delivered = sum(1 for m in bridge_seen if m.get("spoofed"))
    legit_delivered = sum(1 for m in bridge_seen if m.get("legit"))
    return {
        "passed": (len(stolen) == 0 and spoofed_delivered == 0 and legit_delivered >= 1),
        "eavesdrop_messages_received_by_f1": len(stolen),
        "spoofed_messages_accepted_for_f2": spoofed_delivered,
        "legit_f2_messages_delivered_to_bridge": legit_delivered,
    }


def test_9d_authorized_tls_e2e(host, haproxy_port, hcm_port, hn_port, cafile, kafka_broker):
    # Inspect negotiated TLS version directly via ssl socket
    tls_ctx = ssl.create_default_context(cafile=cafile)
    with socket.create_connection((host, haproxy_port), timeout=5) as sock:
        with tls_ctx.wrap_socket(sock, server_hostname=host) as ssock:
            tls_version = ssock.version()
            cipher = ssock.cipher()[0]

    topic = f"bench.exp9.tls.{uuid.uuid4().hex[:6]}"
    prod = Producer({"bootstrap.servers": kafka_broker, "acks": "all", "enable.idempotence": True})
    forwarded = []

    def start_bridge_sub(p, tag):
        ev = threading.Event()
        bc = make_tls_client(f"exp9-br-{tag}-{uuid.uuid4().hex[:5]}", "bridge-core", "Bridge@Core2026!", cafile)
        bc.on_connect = lambda c, u, f, rc, pr: (c.subscribe("iot/sensors/hcm-fridge-01/temp", qos=1), ev.set())

        def on_msg(c, u, m):
            prod.produce(topic, key=b"hcm-fridge-01", value=m.payload)
            prod.poll(0)
            forwarded.append(m.payload)

        bc.on_message = on_msg
        bc.connect(host, p, keepalive=15)
        bc.loop_start()
        ev.wait(timeout=5)
        return bc

    b1 = start_bridge_sub(hcm_port, "hcm")
    b2 = start_bridge_sub(hn_port, "hn")
    time.sleep(0.5)

    # Publish 10 authorized TLS messages through HAProxy LB
    s_ev = threading.Event()
    sc = make_tls_client(f"exp9-f1-{uuid.uuid4().hex[:6]}", "hcm-fridge-01", "HcmFridge01@2026!", cafile)
    sc.on_connect = lambda c, u, f, rc, pr: s_ev.set()
    sc.connect(host, haproxy_port, keepalive=15)
    sc.loop_start()
    s_ev.wait(timeout=5)

    t0 = time.perf_counter()
    for i in range(1, 11):
        payload = json.dumps({"device_id": "hcm-fridge-01", "seq": i, "temp": 4.5, "tls": True})
        sc.publish("iot/sensors/hcm-fridge-01/temp", payload, qos=1).wait_for_publish(timeout=5)
    time.sleep(1.2)
    prod.flush(timeout=5)
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)

    for cl in (sc, b1, b2):
        cl.loop_stop()
        cl.disconnect()

    cons = Consumer({"bootstrap.servers": kafka_broker, "group.id": f"exp9-grp-{uuid.uuid4().hex[:6]}", "auto.offset.reset": "earliest"})
    cons.subscribe([topic])
    got = 0
    deadline = time.time() + 6
    while time.time() < deadline and got < 10:
        m = cons.poll(0.5)
        if m and not m.error():
            got += 1
    cons.close()

    return {
        "passed": (got == 10),
        "tls_version": tls_version,
        "cipher": cipher,
        "sent": 10,
        "received_in_kafka": got,
        "elapsed_ms": elapsed_ms,
    }


def main():
    parser = argparse.ArgumentParser(description="EXP-9 Live MQTTS TLS + Auth + Per-Device ACL Audit")
    parser.add_argument("--host", default="74.176.209.42")
    parser.add_argument("--haproxy-port", type=int, default=1880)
    parser.add_argument("--hcm-port", type=int, default=1883)
    parser.add_argument("--hn-port", type=int, default=1884)
    parser.add_argument("--cafile", default="mosquitto/certs/ca.crt")
    parser.add_argument("--kafka-broker", default="localhost:9092,localhost:9093,localhost:9094")
    args = parser.parse_args()

    print("========================================================================")
    print(f" [EXP-9] KIEM CHUNG THUC TE BAO MAT 3 LOP MQTTS + AUTH + ACL ({args.host})")
    print("========================================================================")
    r9a = test_9a_anonymous_rejected(args.host, args.hcm_port, args.cafile)
    print(f"  - EXP-9A (Chan ket noi an danh)        : PASS={r9a['passed']} | Code={r9a['reason_code']}")
    r9b = test_9b_plaintext_rejected(args.host, args.hcm_port)
    print(f"  - EXP-9B (Chan ket noi Plaintext)      : PASS={r9b['passed']} | Detail={r9b['detail']}")
    r9c = test_9c_acl_isolation(args.host, args.hcm_port, args.cafile)
    print(f"  - EXP-9C (ACL cam doc trom & gia mao)  : PASS={r9c['passed']} | DocTrom={r9c['eavesdrop_messages_received_by_f1']} | GiaMao={r9c['spoofed_messages_accepted_for_f2']} | HopLe={r9c['legit_f2_messages_delivered_to_bridge']}")
    r9d = test_9d_authorized_tls_e2e(args.host, args.haproxy_port, args.hcm_port, args.hn_port, args.cafile, args.kafka_broker)
    print(f"  - EXP-9D (Luong hop le MQTTS -> Kafka) : PASS={r9d['passed']} | {r9d['tls_version']} ({r9d['cipher']}) | Kafka={r9d['received_in_kafka']}/{r9d['sent']}")
    print("========================================================================")

    summary = {"exp9a": r9a, "exp9b": r9b, "exp9c": r9c, "exp9d": r9d}
    with open("evidence_exp9_security.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)


if __name__ == "__main__":
    main()
