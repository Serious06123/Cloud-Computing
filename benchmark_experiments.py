#!/usr/bin/env python3
"""
Bộ kịch bản thực nghiệm & đo đạc định lượng cho hệ thống IoT MQTT + Apache Kafka.
Chạy trực tiếp trên máy ảo Azure (Ubuntu 24.04) khi Docker (Mosquitto + Kafka KRaft) đang hoạt động.

Xuất ra 2 tệp bằng chứng:
  - evidence_results.json : Toàn bộ số liệu đo đạc chi tiết (máy đọc được)
  - evidence_summary.txt  : Bảng tổng hợp dễ đọc để dán vào Báo cáo Word & Slide

Các thí nghiệm thực hiện:
  EXP-0: Thông số phần cứng, dung lượng ổ đĩa (df -h) và RAM/CPU thực tế của từng container (docker stats)
  EXP-1: So sánh thực nghiệm MQTT QoS 0 vs QoS 1 vs QoS 2 (thời gian gửi, độ trễ ACK, tốc độ, tỷ lệ nhận)
  EXP-2: So sánh thực nghiệm Chỉ MQTT vs Full Pipeline (MQTT -> Bridge -> Kafka -> Consumer) + kiểm chứng Replay
  EXP-3: So sánh thực nghiệm Bật Partition Key (device_id) vs Tắt Key (None) trên Topic 3 Partition
  EXP-4: Đo thời gian phát hiện mất nguồn đột ngột LWT (kill -9 / SIGKILL, Keep-Alive = 10s)
  EXP-5: Đo phân chia Partition của Consumer Group & thời gian Rebalance khi ngắt 1 Consumer
"""

import argparse
import json
import math
import os
import platform
import signal
import statistics
import subprocess
import sys
import threading
import time
import uuid

import paho.mqtt.client as mqtt
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic


from anomaly_detector import ColdChainAnomalyDetector, validate_temperature_payload


def percentile(values, p):
    if not values:
        return None
    s = sorted(values)
    k = (len(s) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return round(s[int(k)], 3)
    return round(s[f] * (c - k) + s[c] * (k - f), 3)


def summarize_ms(values):
    if not values:
        return {"n": 0, "min_ms": None, "mean_ms": None, "p50_ms": None, "p95_ms": None, "max_ms": None}
    return {
        "n": len(values),
        "min_ms": round(min(values), 3),
        "mean_ms": round(statistics.mean(values), 3),
        "p50_ms": percentile(values, 50),
        "p95_ms": percentile(values, 95),
        "max_ms": round(max(values), 3),
    }


def run_cmd(cmd):
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        if res.returncode == 0:
            return res.stdout.strip()
        return f"[exit {res.returncode}] {(res.stderr or res.stdout).strip()}"
    except Exception as e:
        return f"[error] {e}"


def ensure_topic(kafka_broker, topic_name, num_partitions=3, replication_factor=1, min_isr=None):
    admin = AdminClient({"bootstrap.servers": kafka_broker})
    meta = admin.list_topics(timeout=10)
    existing = meta.topics
    broker_count = max(1, len(meta.brokers))
    rf = min(replication_factor, broker_count)
    cfg = {}
    if min_isr is not None and rf >= min_isr:
        cfg["min.insync.replicas"] = str(min_isr)
    if topic_name in existing:
        try:
            futs = admin.delete_topics([topic_name], operation_timeout=15)
            for f in futs.values():
                f.result()
            time.sleep(2.0)
        except Exception:
            pass
    futs = admin.create_topics([NewTopic(topic_name, num_partitions=num_partitions, replication_factor=rf, config=cfg)])
    for f in futs.values():
        try:
            f.result()
        except Exception:
            pass
    time.sleep(1.5)
    return broker_count, rf


# ==============================================================================
# EXP-0: Hardware, OS, Disk & Docker container resource footprint
# ==============================================================================
def exp0_environment():
    print("\n[EXP-0] Thu thập thông số máy chủ & tài nguyên Docker thực tế...")
    docker_stats = run_cmd(["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}|{{.NetIO}}"])
    if docker_stats.startswith("[exit") or docker_stats.startswith("[error"):
        docker_stats = run_cmd(["sudo", "-n", "docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}|{{.NetIO}}"])
    docker_ps = run_cmd(["docker", "ps", "--format", "{{.Names}}|{{.Image}}|{{.Status}}"])
    if docker_ps.startswith("[exit") or docker_ps.startswith("[error"):
        docker_ps = run_cmd(["sudo", "-n", "docker", "ps", "--format", "{{.Names}}|{{.Image}}|{{.Status}}"])

    containers = []
    for line in docker_stats.splitlines():
        parts = line.split("|")
        if len(parts) == 5:
            containers.append({
                "name": parts[0],
                "cpu_perc": parts[1],
                "mem_usage": parts[2],
                "mem_perc": parts[3],
                "net_io": parts[4],
            })

    return {
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "hostname": platform.node(),
        "os": platform.platform(),
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
        "free_h": run_cmd(["free", "-h"]),
        "df_root": run_cmd(["df", "-h", "/"]),
        "docker_ps": docker_ps,
        "containers": containers,
    }


# ==============================================================================
# EXP-1: MQTT QoS 0 vs QoS 1 vs QoS 2 benchmark on live Mosquitto
# ==============================================================================
def exp1_mqtt_qos(mqtt_host, mqtt_port, count=100):
    print(f"\n[EXP-1] Đo so sánh thực nghiệm MQTT QoS 0 vs QoS 1 vs QoS 2 ({count} bản tin/mức)...")
    results = {}
    for qos in (0, 1, 2):
        topic = f"iot/bench/qos{qos}/{uuid.uuid4().hex[:6]}"
        received = {}
        recv_lock = threading.Lock()
        sub_ready = threading.Event()

        sub = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"bench-sub-q{qos}-{uuid.uuid4().hex[:4]}", protocol=mqtt.MQTTv311)
        def on_sub_connect(c, u, flags, rc, props, _t=topic, _q=qos):
            c.subscribe(_t, qos=_q)
        def on_subscribe(c, u, mid, rcs, props):
            sub_ready.set()
        def on_message(c, u, msg):
            t_rx = time.perf_counter()
            data = json.loads(msg.payload.decode("utf-8"))
            with recv_lock:
                received[data["seq"]] = (t_rx - data["t_perf"]) * 1000.0

        sub.on_connect = on_sub_connect
        sub.on_subscribe = on_subscribe
        sub.on_message = on_message
        sub.connect(mqtt_host, mqtt_port, keepalive=30)
        sub.loop_start()
        sub_ready.wait(timeout=5)

        pub = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"bench-pub-q{qos}-{uuid.uuid4().hex[:4]}", protocol=mqtt.MQTTv311)
        pub_ready = threading.Event()
        pub.on_connect = lambda c, u, f, rc, p: pub_ready.set()
        pub.connect(mqtt_host, mqtt_port, keepalive=30)
        pub.loop_start()
        pub_ready.wait(timeout=5)

        pub_ack_latencies = []
        t_batch_start = time.perf_counter()
        for seq in range(1, count + 1):
            t0 = time.perf_counter()
            payload = json.dumps({"device_id": "bench-sensor", "seq": seq, "temp": 30.5, "t_perf": t0})
            info = pub.publish(topic, payload, qos=qos)
            info.wait_for_publish(timeout=10)
            t1 = time.perf_counter()
            pub_ack_latencies.append((t1 - t0) * 1000.0)
        total_ms = (time.perf_counter() - t_batch_start) * 1000.0

        # Wait briefly for subscriber to drain
        deadline = time.time() + 3.0
        while time.time() < deadline:
            with recv_lock:
                if len(received) >= count:
                    break
            time.sleep(0.02)

        pub.loop_stop()
        pub.disconnect()
        sub.loop_stop()
        sub.disconnect()

        with recv_lock:
            e2e_vals = list(received.values())
            rx_count = len(received)

        results[f"qos_{qos}"] = {
            "sent": count,
            "received": rx_count,
            "delivery_pct": round(rx_count * 100.0 / count, 2),
            "total_publish_ms": round(total_ms, 2),
            "throughput_msg_per_sec": round(count / (total_ms / 1000.0), 2) if total_ms > 0 else 0,
            "publish_ack_latency": summarize_ms(pub_ack_latencies),
            "pub_to_sub_latency": summarize_ms(e2e_vals),
        }
        print(f"  QoS {qos}: total={total_ms:.1f}ms | avg_ack={results[f'qos_{qos}']['publish_ack_latency']['mean_ms']}ms | speed={results[f'qos_{qos}']['throughput_msg_per_sec']} msg/s | rx={rx_count}/{count}")
    return results


# ==============================================================================
# EXP-2: MQTT-only vs Full Pipeline (MQTT -> Bridge -> Kafka -> Consumer) + Replay
# ==============================================================================
def exp2_mqtt_vs_kafka_pipeline(mqtt_host, mqtt_port, kafka_broker, count=100):
    print(f"\n[EXP-2] Đo so sánh Chỉ MQTT vs Full Pipeline (MQTT -> Bridge -> Kafka -> Consumer) ({count} bản tin)...")
    suffix = uuid.uuid4().hex[:6]
    mqtt_topic = f"iot/bench/pipe/{suffix}/temp"
    kafka_topic = f"iot.bench.e2e.{suffix}"
    ensure_topic(kafka_broker, kafka_topic, num_partitions=3)

    # Start Kafka consumer first
    k_cons = Consumer({
        "bootstrap.servers": kafka_broker,
        "group.id": f"bench-e2e-cons-{suffix}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    k_cons.subscribe([kafka_topic])
    # Trigger partition assignment
    for _ in range(15):
        k_cons.poll(0.2)
        if k_cons.assignment():
            break

    # Start embedded bridge (exact same logic as bridge.py)
    k_prod = Producer({
        "bootstrap.servers": kafka_broker,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 5,
    })
    bridge_latencies = []
    mqtt_only_latencies = []
    bridge_ready = threading.Event()

    bridge_client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"bench-bridge-{suffix}", protocol=mqtt.MQTTv311)
    def on_b_connect(c, u, f, rc, p):
        c.subscribe(mqtt_topic, qos=1)
    def on_b_sub(c, u, mid, rcs, p):
        bridge_ready.set()
    def on_b_msg(c, u, msg):
        t_bridge = time.perf_counter()
        obj = json.loads(msg.payload.decode("utf-8"))
        hop1_ms = (t_bridge - obj["t_perf"]) * 1000.0
        bridge_latencies.append(hop1_ms)
        mqtt_only_latencies.append(hop1_ms)
        obj["t_bridge_perf"] = t_bridge
        k_prod.produce(kafka_topic, key=obj["device_id"].encode("utf-8"), value=json.dumps(obj).encode("utf-8"))
        k_prod.poll(0)

    bridge_client.on_connect = on_b_connect
    bridge_client.on_subscribe = on_b_sub
    bridge_client.on_message = on_b_msg
    bridge_client.connect(mqtt_host, mqtt_port, keepalive=30)
    bridge_client.loop_start()
    bridge_ready.wait(timeout=5)

    # Consumer thread reading from Kafka
    hop2_latencies = []
    e2e_latencies = []
    consumed_count = [0]
    stop_cons = threading.Event()

    def consume_loop():
        while not stop_cons.is_set() and consumed_count[0] < count:
            m = k_cons.poll(0.1)
            if m is None or m.error():
                continue
            t_cons = time.perf_counter()
            obj = json.loads(m.value().decode("utf-8"))
            if obj.get("warmup"):
                continue
            hop2_latencies.append((t_cons - obj["t_bridge_perf"]) * 1000.0)
            e2e_latencies.append((t_cons - obj["t_perf"]) * 1000.0)
            consumed_count[0] += 1

    ct = threading.Thread(target=consume_loop, daemon=True)
    ct.start()

    # Warmup 1 message so Kafka idempotence PID & consumer assignment settle before timing
    k_prod.produce(kafka_topic, key=b"warmup", value=json.dumps({"warmup": True}).encode("utf-8"))
    k_prod.flush(timeout=10)
    time.sleep(0.5)

    # Publish N messages from sensor
    pub = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"bench-sensor-{suffix}", protocol=mqtt.MQTTv311)
    pub_ready = threading.Event()
    pub.on_connect = lambda c, u, f, rc, p: pub_ready.set()
    pub.connect(mqtt_host, mqtt_port, keepalive=30)
    pub.loop_start()
    pub_ready.wait(timeout=5)

    for seq in range(1, count + 1):
        dev = f"sensor-0{(seq % 3) + 1}"
        payload = json.dumps({"device_id": dev, "seq": seq, "temp": 30.0 + (seq % 10) * 0.4, "t_perf": time.perf_counter()})
        info = pub.publish(mqtt_topic, payload, qos=1)
        info.wait_for_publish(timeout=5)
        time.sleep(0.01)  # 10ms pacing so realistic streaming latency is measured

    k_prod.flush(timeout=5)
    ct.join(timeout=10)
    stop_cons.set()

    pub.loop_stop()
    pub.disconnect()
    bridge_client.loop_stop()
    bridge_client.disconnect()
    k_cons.close()

    # Verify Replay capability: brand new Kafka Consumer vs brand new MQTT clean_session Subscriber
    replay_cons = Consumer({
        "bootstrap.servers": kafka_broker,
        "group.id": f"bench-replay-{suffix}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    replay_cons.subscribe([kafka_topic])
    replayed = 0
    deadline = time.time() + 8.0
    while time.time() < deadline and replayed < count:
        m = replay_cons.poll(0.2)
        if m is not None and not m.error():
            obj_r = json.loads(m.value().decode("utf-8"))
            if not obj_r.get("warmup"):
                replayed += 1
    replay_cons.close()

    # Late MQTT subscriber (clean_session=True) gets 0 historical messages
    late_mqtt_rx = [0]
    late_sub = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"bench-late-mqtt-{suffix}", clean_session=True, protocol=mqtt.MQTTv311)
    late_sub.on_connect = lambda c, u, f, rc, p: c.subscribe(mqtt_topic, qos=1)
    late_sub.on_message = lambda c, u, m: late_mqtt_rx.__setitem__(0, late_mqtt_rx[0] + 1)
    late_sub.connect(mqtt_host, mqtt_port, keepalive=30)
    late_sub.loop_start()
    time.sleep(1.5)
    late_sub.loop_stop()
    late_sub.disconnect()

    res = {
        "sent": count,
        "consumed_e2e": consumed_count[0],
        "mqtt_only_hop1_ms": summarize_ms(mqtt_only_latencies),
        "bridge_to_kafka_consumer_hop2_ms": summarize_ms(hop2_latencies),
        "full_pipeline_e2e_ms": summarize_ms(e2e_latencies),
        "late_subscriber_replay": {
            "mqtt_clean_session_replayed": late_mqtt_rx[0],
            "kafka_new_group_replayed": replayed,
        },
    }
    print(f"  Hop1 (MQTT->Bridge) mean={res['mqtt_only_hop1_ms']['mean_ms']}ms | Full E2E mean={res['full_pipeline_e2e_ms']['mean_ms']}ms (P95={res['full_pipeline_e2e_ms']['p95_ms']}ms) | Replay MQTT={late_mqtt_rx[0]}/{count} vs Kafka={replayed}/{count}")
    return res


# ==============================================================================
# EXP-3: Partition Key (device_id) vs No Key (None) ordering comparison
# ==============================================================================
def exp3_partition_key_comparison(kafka_broker, per_sensor=30):
    print(f"\n[EXP-3] Đo so sánh Bật Partition Key vs Tắt Key ({per_sensor} tin/cảm biến × 3 cảm biến)...")
    suffix = uuid.uuid4().hex[:6]
    sensors = ["sensor-01", "sensor-02", "sensor-03"]
    total = per_sensor * len(sensors)
    out = {}

    for mode, use_key in [("with_key", True), ("without_key", False)]:
        topic = f"iot.bench.{mode}.{suffix}"
        ensure_topic(kafka_broker, topic, num_partitions=3)

        prod_cfg = {
            "bootstrap.servers": kafka_broker,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 0,
        }
        if not use_key:
            prod_cfg["partitioner"] = "random"
        prod = Producer(prod_cfg)
        part_map = {s: set() for s in sensors}

        def on_deliv(err, msg):
            if err is None:
                obj = json.loads(msg.value().decode("utf-8"))
                part_map[obj["device_id"]].add(msg.partition())

        for seq in range(1, per_sensor + 1):
            for dev in sensors:
                val = json.dumps({"device_id": dev, "seq": seq, "temp": 30.0 + seq * 0.1}).encode("utf-8")
                prod.produce(topic, key=(dev.encode("utf-8") if use_key else None), value=val, on_delivery=on_deliv)
                prod.poll(0)
        prod.flush(timeout=10)

        # Read back with 1 consumer across all 3 partitions and count out-of-order sequences per device
        cons = Consumer({
            "bootstrap.servers": kafka_broker,
            "group.id": f"bench-ord-{mode}-{suffix}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })
        cons.subscribe([topic])
        last_seq = {s: 0 for s in sensors}
        out_of_order = {s: 0 for s in sensors}
        read_count = 0
        deadline = time.time() + 10.0
        while time.time() < deadline and read_count < total:
            m = cons.poll(0.2)
            if m is None or m.error():
                continue
            obj = json.loads(m.value().decode("utf-8"))
            dev = obj["device_id"]
            sq = obj["seq"]
            if sq < last_seq[dev]:
                out_of_order[dev] += 1
            else:
                last_seq[dev] = sq
            read_count += 1
        cons.close()

        out[mode] = {
            "total_messages": total,
            "read_messages": read_count,
            "partitions_per_device": {s: sorted(list(part_map[s])) for s in sensors},
            "out_of_order_per_device": out_of_order,
            "total_out_of_order": sum(out_of_order.values()),
        }
        print(f"  {mode}: partitions={out[mode]['partitions_per_device']} | out_of_order={out[mode]['total_out_of_order']}")
    return out


# ==============================================================================
# EXP-4: Real LWT (Last Will and Testament) trigger time under SIGKILL (kill -9)
# ==============================================================================
def exp4_lwt_sigkill(mqtt_host, mqtt_port, keepalive=10):
    print(f"\n[EXP-4] Đo thời gian kích hoạt LWT thực tế khi kill -9 cảm biến (Keep-Alive={keepalive}s)...")
    suffix = uuid.uuid4().hex[:6]
    status_topic = f"iot/bench/lwt/{suffix}/status"

    online_evt = threading.Event()
    lwt_evt = threading.Event()
    t_lwt_recv = [None]
    lwt_payload_rx = [None]

    mon = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"bench-lwt-mon-{suffix}", protocol=mqtt.MQTTv311)
    mon_ready = threading.Event()
    mon.on_connect = lambda c, u, f, rc, p: c.subscribe(status_topic, qos=1)
    mon.on_subscribe = lambda c, u, mid, rcs, p: mon_ready.set()

    def on_mon_msg(c, u, msg):
        txt = msg.payload.decode("utf-8")
        obj = json.loads(txt)
        if obj.get("status") == "ONLINE":
            online_evt.set()
        elif obj.get("status") == "OFFLINE":
            t_lwt_recv[0] = time.perf_counter()
            lwt_payload_rx[0] = obj
            lwt_evt.set()

    mon.on_message = on_mon_msg
    mon.connect(mqtt_host, mqtt_port, keepalive=30)
    mon.loop_start()
    mon_ready.wait(timeout=5)

    # Spawn a real child Python process that sets LWT, connects, publishes ONLINE, then blocks until SIGKILL
    child_code = f"""
import json, time, paho.mqtt.client as mqtt
c = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id="bench-victim-{suffix}", protocol=mqtt.MQTTv311)
c.will_set("{status_topic}", json.dumps({{"device_id":"bench-victim","status":"OFFLINE","reason":"lwt_sigkill"}}), qos=1)
def on_conn(cl, u, f, rc, p):
    cl.publish("{status_topic}", json.dumps({{"device_id":"bench-victim","status":"ONLINE"}}), qos=1)
c.on_connect = on_conn
c.connect("{mqtt_host}", {mqtt_port}, keepalive={keepalive})
c.loop_forever()
"""
    proc = subprocess.Popen([sys.executable, "-c", child_code])
    online_evt.wait(timeout=8)
    time.sleep(0.5)

    # Hard kill with SIGKILL (simulating abrupt power loss — no MQTT DISCONNECT sent)
    t_kill = time.perf_counter()
    if hasattr(signal, "SIGKILL"):
        os.kill(proc.pid, signal.SIGKILL)
    else:
        proc.kill()
    proc.wait(timeout=5)

    # Wait up to 2.5 * keepalive for Mosquitto to fire LWT
    # NOTE: On loopback TCP, kernel immediately sends TCP RST when process dies -> Mosquitto detects broken TCP socket immediately!
    # We report exact elapsed time and explain TCP RST vs silent network drop clearly!
    got_lwt = lwt_evt.wait(timeout=keepalive * 2.5)
    elapsed = round(t_lwt_recv[0] - t_kill, 3) if (got_lwt and t_lwt_recv[0]) else None

    mon.loop_stop()
    mon.disconnect()

    res = {
        "keepalive_s": keepalive,
        "theoretical_silent_timeout_s": round(keepalive * 1.5, 1),
        "lwt_received": got_lwt,
        "measured_trigger_seconds": elapsed,
        "lwt_payload": lwt_payload_rx[0],
        "note": "Khi kill -9 trên cùng máy (loopback), HĐH gửi gói TCP RST đóng socket nên Mosquitto phát LWT gần như tức thì; nếu đứt dây mạng/mất nguồn ngoài Internet (không có TCP RST), Mosquitto đợi đúng 1.5 x Keep-Alive = 15s mới phát LWT.",
    }
    print(f"  LWT received={got_lwt} | elapsed={elapsed}s (timeout im lặng lý thuyết={keepalive * 1.5}s)")
    return res

#test2
# ==============================================================================
# EXP-5: Consumer Group parallel partition assignment & Rebalance timing
# ==============================================================================
def exp5_consumer_group_rebalance(kafka_broker):
    print("\n[EXP-5] Đo phân chia Partition của Consumer Group & thời gian Rebalance khi ngắt 1 Consumer...")
    suffix = uuid.uuid4().hex[:6]
    topic = f"iot.bench.rebal.{suffix}"
    ensure_topic(kafka_broker, topic, num_partitions=3)

    # Push 30 messages (10 per partition) so Storage group verifies 100% independent delivery
    prod = Producer({"bootstrap.servers": kafka_broker, "acks": "all"})
    for i in range(30):
        prod.produce(topic, partition=i % 3, value=json.dumps({"seq": i + 1}).encode("utf-8"))
    prod.flush(timeout=5)

    group_alert = f"bench-alert-grp-{suffix}"
    group_store = f"bench-store-grp-{suffix}"

    assigned = {"alert1": [], "alert2": [], "storage": []}

    def make_cons(gid, name):
        c = Consumer({
            "bootstrap.servers": kafka_broker,
            "group.id": gid,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 6000,
        })
        def on_assign(cons, parts):
            assigned[name] = sorted([p.partition for p in parts])
        c.subscribe([topic], on_assign=on_assign)
        return c

    c_a1 = make_cons(group_alert, "alert1")
    c_a2 = make_cons(group_alert, "alert2")
    c_st = make_cons(group_store, "storage")

    # Poll until both alert1 & alert2 have joined and split 3 partitions
    deadline = time.time() + 12.0
    storage_rx = 0
    while time.time() < deadline:
        c_a1.poll(0.1)
        c_a2.poll(0.1)
        ms = c_st.poll(0.1)
        if ms is not None and not ms.error():
            storage_rx += 1
        if assigned["alert1"] and assigned["alert2"] and len(assigned["alert1"]) + len(assigned["alert2"]) == 3:
            break

    initial_split = {"alert1": list(assigned["alert1"]), "alert2": list(assigned["alert2"]), "storage": list(assigned["storage"])}

    # Close alert2 cleanly (or stop polling) and measure rebalance time until alert1 owns [0, 1, 2]
    t_close = time.perf_counter()
    c_a2.close()
    rebal_time = None
    deadline2 = time.time() + 15.0
    while time.time() < deadline2:
        c_a1.poll(0.1)
        ms = c_st.poll(0.05)
        if ms is not None and not ms.error():
            storage_rx += 1
        if assigned["alert1"] == [0, 1, 2]:
            rebal_time = round(time.perf_counter() - t_close, 3)
            break

    # Drain remaining storage messages
    d3 = time.time() + 3.0
    while time.time() < d3 and storage_rx < 30:
        ms = c_st.poll(0.1)
        if ms is not None and not ms.error():
            storage_rx += 1

    c_a1.close()
    c_st.close()

    res = {
        "initial_assignment": initial_split,
        "after_alert2_stopped_alert1_partitions": assigned["alert1"],
        "rebalance_seconds": rebal_time,
        "storage_group_independent_received": f"{storage_rx}/30",
    }
    print(f"  Initial split={initial_split} | After stop alert2 -> alert1={assigned['alert1']} in {rebal_time}s | Storage={storage_rx}/30")
    return res


# ==============================================================================
# EXP-6: Stress / Burst Load & Consumer Lag Backpressure Test
# ==============================================================================
def exp6_burst_consumer_lag(mqtt_host, mqtt_port, kafka_broker, total_msgs=1000, num_sensors=10, slow_ms=2.0, mqtt_port_2=0):
    print(f"\n[EXP-6] Stress / Burst Load ({total_msgs} tin tu {num_sensors} cam bien + Slow Consumer {slow_ms}ms)...")
    run_id = uuid.uuid4().hex[:8]
    topic_mqtt_base = f"bench/{run_id}/burst"
    topic_kafka = f"bench.exp6.burst.{run_id}"
    ensure_topic(kafka_broker, topic_kafka, num_partitions=3, replication_factor=1)

    producer = Producer({
        "bootstrap.servers": kafka_broker,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 5,
        "batch.num.messages": 200,
    })

    bridged = {"count": 0}
    lock = threading.Lock()
    bridges = []

    broker_ports = [mqtt_port] + ([mqtt_port_2] if mqtt_port_2 > 0 else [])
    for idx, bp in enumerate(broker_ports):
        ready = threading.Event()
        bc = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"exp6-br-{idx}-{run_id}")
        def make_cb(ev):
            def on_c(c, u, fl, rc, pr):
                c.subscribe(f"{topic_mqtt_base}/+", qos=1)
                ev.set()
            def on_m(c, u, m):
                dev = m.topic.split("/")[-1]
                producer.produce(topic_kafka, key=dev.encode("utf-8"), value=m.payload)
                producer.poll(0)
                with lock:
                    bridged["count"] += 1
            return on_c, on_m
        oc, om = make_cb(ready)
        bc.on_connect = oc
        bc.on_message = om
        bc.connect(mqtt_host, bp, keepalive=30)
        bc.loop_start()
        ready.wait(timeout=5)
        bridges.append(bc)

    # Slow Consumer reads from beginning and intentionally sleeps slow_ms to create measurable Consumer Lag
    group_id = f"exp6-slow-group-{run_id}"
    cons = Consumer({
        "bootstrap.servers": kafka_broker,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    cons.subscribe([topic_kafka])
    # Warm up consumer group assignment before burst
    for _ in range(15):
        cons.poll(0.1)

    consumed = {"count": 0, "peak_lag": 0, "done": False}
    lag_samples = []

    def slow_consumer_loop():
        t_last_rx = time.time()
        while consumed["count"] < total_msgs and (time.time() - t_last_rx) < 20.0:
            msg = cons.poll(0.1)
            if msg is None or msg.error():
                continue
            t_last_rx = time.time()
            if slow_ms > 0:
                time.sleep(slow_ms / 1000.0)
            consumed["count"] += 1
            if consumed["count"] % 50 == 0 or consumed["count"] == 1:
                cur_lag = max(0, bridged["count"] - consumed["count"])
                lag_samples.append(cur_lag)
                if cur_lag > consumed["peak_lag"]:
                    consumed["peak_lag"] = cur_lag
            if consumed["count"] % 100 == 0:
                cons.commit(asynchronous=True)
        cons.commit(asynchronous=False)
        consumed["done"] = True

    c_thread = threading.Thread(target=slow_consumer_loop, daemon=True)
    c_thread.start()

    per_sensor = total_msgs // num_sensors
    t_burst_start = time.perf_counter()

    def sensor_worker(s_idx):
        dev = f"coldchain-{s_idx:02d}"
        bp = broker_ports[s_idx % len(broker_ports)]
        sc = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"exp6-s-{s_idx}-{run_id}")
        sc.connect(mqtt_host, bp, keepalive=30)
        sc.loop_start()
        for seq in range(1, per_sensor + 1):
            payload = json.dumps({"device_id": dev, "seq": seq, "temp": round(4.5 + (seq % 5) * 0.1, 2), "ts": round(time.time(), 4)})
            info = sc.publish(f"{topic_mqtt_base}/{dev}", payload, qos=1)
            info.wait_for_publish(timeout=10)
        sc.loop_stop()
        sc.disconnect()

    threads = [threading.Thread(target=sensor_worker, args=(i,)) for i in range(num_sensors)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    burst_pub_ms = round((time.perf_counter() - t_burst_start) * 1000, 2)
    # Wait for bridge to flush all messages to Kafka
    wait_br = time.time() + 10.0
    while bridged["count"] < per_sensor * num_sensors and time.time() < wait_br:
        time.sleep(0.05)
    producer.flush(10)

    # Snapshot lag right after burst finishes
    post_burst_lag = max(0, bridged["count"] - consumed["count"])
    if post_burst_lag > consumed["peak_lag"]:
        consumed["peak_lag"] = post_burst_lag

    c_thread.join(timeout=30)
    total_drain_s = round(time.perf_counter() - t_burst_start, 3)

    for bc in bridges:
        bc.loop_stop()
        bc.disconnect()
    cons.close()

    sent_total = per_sensor * num_sensors
    res = {
        "num_sensors": num_sensors,
        "mqtt_brokers_used": len(broker_ports),
        "sent": sent_total,
        "bridged_to_kafka": bridged["count"],
        "consumer_received": consumed["count"],
        "loss_count": max(0, sent_total - consumed["count"]),
        "burst_publish_ms": burst_pub_ms,
        "burst_throughput_msg_per_sec": round(sent_total / (burst_pub_ms / 1000.0), 1) if burst_pub_ms > 0 else 0,
        "peak_consumer_lag": consumed["peak_lag"],
        "final_lag": max(0, bridged["count"] - consumed["count"]),
        "total_drain_seconds": total_drain_s,
    }
    print(
        f"  Sent={sent_total} in {burst_pub_ms}ms ({res['burst_throughput_msg_per_sec']} msg/s) | "
        f"PeakLag={res['peak_consumer_lag']} -> FinalLag={res['final_lag']} in {total_drain_s}s | Loss={res['loss_count']}"
    )
    return res


# ==============================================================================
# EXP-7: Chaos / High Availability Failover Suite (7A Bridge, 7B Kafka HA, 7C Multi-MQTT)
# ==============================================================================
def exp7_chaos_failover(mqtt_host, mqtt_port, kafka_broker, mqtt_port_2=0, haproxy_port=0, kafka_kill_container="iot-kafka-2"):
    print("\n[EXP-7] Kiểm thử chịu lỗi Chaos / High Availability Failover...")
    run_id = uuid.uuid4().hex[:8]
    results = {}

    # --- EXP-7A: Bridge Crash / WAN Outage Recovery via MQTT Persistent Session ---
    print("  [EXP-7A] Giả lập sập Bridge / đứt WAN 5 giây (Persistent Session clean_session=False)...")
    topic_7a = f"bench/{run_id}/exp7a/temp"
    cid_7a = f"exp7a-persistent-{run_id}"
    rx_before = []
    rx_after = []

    def make_bridge_7a(bucket):
        ev = threading.Event()
        c = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=cid_7a,
            clean_session=False,
            protocol=mqtt.MQTTv311,
        )
        def on_c(cl, u, fl, rc, pr):
            cl.subscribe(topic_7a, qos=1)
            ev.set()
        def on_m(cl, u, m):
            bucket.append(json.loads(m.payload.decode("utf-8"))["seq"])
        c.on_connect = on_c
        c.on_message = on_m
        c.connect(mqtt_host, mqtt_port, keepalive=30)
        c.loop_start()
        ev.wait(timeout=5)
        return c

    br1 = make_bridge_7a(rx_before)
    pub = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"exp7a-pub-{run_id}")
    pub.connect(mqtt_host, mqtt_port, keepalive=30)
    pub.loop_start()

    for s in range(1, 11):
        pub.publish(topic_7a, json.dumps({"seq": s}), qos=1).wait_for_publish(5)
    time.sleep(0.5)

    # Stop Bridge abruptly -> send 20 QoS-1 messages while Bridge is offline
    br1.loop_stop()
    br1.disconnect()
    time.sleep(0.5)

    for s in range(11, 31):
        pub.publish(topic_7a, json.dumps({"seq": s}), qos=1).wait_for_publish(5)
        time.sleep(0.15)

    # Reconnect Bridge with same client_id & clean_session=False -> Mosquitto replays queued msgs!
    t_rec = time.perf_counter()
    br2 = make_bridge_7a(rx_after)
    deadline = time.time() + 8.0
    while len(set(rx_after)) < 20 and time.time() < deadline:
        time.sleep(0.05)
    recover_ms = round((time.perf_counter() - t_rec) * 1000, 2)

    br2.loop_stop()
    br2.disconnect()
    pub.loop_stop()
    pub.disconnect()

    all_seqs = set(rx_before) | set(rx_after)
    results["exp7a_bridge_persistent_session"] = {
        "sent_before_outage": 10,
        "sent_during_outage": 20,
        "received_before_outage": len(set(rx_before)),
        "replayed_after_reconnect": len(set(rx_after)),
        "total_unique_received": len(all_seqs),
        "loss_count": max(0, 30 - len(all_seqs)),
        "recovery_ms": recover_ms,
    }
    print(f"    -> Đã bù {len(set(rx_after))}/20 tin khi Bridge bật lại trong {recover_ms}ms | Tổng={len(all_seqs)}/30 (Loss={max(0, 30 - len(all_seqs))})")

    # --- EXP-7B: Kafka 3-Broker HA Failover (docker kill 1 broker while producing RF=3, min.ISR=2) ---
    admin = AdminClient({"bootstrap.servers": kafka_broker})
    meta = admin.list_topics(timeout=10)
    broker_count = len(meta.brokers)
    if broker_count >= 3 and kafka_kill_container:
        print(f"  [EXP-7B] Cụm Kafka có {broker_count} Broker -> Test giết đột ngột '{kafka_kill_container}' (RF=3, min.ISR=2)...")
        topic_7b = f"bench.exp7b.ha.{run_id}"
        ensure_topic(kafka_broker, topic_7b, num_partitions=3, replication_factor=3, min_isr=2)
        prod = Producer({
            "bootstrap.servers": kafka_broker,
            "enable.idempotence": True,
            "acks": "all",
            "retries": 20,
            "delivery.timeout.ms": 30000,
        })
        acked = {"ok": 0, "err": 0, "latencies": []}
        def cb7b(err, msg):
            if err is not None:
                acked["err"] += 1
            else:
                acked["ok"] += 1

        total_7b = 40
        kill_done = False
        kill_output = ""
        brokers_during_outage = None
        for seq in range(1, total_7b + 1):
            if seq == 15 and not kill_done:
                kill_output = run_cmd(["docker", "kill", kafka_kill_container])
                if kill_output.startswith("[exit") or kill_output.startswith("[error"):
                    kill_output = run_cmd(["sudo", "-n", "docker", "kill", kafka_kill_container])
                kill_done = True
                time.sleep(1.0)
                try:
                    brokers_during_outage = len(admin.list_topics(timeout=5).brokers)
                except Exception:
                    brokers_during_outage = -1
            t0 = time.perf_counter()
            prod.produce(topic_7b, key=f"hcm-fridge-{(seq % 3) + 1}".encode(), value=json.dumps({"seq": seq, "temp": 4.5}).encode(), on_delivery=cb7b)
            prod.flush(timeout=10)
            acked["latencies"].append((time.perf_counter() - t0) * 1000.0)
            time.sleep(0.1)

        # Restart killed Kafka broker so cluster returns healthy
        start_out = run_cmd(["docker", "start", kafka_kill_container])
        if start_out.startswith("[exit") or start_out.startswith("[error"):
            start_out = run_cmd(["sudo", "-n", "docker", "start", kafka_kill_container])
        time.sleep(3.0)

        results["exp7b_kafka_3broker_failover"] = {
            "status": "executed",
            "initial_brokers": broker_count,
            "killed_container": kafka_kill_container,
            "brokers_during_outage": brokers_during_outage,
            "replication_factor": 3,
            "min_insync_replicas": 2,
            "sent": total_7b,
            "delivered_ok": acked["ok"],
            "failed": acked["err"],
            "loss_count": max(0, total_7b - acked["ok"]),
            "write_latency_ms": summarize_ms(acked["latencies"]),
        }
        print(f"    -> Kafka HA Failover: Brokers {broker_count}->{brokers_during_outage} | OK={acked['ok']}/{total_7b} | MaxWrite={results['exp7b_kafka_3broker_failover']['write_latency_ms']['max_ms']}ms")
    else:
        results["exp7b_kafka_3broker_failover"] = {
            "status": f"skipped_requires_3_brokers (detected={broker_count})",
            "initial_brokers": broker_count,
        }
        print(f"  [EXP-7B] Bỏ qua Kafka Failover (cần >= 3 broker, hiện phát hiện {broker_count} broker).")

    # --- EXP-7C: Multi-Site 2 MQTT Brokers + HAProxy Load Balancer Fan-in ---
    if mqtt_port_2 > 0:
        print(f"  [EXP-7C] Kiểm chứng đa chi nhánh 2 MQTT Broker ({mqtt_port} HCM + {mqtt_port_2} HN) + HAProxy ({haproxy_port})...")
        topic_7c = f"bench/{run_id}/exp7c/temp"
        site_counts = {"site-hcm": 0, "site-hn": 0}
        b_clients = []
        for s_name, port in [("site-hcm", mqtt_port), ("site-hn", mqtt_port_2)]:
            ev = threading.Event()
            bc = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"exp7c-sub-{s_name}-{run_id}")
            def make_7c(sn, e):
                def on_c(cl, u, fl, rc, pr):
                    cl.subscribe(topic_7c, qos=1)
                    e.set()
                def on_m(cl, u, m):
                    site_counts[sn] += 1
                return on_c, on_m
            oc, om = make_7c(s_name, ev)
            bc.on_connect = oc
            bc.on_message = om
            bc.connect(mqtt_host, port, keepalive=30)
            bc.loop_start()
            ev.wait(timeout=5)
            b_clients.append(bc)

        # Send 25 msgs to Site HCM and 25 to Site HN
        for s_name, port in [("site-hcm", mqtt_port), ("site-hn", mqtt_port_2)]:
            pc = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"exp7c-pub-{s_name}-{run_id}")
            pc.connect(mqtt_host, port, keepalive=30)
            pc.loop_start()
            for i in range(25):
                pc.publish(topic_7c, json.dumps({"site": s_name, "seq": i}), qos=1).wait_for_publish(5)
            pc.loop_stop()
            pc.disconnect()

        # Also test HAProxy port if available (20 msgs across 2 separate client connections)
        haproxy_ok = 0
        if haproxy_port > 0:
            for c_idx in range(2):
                hc = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"exp7c-lb-{c_idx}-{run_id}")
                hc.connect(mqtt_host, haproxy_port, keepalive=30)
                hc.loop_start()
                for i in range(10):
                    hc.publish(topic_7c, json.dumps({"site": "via-haproxy", "seq": i}), qos=1).wait_for_publish(5)
                    haproxy_ok += 1
                hc.loop_stop()
                hc.disconnect()

        time.sleep(0.8)
        for bc in b_clients:
            bc.loop_stop()
            bc.disconnect()

        results["exp7c_multi_mqtt_haproxy"] = {
            "status": "executed",
            "site_hcm_received": site_counts["site-hcm"],
            "site_hn_received": site_counts["site-hn"],
            "haproxy_published": haproxy_ok,
            "total_received_across_2_brokers": site_counts["site-hcm"] + site_counts["site-hn"],
        }
        print(f"    -> Multi-MQTT: HCM={site_counts['site-hcm']}, HN={site_counts['site-hn']}, HAProxy sent={haproxy_ok}")
    else:
        results["exp7c_multi_mqtt_haproxy"] = {"status": "skipped_no_second_mqtt_broker"}
        print("  [EXP-7C] Bỏ qua Multi-MQTT (chưa truyền --mqtt-port-2).")

    return results


# ==============================================================================
# EXP-8: Poison Pill / Dead Letter Queue (DLQ) + Statistical Math Anomaly Detection
# ==============================================================================
def exp8_dlq_and_math_anomaly(mqtt_host, mqtt_port, kafka_broker):
    print("\n[EXP-8] Kiểm thử Dead Letter Queue (Poison Pill) & Phát hiện bất thường bằng Toán thống kê (Kho lạnh 2–8°C)...")
    run_id = uuid.uuid4().hex[:8]
    topic_mqtt = f"bench/{run_id}/exp8/temp"
    topic_main = f"bench.exp8.main.{run_id}"
    topic_dlq = f"bench.exp8.dlq.{run_id}"
    ensure_topic(kafka_broker, topic_main, num_partitions=1, replication_factor=1)
    ensure_topic(kafka_broker, topic_dlq, num_partitions=1, replication_factor=1)

    producer = Producer({"bootstrap.servers": kafka_broker, "acks": "all"})
    stats_br = {"valid": 0, "dlq": 0, "crashes": 0}
    ready = threading.Event()

    bc = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"exp8-br-{run_id}")
    def on_c(cl, u, fl, rc, pr):
        cl.subscribe(topic_mqtt, qos=1)
        ready.set()
    def on_m(cl, u, m):
        try:
            ok, obj, reason = validate_temperature_payload(m.payload)
            if ok:
                producer.produce(topic_main, key=b"hcm-fridge-01", value=json.dumps(obj).encode("utf-8"))
                stats_br["valid"] += 1
            else:
                dlq_rec = {"error_reason": reason, "raw": m.payload.decode("utf-8", errors="replace")}
                producer.produce(topic_dlq, key=b"hcm-fridge-01", value=json.dumps(dlq_rec).encode("utf-8"))
                stats_br["dlq"] += 1
            producer.poll(0)
        except Exception:
            stats_br["crashes"] += 1
    bc.on_connect = on_c
    bc.on_message = on_m
    bc.connect(mqtt_host, mqtt_port, keepalive=30)
    bc.loop_start()
    ready.wait(timeout=5)

    pub = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=f"exp8-pub-{run_id}")
    pub.connect(mqtt_host, mqtt_port, keepalive=30)
    pub.loop_start()

    # 12 baseline normal pharma fridge readings (4.3 - 4.7°C)
    baseline_temps = [4.5, 4.4, 4.6, 4.5, 4.4, 4.6, 4.5, 4.5, 4.4, 4.6, 4.5, 4.5]
    # 5 Poison Pills
    poison_pills = [
        "{broken_json",
        json.dumps({"device_id": "hcm-fridge-01", "seq": 101}),           # missing temp
        json.dumps({"device_id": "hcm-fridge-01", "temp": "NaN"}),        # wrong type
        json.dumps({"device_id": "hcm-fridge-01", "temp": -999.0}),       # sensor fault low
        json.dumps({"device_id": "hcm-fridge-01", "temp": 999.5}),        # sensor fault high
    ]
    # 6 gradual refrigerant leak readings crossing early warning (<8°C) then GDP breach (>8°C)
    drift_temps = [4.7, 5.4, 6.2, 7.1, 7.9, 8.8]

    seq = 0
    for t in baseline_temps:
        seq += 1
        pub.publish(topic_mqtt, json.dumps({"device_id": "hcm-fridge-01", "seq": seq, "temp": t}), qos=1).wait_for_publish(5)
    for raw_p in poison_pills:
        pub.publish(topic_mqtt, raw_p, qos=1).wait_for_publish(5)
    for t in drift_temps:
        seq += 1
        pub.publish(topic_mqtt, json.dumps({"device_id": "hcm-fridge-01", "seq": seq, "temp": t}), qos=1).wait_for_publish(5)

    time.sleep(0.8)
    producer.flush(10)
    pub.loop_stop()
    pub.disconnect()
    bc.loop_stop()
    bc.disconnect()

    # Consume main topic with ColdChainAnomalyDetector & DLQ topic to verify exact counts
    cons = Consumer({
        "bootstrap.servers": kafka_broker,
        "group.id": f"exp8-eval-{run_id}",
        "auto.offset.reset": "earliest",
    })
    cons.subscribe([topic_main, topic_dlq])

    detector = ColdChainAnomalyDetector(min_temp=2.0, max_temp=8.0, window_size=10, z_threshold=3.0, roc_threshold=0.6)
    eval_us = []
    first_warning = None
    first_critical = None
    dlq_reasons = []
    main_count = 0

    deadline = time.time() + 10.0
    while time.time() < deadline and (main_count < len(baseline_temps) + len(drift_temps) or len(dlq_reasons) < len(poison_pills)):
        msg = cons.poll(0.2)
        if msg is None or msg.error():
            continue
        obj = json.loads(msg.value().decode("utf-8"))
        if msg.topic() == topic_dlq:
            dlq_reasons.append(obj["error_reason"])
        else:
            main_count += 1
            t0 = time.perf_counter()
            ev = detector.evaluate(obj["device_id"], obj["temp"])
            eval_us.append((time.perf_counter() - t0) * 1_000_000.0)
            if ev["severity"] == "WARNING" and first_warning is None:
                first_warning = ev
            if ev["severity"] == "CRITICAL" and first_critical is None:
                first_critical = ev

    cons.close()

    res = {
        "valid_sent": len(baseline_temps) + len(drift_temps),
        "valid_routed_to_main": main_count,
        "poison_pills_sent": len(poison_pills),
        "poison_pills_routed_to_dlq": len(dlq_reasons),
        "dlq_error_reasons": dlq_reasons,
        "bridge_crashes": stats_br["crashes"],
        "first_early_warning_math": first_warning,
        "first_gdp_breach_critical": first_critical,
        "math_eval_mean_microseconds": round(statistics.mean(eval_us), 2) if eval_us else None,
    }
    print(
        f"  Main={main_count}/{res['valid_sent']} | DLQ={len(dlq_reasons)}/{len(poison_pills)} | Crashes={stats_br['crashes']} | "
        f"EarlyWarn@{first_warning['temp'] if first_warning else 'None'}°C (z={first_warning['z_score'] if first_warning else None}) | "
        f"GDPBreach@{first_critical['temp'] if first_critical else 'None'}°C | MathLatency={res['math_eval_mean_microseconds']} µs"
    )
    return res


def format_summary(report):
    lines = []
    lines.append("=" * 72)
    lines.append("BÁO CÁO SỐ LIỆU THỰC NGHIỆM THẬT — HỆ THỐNG IOT MQTT + APACHE KAFKA")
    lines.append(f"Thời điểm đo (UTC): {report['exp0_env']['timestamp_utc']}")
    lines.append(f"Máy chủ: {report['exp0_env']['hostname']} | OS: {report['exp0_env']['os']} | CPU: {report['exp0_env']['cpu_count']}")
    lines.append("=" * 72)

    lines.append("\n[EXP-0] TÀI NGUYÊN CONTAINER DOCKER THỰC TẾ (docker stats --no-stream):")
    for c in report["exp0_env"]["containers"]:
        lines.append(f"  - {c['name']:15s} | CPU: {c['cpu_perc']:7s} | RAM: {c['mem_usage']:22s} ({c['mem_perc']}) | NetIO: {c['net_io']}")
    lines.append("Ổ cứng gốc (df -h /):")
    for ln in report["exp0_env"]["df_root"].splitlines():
        lines.append("  " + ln)

    lines.append("\n[EXP-1] SO SÁNH THỰC NGHIỆM MQTT QoS 0 vs QoS 1 vs QoS 2:")
    for k in ("qos_0", "qos_1", "qos_2"):
        d = report["exp1_qos"][k]
        lines.append(
            f"  - {k.upper()}: Nhận {d['received']}/{d['sent']} ({d['delivery_pct']}%) | "
            f"Tổng TG={d['total_publish_ms']} ms | Tốc độ={d['throughput_msg_per_sec']} msg/s | "
            f"ACK TB={d['publish_ack_latency']['mean_ms']} ms (P95={d['publish_ack_latency']['p95_ms']} ms) | "
            f"Pub->Sub TB={d['pub_to_sub_latency']['mean_ms']} ms"
        )

    e2 = report["exp2_pipeline"]
    lines.append("\n[EXP-2] SO SÁNH CHỈ MQTT vs FULL PIPELINE (MQTT -> BRIDGE -> KAFKA -> CONSUMER):")
    lines.append(f"  - Chỉ MQTT (Sensor->Mosquitto->Bridge): Mean={e2['mqtt_only_hop1_ms']['mean_ms']} ms | P95={e2['mqtt_only_hop1_ms']['p95_ms']} ms | Max={e2['mqtt_only_hop1_ms']['max_ms']} ms")
    lines.append(f"  - Chặng Kafka (Bridge->Kafka->Consumer): Mean={e2['bridge_to_kafka_consumer_hop2_ms']['mean_ms']} ms | P95={e2['bridge_to_kafka_consumer_hop2_ms']['p95_ms']} ms")
    lines.append(f"  - Toàn luồng End-to-End: Mean={e2['full_pipeline_e2e_ms']['mean_ms']} ms | P50={e2['full_pipeline_e2e_ms']['p50_ms']} ms | P95={e2['full_pipeline_e2e_ms']['p95_ms']} ms | Max={e2['full_pipeline_e2e_ms']['max_ms']} ms")
    lines.append(f"  - Khả năng đọc lại lịch sử (Replay): MQTT clean_session={e2['late_subscriber_replay']['mqtt_clean_session_replayed']}/{e2['sent']} vs Kafka new group={e2['late_subscriber_replay']['kafka_new_group_replayed']}/{e2['sent']}")

    e3 = report["exp3_partition_key"]
    lines.append("\n[EXP-3] SO SÁNH BẬT PARTITION KEY (device_id) vs TẮT KEY:")
    for mode in ("with_key", "without_key"):
        d = e3[mode]
        lines.append(f"  - {mode:11s}: Phân bố Partition={d['partitions_per_device']} | Tổng số lần lệch thứ tự={d['total_out_of_order']}")

    e4 = report["exp4_lwt"]
    lines.append("\n[EXP-4] KIỂM CHỨNG LWT KHI SIGKILL (kill -9):")
    lines.append(f"  - Nhận LWT OFFLINE={e4['lwt_received']} | Thời gian kích hoạt đo được={e4['measured_trigger_seconds']} s (Timeout im lặng 1.5xKeepAlive={e4['theoretical_silent_timeout_s']} s)")

    e5 = report["exp5_rebalance"]
    lines.append("\n[EXP-5] CONSUMER GROUP & REBALANCE:")
    lines.append(f"  - Phân chia ban đầu: {e5['initial_assignment']}")
    lines.append(f"  - Sau khi ngắt alert2 -> alert1 nhận: {e5['after_alert2_stopped_alert1_partitions']} trong {e5['rebalance_seconds']} s")
    lines.append(f"  - Storage Group nhận độc lập: {e5['storage_group_independent_received']}")

    if "exp6_burst_lag" in report:
        e6 = report["exp6_burst_lag"]
        lines.append("\n[EXP-6] STRESS / BURST LOAD & CONSUMER LAG BACKPRESSURE:")
        lines.append(
            f"  - Gửi {e6['sent']} tin từ {e6['num_sensors']} cảm biến ({e6['mqtt_brokers_used']} MQTT broker) trong {e6['burst_publish_ms']} ms "
            f"({e6['burst_throughput_msg_per_sec']} msg/s)"
        )
        lines.append(
            f"  - Đỉnh Consumer Lag={e6['peak_consumer_lag']} -> Xả về {e6['final_lag']} trong {e6['total_drain_seconds']} s | "
            f"Nhận={e6['consumer_received']}/{e6['sent']} (Mất={e6['loss_count']})"
        )

    if "exp7_chaos_failover" in report:
        e7 = report["exp7_chaos_failover"]
        e7a = e7["exp7a_bridge_persistent_session"]
        e7b = e7["exp7b_kafka_3broker_failover"]
        e7c = e7["exp7c_multi_mqtt_haproxy"]
        lines.append("\n[EXP-7] CHAOS / HIGH AVAILABILITY FAILOVER:")
        lines.append(
            f"  - EXP-7A (Sập Bridge/đứt WAN): Bù lại {e7a['replayed_after_reconnect']}/{e7a['sent_during_outage']} tin trong {e7a['recovery_ms']} ms | "
            f"Tổng={e7a['total_unique_received']}/30 (Mất={e7a['loss_count']})"
        )
        if e7b.get("status") == "executed":
            lines.append(
                f"  - EXP-7B (Kill {e7b['killed_container']} cụm 3-Broker RF=3/minISR=2): Brokers {e7b['initial_brokers']}->{e7b['brokers_during_outage']} | "
                f"Ghi OK={e7b['delivered_ok']}/{e7b['sent']} (Mất={e7b['loss_count']}) | MaxWrite={e7b['write_latency_ms']['max_ms']} ms"
            )
        else:
            lines.append(f"  - EXP-7B (Kafka 3-Broker Failover): {e7b.get('status')}")
        if e7c.get("status") == "executed":
            lines.append(
                f"  - EXP-7C (Đa chi nhánh 2 MQTT + HAProxy): HCM={e7c['site_hcm_received']}, HN={e7c['site_hn_received']}, "
                f"HAProxy sent={e7c['haproxy_published']}"
            )
        else:
            lines.append(f"  - EXP-7C (Multi-MQTT / HAProxy): {e7c.get('status')}")

    if "exp8_dlq_math" in report:
        e8 = report["exp8_dlq_math"]
        fw = e8["first_early_warning_math"]
        fc = e8["first_gdp_breach_critical"]
        lines.append("\n[EXP-8] DEAD LETTER QUEUE (POISON PILL) & TOÁN THỐNG KÊ (KHO LẠNH 2–8°C):")
        lines.append(
            f"  - Luồng chính nhận={e8['valid_routed_to_main']}/{e8['valid_sent']} | Lọc Poison Pill sang DLQ={e8['poison_pills_routed_to_dlq']}/{e8['poison_pills_sent']} | "
            f"Bridge Crash={e8['bridge_crashes']}"
        )
        lines.append(
            f"  - Cảnh báo sớm Toán học (Z-Score/Drift): {fw['temp'] if fw else None}°C (z={fw['z_score'] if fw else None}, dT={fw['delta_temp'] if fw else None}) "
            f"| Vi phạm cứng GDP (>8°C): {fc['temp'] if fc else None}°C | Tốc độ xử lý toán={e8['math_eval_mean_microseconds']} µs/mẫu"
        )
    lines.append("=" * 72)
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description="Chạy bộ thực nghiệm đo đạc thật (EXP-0 đến EXP-8) cho IoT MQTT + Kafka HA")
    parser.add_argument("--mqtt-host", default="localhost", help="IP máy chủ MQTT Broker 1 (hoặc VM-1 Edge Private IP)")
    parser.add_argument("--mqtt-port", type=int, default=1883, help="Cổng MQTT Broker 1 (HCM)")
    parser.add_argument("--mqtt-port-2", type=int, default=0, help="Cổng MQTT Broker 2 (HN, vd: 1884; 0 = bỏ qua)")
    parser.add_argument("--haproxy-port", type=int, default=0, help="Cổng HAProxy MQTT LB (vd: 1880; 0 = bỏ qua)")
    parser.add_argument("--kafka-broker", default="localhost:9092", help="Kafka Bootstrap Servers (vd: localhost:9092,localhost:9093,localhost:9094)")
    parser.add_argument("--kafka-kill-container", default="iot-kafka-2", help="Tên container Kafka để test docker kill ở EXP-7B")
    parser.add_argument("--count", type=int, default=100, help="Số bản tin mỗi phép đo cơ bản (mặc định: 100)")
    parser.add_argument("--burst-count", type=int, default=1000, help="Số bản tin cho EXP-6 Stress/Burst (mặc định: 1000)")
    args = parser.parse_args()

    report = {
        "exp0_env": exp0_environment(),
        "exp1_qos": exp1_mqtt_qos(args.mqtt_host, args.mqtt_port, count=args.count),
        "exp2_pipeline": exp2_mqtt_vs_kafka_pipeline(args.mqtt_host, args.mqtt_port, args.kafka_broker, count=args.count),
        "exp3_partition_key": exp3_partition_key_comparison(args.kafka_broker, per_sensor=30),
        "exp4_lwt": exp4_lwt_sigkill(args.mqtt_host, args.mqtt_port, keepalive=10),
        "exp5_rebalance": exp5_consumer_group_rebalance(args.kafka_broker),
        "exp6_burst_lag": exp6_burst_consumer_lag(
            args.mqtt_host, args.mqtt_port, args.kafka_broker, total_msgs=args.burst_count, num_sensors=10, slow_ms=2.0, mqtt_port_2=args.mqtt_port_2
        ),
        "exp7_chaos_failover": exp7_chaos_failover(
            args.mqtt_host, args.mqtt_port, args.kafka_broker, mqtt_port_2=args.mqtt_port_2, haproxy_port=args.haproxy_port, kafka_kill_container=args.kafka_kill_container
        ),
        "exp8_dlq_math": exp8_dlq_and_math_anomaly(args.mqtt_host, args.mqtt_port, args.kafka_broker),
    }

    with open("evidence_results.json", "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)

    summary = format_summary(report)
    with open("evidence_summary.txt", "w", encoding="utf-8") as f:
        f.write(summary + "\n")

    print("\n" + summary)
    print("\n[DONE] Đã lưu kết quả vào evidence_results.json và evidence_summary.txt")


if __name__ == "__main__":
    main()
