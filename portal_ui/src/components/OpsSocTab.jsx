import React, { useEffect, useState } from "react";
import {
  Flame,
  KeyRound,
  Lock,
  Play,
  Radio,
  RefreshCw,
  ShieldAlert,
  ShieldCheck,
  Square,
  Terminal,
  Zap,
  CheckCircle2,
  XCircle,
} from "lucide-react";
import { apiRequest } from "../api";

export default function OpsSocTab({ user, notify, onRefreshDashboard }) {
  const [sshStats, setSshStats] = useState(null);
  const [opsStatus, setOpsStatus] = useState(null);
  const [scriptOutput, setScriptOutput] = useState(null);
  const [mqttOutput, setMqttOutput] = useState(null);
  const [busyKey, setBusyKey] = useState("");

  async function loadSocAndOps() {
    if (user.role !== "admin") return;
    try {
      const [ssh, st] = await Promise.all([
        apiRequest("/api/ops/ssh-bots"),
        apiRequest("/api/ops/status"),
      ]);
      setSshStats(ssh);
      setOpsStatus(st);
    } catch (err) {
      notify(err.message, "error");
    }
  }

  useEffect(() => {
    loadSocAndOps();
  }, [user.username]);

  async function handleBridge(action) {
    setBusyKey(`bridge_${action}`);
    try {
      const res = await apiRequest(`/api/ops/bridge/${action}`, { method: "POST" });
      notify(res.message, "success");
      await loadSocAndOps();
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusyKey("");
    }
  }

  async function runScript(script, label) {
    setBusyKey(script);
    try {
      const res = await apiRequest("/api/ops/run", {
        method: "POST",
        body: { script },
      });
      setScriptOutput({ label, ...res });
      notify(
        `${label}: ${res.exit_code === 0 ? "PASS" : `Exit ${res.exit_code}`} (${res.elapsed_ms} ms)`,
        res.exit_code === 0 ? "success" : "error"
      );
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusyKey("");
    }
  }

  async function triggerMqtt(scenario, label) {
    setBusyKey(scenario);
    try {
      const res = await apiRequest("/api/ops/mqtt-trigger", {
        method: "POST",
        body: { scenario },
      });
      setMqttOutput({ label, ...res });
      notify(
        res.bridge_running
          ? `${label}: Đã bắn MQTTS TLSv1.3 (${res.elapsed_ms} ms) → đang đẩy vào Kafka & Dashboard!`
          : `${label}: Đã bắn MQTTS TLSv1.3 (Lưu ý: bật Bridge để đồng bộ sang Kafka!)`,
        "success"
      );
      setTimeout(() => {
        loadSocAndOps();
        if (onRefreshDashboard) onRefreshDashboard();
      }, 1500);
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusyKey("");
    }
  }

  if (user.role !== "admin") {
    return (
      <div className="bg-slate-900 border border-rose-500/30 rounded-2xl p-8 text-center">
        <Lock className="w-8 h-8 text-rose-400 mx-auto mb-2" />
        <h3 className="text-base font-bold text-white">Khu vực Cloud Ops & SOC (Độc quyền Admin)</h3>
        <p className="text-xs text-slate-400 mt-1">
          Theo nguyên tắc <strong>Least Privilege</strong>, chỉ <code>admin_ops</code> được xem nhật ký phòng thủ SSH và vận hành script kiểm chứng hạ tầng.
        </p>
      </div>
    );
  }

  const bridge = opsStatus?.bridge || {};

  return (
    <div className="space-y-6">
      {/* SECTION 1: SOC SSH BRUTE-FORCE BOT MONITOR */}
      <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h2 className="text-base font-bold text-white flex items-center gap-2">
              <ShieldAlert className="w-5 h-5 text-rose-400" />
              SOC — Giám sát Bot Dò SSH Thực tế trên Azure VM-2 (/var/log/auth.log — Read-Only)
            </h2>
            <p className="text-xs text-slate-400 mt-0.5">
              Đọc trực tiếp nhật ký <code>sshd</code> từ máy chủ Azure ở chế độ <code>:ro</code> (group <code>adm</code>, non-root <code>iotuser</code>).
              {sshStats?.files_scanned?.length ? ` Đã quét: ${sshStats.files_scanned.join(", ")}` : ""}
            </p>
          </div>
          <button
            onClick={loadSocAndOps}
            className="px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs font-semibold text-slate-200 flex items-center gap-1.5"
          >
            <RefreshCw className="w-3.5 h-3.5" /> Quét lại auth.log
          </button>
        </div>

        {/* 4 SOC KPI Cards */}
        <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
          <StatCard
            label="Tổng lượt Bot SSH bị chặn"
            value={sshStats?.total_blocked_attempts ?? "—"}
            sub={`Riêng auth.log hiện tại: ${sshStats?.current_log_attempts ?? 0}`}
            accent="text-rose-400"
          />
          <StatCard
            label="Số IP tấn công duy nhất"
            value={sshStats?.unique_attacker_ips ?? "—"}
            sub="Quét cổng 22 từ Internet"
            accent="text-amber-300"
          />
          <StatCard
            label="Đăng nhập Mật khẩu thành công"
            value={sshStats?.accepted_password_logins ?? 0}
            sub="Tắt PasswordAuth (SSH Key only)"
            accent="text-emerald-400"
          />
          <StatCard
            label="Đăng nhập SSH Key hợp lệ"
            value={sshStats?.accepted_publickey_logins ?? "—"}
            sub="Accepted publickey (serious)"
            accent="text-sky-300"
          />
        </div>

        {/* Top Attacker IPs + Top Targeted Usernames */}
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
          <div className="bg-slate-950/70 border border-slate-800 rounded-xl p-4">
            <h3 className="text-xs font-bold uppercase tracking-wider text-rose-300 mb-2.5 flex items-center gap-1.5">
              <Flame className="w-3.5 h-3.5" /> Top IP Tấn công Brute-Force nhiều nhất
            </h3>
            {sshStats?.top_ips?.length ? (
              <div className="space-y-1.5">
                {sshStats.top_ips.slice(0, 6).map((item) => (
                  <div key={item.ip} className="flex items-center justify-between text-xs font-mono bg-slate-900 px-3 py-1.5 rounded">
                    <span className="text-slate-200">{item.ip}</span>
                    <span className="text-rose-300 font-bold">{item.count} lượt chặn</span>
                  </div>
                ))}
              </div>
            ) : (
              <div className="text-xs text-slate-500">Chưa ghi nhận IP tấn công trong file hiện tại.</div>
            )}
          </div>

          <div className="bg-slate-950/70 border border-slate-800 rounded-xl p-4">
            <h3 className="text-xs font-bold uppercase tracking-wider text-amber-300 mb-2.5 flex items-center gap-1.5">
              <KeyRound className="w-3.5 h-3.5" /> Top Username bị Bot dò nhiều nhất
            </h3>
            {sshStats?.top_usernames?.length ? (
              <div className="flex flex-wrap gap-2">
                {sshStats.top_usernames.map((item) => (
                  <span
                    key={item.username}
                    className="text-xs font-mono px-2.5 py-1 rounded-lg bg-slate-900 border border-slate-800 text-slate-200"
                  >
                    {item.username} <strong className="text-amber-300">×{item.count}</strong>
                  </span>
                ))}
              </div>
            ) : (
              <div className="text-xs text-slate-500">Chưa ghi nhận username bị dò trong file hiện tại.</div>
            )}
          </div>
        </div>

        {/* Live Raw SSH Bot Log Feed */}
        <div className="bg-slate-950 border border-slate-800 rounded-xl p-3">
          <div className="text-[11px] font-mono text-slate-400 mb-2 flex items-center justify-between">
            <span>Nhật ký Bot SSH bị chặn mới nhất (tối đa 35 dòng):</span>
            <span className="text-emerald-400">Read-Only Mount (:ro)</span>
          </div>
          <div className="max-h-52 overflow-y-auto font-mono text-[11px] space-y-1">
            {sshStats?.recent_events?.length ? (
              sshStats.recent_events.map((ev, idx) => (
                <div key={idx} className="text-slate-300 break-all leading-relaxed border-b border-slate-900 pb-1">
                  <span className="text-rose-400 font-bold">[{ev.kind}]</span>{" "}
                  <span className="text-amber-300">{ev.ip}</span>{" "}
                  <span className="text-sky-300">user={ev.username}</span>{" "}
                  <span className="text-slate-500">— {ev.raw}</span>
                </div>
              ))
            ) : (
              <div className="text-slate-500 py-2">
                {sshStats?.note || "Không có dòng tấn công mới trong auth.log."}
              </div>
            )}
          </div>
        </div>
      </div>

      {/* SECTION 2: LIVE MQTTS TLSv1.3 BRIDGE & SCENARIO TRIGGERS */}
      <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h2 className="text-base font-bold text-white flex items-center gap-2">
              <Radio className="w-5 h-5 text-sky-400" />
              Điều khiển Luồng MQTTS TLSv1.3 Thực tế (VM-1 Edge → Bridge → Kafka 3-Broker → Portal)
            </h2>
            <p className="text-xs text-slate-400 mt-0.5">
              Bật Bridge & bắn trực tiếp bản tin mã hóa TLSv1.3 thật tới VM-1 (<code>{opsStatus?.edge_host || "74.176.209.42"}</code>) ngay trên Web, không cần mở nhiều cửa sổ Terminal.
            </p>
          </div>
          <div className="flex items-center gap-2">
            <span
              className={`text-xs font-bold px-3 py-1 rounded-full border ${
                bridge.running
                  ? "bg-emerald-500/15 border-emerald-500/40 text-emerald-300"
                  : "bg-slate-800 border-slate-700 text-slate-400"
              }`}
            >
              Bridge: {bridge.running ? `RUNNING (PID ${bridge.pid})` : "STOPPED"}
            </span>
            {bridge.running ? (
              <button
                disabled={Boolean(busyKey)}
                onClick={() => handleBridge("stop")}
                className="px-3 py-1.5 rounded-lg bg-rose-500/20 hover:bg-rose-500/30 border border-rose-500/40 text-rose-200 text-xs font-bold flex items-center gap-1.5"
              >
                <Square className="w-3.5 h-3.5" /> Dừng Bridge
              </button>
            ) : (
              <button
                disabled={Boolean(busyKey)}
                onClick={() => handleBridge("start")}
                className="px-3 py-1.5 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-slate-950 text-xs font-bold flex items-center gap-1.5"
              >
                <Play className="w-3.5 h-3.5" /> Bật Bridge MQTTS
              </button>
            )}
          </div>
        </div>

        {/* 4 One-Click Live MQTTS Triggers */}
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-2.5">
          <button
            disabled={Boolean(busyKey)}
            onClick={() => triggerMqtt("normal_batch", "Gửi 5 mẫu chuẩn GDP (HCM & HN)")}
            className="p-3 rounded-xl bg-sky-500/15 hover:bg-sky-500/25 border border-sky-500/40 text-left transition disabled:opacity-50"
          >
            <div className="text-xs font-bold text-sky-200 flex items-center gap-1.5">
              <Zap className="w-3.5 h-3.5" /> Gửi 5 mẫu GDP chuẩn
            </div>
            <div className="text-[11px] text-slate-400 mt-0.5">hcm-fridge-01 & hn-fridge-01 (TLSv1.3)</div>
          </button>

          <button
            disabled={Boolean(busyKey)}
            onClick={() => triggerMqtt("overtemp_spike", "Bơm quá nhiệt 9.5°C (P1 Critical)")}
            className="p-3 rounded-xl bg-rose-500/15 hover:bg-rose-500/25 border border-rose-500/40 text-left transition disabled:opacity-50"
          >
            <div className="text-xs font-bold text-rose-200 flex items-center gap-1.5">
              <Zap className="w-3.5 h-3.5" /> Bơm Quá nhiệt 9.5°C
            </div>
            <div className="text-[11px] text-slate-400 mt-0.5">Kích hoạt sự cố P1 + Auto-Hold</div>
          </button>

          <button
            disabled={Boolean(busyKey)}
            onClick={() => triggerMqtt("poison_pill_dlq", "Bơm gói rác vào DLQ")}
            className="p-3 rounded-xl bg-violet-500/15 hover:bg-violet-500/25 border border-violet-500/40 text-left transition disabled:opacity-50"
          >
            <div className="text-xs font-bold text-violet-200 flex items-center gap-1.5">
              <Zap className="w-3.5 h-3.5" /> Bơm Gói rác (DLQ)
            </div>
            <div className="text-[11px] text-slate-400 mt-0.5">Poison Pill → iot.temperature.dlq</div>
          </button>

          <button
            disabled={Boolean(busyKey)}
            onClick={() => triggerMqtt("lwt_disconnect", "Mô phỏng sập nguồn LWT")}
            className="p-3 rounded-xl bg-orange-500/15 hover:bg-orange-500/25 border border-orange-500/40 text-left transition disabled:opacity-50"
          >
            <div className="text-xs font-bold text-orange-200 flex items-center gap-1.5">
              <Zap className="w-3.5 h-3.5" /> Phát LWT OFFLINE
            </div>
            <div className="text-[11px] text-slate-400 mt-0.5">Cảnh báo mất điện tủ hcm-fridge-01</div>
          </button>
        </div>

        {mqttOutput && (
          <div className="p-3 rounded-xl bg-slate-950 border border-sky-500/30 text-xs font-mono text-sky-200 space-y-1">
            <div className="text-slate-400">
              [{mqttOutput.label}] hoàn tất trong {mqttOutput.elapsed_ms} ms:
            </div>
            {mqttOutput.details.map((line, i) => (
              <div key={i}>▸ {line}</div>
            ))}
          </div>
        )}

        {/* Live Bridge Console Logs */}
        {bridge.recent_logs?.length > 0 && (
          <div className="bg-slate-950 border border-slate-800 rounded-xl p-3">
            <div className="text-[11px] font-mono text-slate-400 mb-1.5 flex items-center justify-between">
              <span>Live Bridge Output (bridge.py):</span>
              <button onClick={loadSocAndOps} className="text-sky-400 hover:underline">
                Cập nhật log
              </button>
            </div>
            <pre className="max-h-36 overflow-y-auto text-[11px] font-mono text-emerald-300/90 whitespace-pre-wrap">
              {bridge.recent_logs.slice(-25).join("\n")}
            </pre>
          </div>
        )}
      </div>

      {/* SECTION 3: ALLOWLISTED SCRIPT RUNNER (EXP-9, UNIT TESTS, KAFKA OFFSETS) */}
      <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5 space-y-4">
        <div>
          <h2 className="text-base font-bold text-white flex items-center gap-2">
            <Terminal className="w-5 h-5 text-emerald-400" />
            Allowlisted Verification Console (Chạy Kịch bản Kiểm chứng 1-Click — Không mở Shell tự do)
          </h2>
          <p className="text-xs text-slate-400 mt-0.5">
            Chỉ cho phép chạy các script được phê duyệt cứng trong Backend và tự động ghi nhật ký vào chuỗi SHA-256 Audit Trail.
          </p>
        </div>

        <div className="flex flex-wrap gap-2.5">
          <button
            disabled={Boolean(busyKey)}
            onClick={() => runScript("exp9_security_audit", "EXP-9 Bảo mật 3 lớp MQTTS + Auth + ACL")}
            className="px-4 py-2.5 rounded-xl bg-emerald-500 hover:bg-emerald-400 disabled:opacity-50 text-slate-950 text-xs font-bold flex items-center gap-2"
          >
            <ShieldCheck className="w-4 h-4" />
            {busyKey === "exp9_security_audit" ? "Đang chạy EXP-9 (~5s)..." : "Chạy EXP-9 (Bảo mật 3 lớp TLSv1.3 + ACL)"}
          </button>

          <button
            disabled={Boolean(busyKey)}
            onClick={() => runScript("kafka_topic_offsets", "Kiểm tra Kafka 3-Broker Topics & Offsets")}
            className="px-4 py-2.5 rounded-xl bg-sky-500/20 hover:bg-sky-500/30 border border-sky-500/40 disabled:opacity-50 text-sky-200 text-xs font-bold flex items-center gap-2"
          >
            <Terminal className="w-4 h-4" />
            {busyKey === "kafka_topic_offsets" ? "Đang đọc Kafka..." : "Xem Kafka Topics & Offsets"}
          </button>

          <button
            disabled={Boolean(busyKey)}
            onClick={() => runScript("unit_tests", "Unit Tests Pipeline (DLQ + Z-Score + Multi-Broker)")}
            className="px-4 py-2.5 rounded-xl bg-slate-800 hover:bg-slate-700 disabled:opacity-50 text-slate-100 text-xs font-bold flex items-center gap-2"
          >
            <CheckCircle2 className="w-4 h-4 text-emerald-400" />
            {busyKey === "unit_tests" ? "Đang chạy test..." : "Chạy Unit Tests (9/9 Pipeline)"}
          </button>
        </div>

        {scriptOutput && (
          <div className="bg-slate-950 border border-slate-800 rounded-xl p-4">
            <div className="flex items-center justify-between text-xs mb-2 pb-2 border-b border-slate-800">
              <span className="font-semibold text-white flex items-center gap-1.5">
                {scriptOutput.exit_code === 0 ? (
                  <CheckCircle2 className="w-4 h-4 text-emerald-400" />
                ) : (
                  <XCircle className="w-4 h-4 text-rose-400" />
                )}
                {scriptOutput.label}
              </span>
              <span className="font-mono text-slate-400">
                exit={scriptOutput.exit_code} • {scriptOutput.elapsed_ms} ms
              </span>
            </div>
            <pre className="text-xs font-mono text-emerald-300 whitespace-pre-wrap overflow-x-auto max-h-80 overflow-y-auto leading-relaxed">
              {scriptOutput.stdout}
            </pre>
          </div>
        )}
      </div>
    </div>
  );
}

function StatCard({ label, value, sub, accent = "text-white" }) {
  return (
    <div className="bg-slate-950/70 border border-slate-800 rounded-xl p-3.5">
      <div className="text-[11px] text-slate-400 font-medium">{label}</div>
      <div className={`text-2xl font-bold font-mono mt-1 ${accent}`}>{value}</div>
      <div className="text-[11px] text-slate-500 mt-0.5">{sub}</div>
    </div>
  );
}
