import React, { useEffect, useState } from "react";
import { Lock, Play, RefreshCw, Square } from "lucide-react";
import { apiRequest } from "../api";

export default function OpsSocTab({ user, notify, onRefreshDashboard }) {
  const [sshStats, setSshStats] = useState(null);
  const [opsStatus, setOpsStatus] = useState(null);
  const [scriptOutput, setScriptOutput] = useState(null);
  const [mqttOutput, setMqttOutput] = useState(null);
  const [selectedScenario, setSelectedScenario] = useState("normal_batch");
  const [selectedScript, setSelectedScript] = useState("exp9_security_audit");
  const [busyKey, setBusyKey] = useState("");

  async function loadSocAndOps() {
    if (user.role !== "admin") return;
    try {
      const [ssh, st] = await Promise.all([apiRequest("/api/ops/ssh-bots"), apiRequest("/api/ops/status")]);
      setSshStats(ssh);
      setOpsStatus(st);
    } catch (err) {
      notify(err.message, "error");
    }
  }

  useEffect(() => {
    loadSocAndOps();
  }, [user.username]);

  async function handleLiveFeed(action) {
    setBusyKey(`feed_${action}`);
    try {
      const res = await apiRequest(`/api/ops/live-feed/${action}`, { method: "POST" });
      notify(res.message, "success");
      await loadSocAndOps();
      if (action === "start" && onRefreshDashboard) {
        setTimeout(() => onRefreshDashboard(), 1800);
      }
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusyKey("");
    }
  }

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

  async function runSelectedScript() {
    const labels = {
      exp9_security_audit: "EXP-9 Bảo mật 3 lớp MQTTS TLSv1.3, Auth và ACL",
      kafka_topic_offsets: "Kiểm tra Kafka 3-Broker Topics và Offsets",
      unit_tests: "Unit Tests Pipeline (9/9 DLQ, Z-Score và Multi-Broker)",
    };
    const label = labels[selectedScript] || selectedScript;
    setBusyKey(selectedScript);
    try {
      const res = await apiRequest("/api/ops/run", {
        method: "POST",
        body: { script: selectedScript },
      });
      setScriptOutput({ label, ...res });
      notify(
        `${label}: ${res.exit_code === 0 ? "Đạt" : `Lỗi ${res.exit_code}`} (${res.elapsed_ms} ms).`,
        res.exit_code === 0 ? "success" : "error"
      );
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusyKey("");
    }
  }

  async function runSelectedMqttScenario() {
    const labels = {
      normal_batch: "Gửi 5 mẫu nhiệt độ chuẩn GDP (HCM và HN)",
      overtemp_spike: "Bơm sự cố quá nhiệt 9.5°C (kích hoạt P1)",
      poison_pill_dlq: "Bơm gói rác Poison Pill vào DLQ",
      lwt_disconnect: "Phát tín hiệu mất điện LWT OFFLINE",
    };
    const label = labels[selectedScenario] || selectedScenario;
    setBusyKey(selectedScenario);
    try {
      const res = await apiRequest("/api/ops/mqtt-trigger", {
        method: "POST",
        body: { scenario: selectedScenario },
      });
      setMqttOutput({ label, ...res });
      notify(
        res.bridge_running
          ? `${label}: đã gửi qua MQTTS TLSv1.3 (${res.elapsed_ms} ms) sang Kafka và Dashboard.`
          : `${label}: đã gửi tới VM-1 Edge. Bật Bridge để đồng bộ vào Kafka.`,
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
      <div className="bg-white border border-[var(--border-hairline)] rounded-xl p-10 text-center">
        <Lock className="w-7 h-7 text-[var(--danger)] mx-auto mb-3" />
        <h2 className="text-xl font-bold text-[var(--ink-primary)]">Khu vực vận hành Cloud và SOC (độc quyền Admin)</h2>
        <p className="text-[15px] text-[var(--ink-muted)] mt-1">
          Chỉ quản trị viên <code>admin_ops</code> mới được xem nhật ký phòng thủ SSH và điều khiển tác vụ hạ tầng.
        </p>
      </div>
    );
  }

  const bridge = opsStatus?.bridge || {};
  const liveFeed = opsStatus?.live_feed || {};

  return (
    <div className="space-y-8">
      {/* Section 1: SOC SSH Brute-Force Bot Monitor */}
      <section className="bg-white border border-[var(--border-hairline)] rounded-xl overflow-hidden">
        <div className="px-6 py-5 border-b border-[var(--border-hairline)] flex flex-wrap items-center justify-between gap-3">
          <div>
            <h1 className="text-2xl font-extrabold tracking-[-0.025em] text-[var(--ink-primary)]">
              Giám sát phòng thủ SSH và vận hành Cloud SOC
            </h1>
            <p className="text-[15px] text-[var(--ink-muted)] mt-1">
              Đọc trực tiếp nhật ký <code>/var/log/auth.log</code> trên Azure VM-2 ở chế độ chỉ đọc (read-only, non-root).
            </p>
          </div>
          <button
            onClick={loadSocAndOps}
            className="px-3.5 py-2 rounded-lg border border-[var(--border-strong)] hover:bg-[var(--bg-subtle)] text-[13px] font-semibold text-[var(--ink-secondary)] inline-flex items-center gap-1.5 clinical-transition"
          >
            <RefreshCw className="w-3.5 h-3.5" /> Quét lại nhật ký SSH
          </button>
        </div>

        {/* 4 SOC KPI Ledger */}
        <div className="grid grid-cols-2 lg:grid-cols-4 divide-y lg:divide-y-0 lg:divide-x divide-[var(--border-hairline)] border-b border-[var(--border-hairline)]">
          <SocMetric
            label="Tổng lượt bot SSH bị chặn"
            value={sshStats?.total_blocked_attempts ?? "..."}
            note={`Trong auth.log hiện tại: ${sshStats?.current_log_attempts ?? 0}`}
            tone="text-[var(--danger)]"
          />
          <SocMetric
            label="Số IP tấn công duy nhất"
            value={sshStats?.unique_attacker_ips ?? "..."}
            note="Quét cổng 22 từ Internet"
            tone="text-[var(--warn)]"
          />
          <SocMetric
            label="Đăng nhập mật khẩu lọt qua"
            value={sshStats?.accepted_password_logins ?? 0}
            note="Đã tắt PasswordAuth"
            tone="text-[var(--safe)]"
          />
          <SocMetric
            label="Đăng nhập SSH Key hợp lệ"
            value={sshStats?.accepted_publickey_logins ?? "..."}
            note="Accepted publickey (serious)"
            tone="text-[var(--accent)]"
          />
        </div>

        {/* Top Attackers & Usernames */}
        <div className="grid grid-cols-1 lg:grid-cols-2 divide-y lg:divide-y-0 lg:divide-x divide-[var(--border-hairline)] border-b border-[var(--border-hairline)]">
          <div className="p-6">
            <h2 className="text-base font-bold text-[var(--ink-primary)] mb-3">
              Danh sách IP tấn công brute-force nhiều nhất
            </h2>
            {sshStats?.top_ips?.length ? (
              <div className="divide-y divide-[var(--border-hairline)] text-[13px]">
                {sshStats.top_ips.slice(0, 6).map((item) => (
                  <div key={item.ip} className="py-2 flex items-center justify-between">
                    <span className="font-mono font-medium text-[var(--ink-primary)]">{item.ip}</span>
                    <span className="font-bold tabular-nums text-[var(--danger)]">{item.count} lượt chặn</span>
                  </div>
                ))}
              </div>
            ) : (
              <p className="text-[13px] text-[var(--ink-muted)]">Chưa có IP tấn công trong tệp nhật ký.</p>
            )}
          </div>

          <div className="p-6">
            <h2 className="text-base font-bold text-[var(--ink-primary)] mb-3">
              Tên tài khoản bị bot dò mật khẩu nhiều nhất
            </h2>
            {sshStats?.top_usernames?.length ? (
              <div className="divide-y divide-[var(--border-hairline)] text-[13px]">
                {sshStats.top_usernames.slice(0, 6).map((item) => (
                  <div key={item.username} className="py-2 flex items-center justify-between">
                    <span className="font-mono font-medium text-[var(--ink-primary)]">{item.username}</span>
                    <span className="font-semibold tabular-nums text-[var(--warn)]">{item.count} lần thử</span>
                  </div>
                ))}
              </div>
            ) : (
              <p className="text-[13px] text-[var(--ink-muted)]">Chưa có dữ liệu username bị dò.</p>
            )}
          </div>
        </div>

        {/* Raw SSH Log Terminal (Legitimate Code/Log Viewer uses Deep Marine + JetBrains Mono) */}
        <div className="p-6">
          <div className="flex items-center justify-between text-[13px] mb-2">
            <span className="font-semibold text-[var(--ink-secondary)]">
              Nhật ký bot SSH bị chặn mới nhất (tối đa 35 dòng)
            </span>
            <span className="text-[var(--ink-muted)]">
              Tệp nguồn: {sshStats?.files_scanned?.join(", ") || "chưa gắn mount"}
            </span>
          </div>
          <div className="bg-[var(--bg-marine)] text-slate-200 rounded-lg p-4 max-h-56 overflow-y-auto font-mono text-[12px] space-y-1.5">
            {sshStats?.recent_events?.length ? (
              sshStats.recent_events.map((ev, idx) => (
                <div key={idx} className="break-all leading-relaxed border-b border-white/10 pb-1">
                  <span className="text-rose-300 font-semibold">[{ev.kind}]</span>{" "}
                  <span className="text-amber-300">{ev.ip}</span>{" "}
                  <span className="text-sky-300">user={ev.username}</span>{" "}
                  <span className="text-slate-400">{ev.raw}</span>
                </div>
              ))
            ) : (
              <div className="text-slate-400">{sshStats?.note || "Không có bản ghi tấn công mới."}</div>
            )}
          </div>
        </div>
      </section>

      {/* Section 2: Managed MQTTS TLSv1.3 Bridge & Allowlisted Verification Console */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        {/* Left: Live MQTTS Bridge & Real Scenario Trigger */}
        <section className="bg-white border border-[var(--border-hairline)] rounded-xl p-6 space-y-5">
          <div className="flex items-start justify-between gap-3 pb-4 border-b border-[var(--border-hairline)]">
            <div>
              <h2 className="text-lg font-bold text-[var(--ink-primary)]">
                Điều khiển luồng MQTTS TLSv1.3 thực tế
              </h2>
              <p className="text-[13px] text-[var(--ink-muted)] mt-1">
                Kết nối VM-1 Edge ({opsStatus?.edge_host || "74.176.209.42"}) sang cụm Kafka 3-Broker trên VM-2.
              </p>
            </div>
            {bridge.running ? (
              <button
                disabled={Boolean(busyKey)}
                onClick={() => handleBridge("stop")}
                className="px-3.5 py-2 rounded-lg border border-rose-300 bg-[var(--danger-tint)] text-[var(--danger)] text-[13px] font-semibold inline-flex items-center gap-1.5 shrink-0 clinical-transition"
              >
                <Square className="w-3.5 h-3.5" /> Dừng Bridge (PID {bridge.pid})
              </button>
            ) : (
              <button
                disabled={Boolean(busyKey)}
                onClick={() => handleBridge("start")}
                className="px-3.5 py-2 rounded-lg bg-[var(--safe)] hover:bg-teal-800 text-white text-[13px] font-semibold inline-flex items-center gap-1.5 shrink-0 clinical-transition"
              >
                <Play className="w-3.5 h-3.5" /> Bật Bridge
              </button>
            )}
          </div>

          {/* Continuous Live MQTTS Sensor Feed Toggle */}
          <div className="p-4 rounded-lg bg-[var(--bg-canvas)] border border-[var(--border-hairline)] flex flex-wrap items-center justify-between gap-3">
            <div>
              <div className="text-[14px] font-bold text-[var(--ink-primary)] flex items-center gap-2">
                <span
                  className={`inline-block w-2.5 h-2.5 rounded-full ${
                    liveFeed.running ? "bg-[var(--safe)] animate-pulse" : "bg-slate-400"
                  }`}
                />
                Cảm biến live liên tục (3 tủ · {liveFeed.interval_sec || 3}s/chu kỳ)
              </div>
              <div className="text-[12.5px] text-[var(--ink-muted)] mt-0.5 tabular-nums">
                {liveFeed.running
                  ? `Đang phát MQTTS TLSv1.3 thật (hcm-fridge-01/02, hn-fridge-01) · Đã gửi: ${liveFeed.messages_sent || 0} bản tin`
                  : "Tự động bật Bridge và phát nhiệt độ thật liên tục sang Kafka → Dashboard SSE."}
              </div>
            </div>
            {liveFeed.running ? (
              <button
                disabled={Boolean(busyKey)}
                onClick={() => handleLiveFeed("stop")}
                className="px-3.5 py-2 rounded-lg border border-rose-300 bg-[var(--danger-tint)] text-[var(--danger)] text-[13px] font-semibold inline-flex items-center gap-1.5 shrink-0 clinical-transition"
              >
                <Square className="w-3.5 h-3.5" /> Dừng cảm biến live
              </button>
            ) : (
              <button
                disabled={Boolean(busyKey)}
                onClick={() => handleLiveFeed("start")}
                className="px-3.5 py-2 rounded-lg bg-[var(--accent)] hover:bg-[var(--accent-hover)] text-white text-[13px] font-semibold inline-flex items-center gap-1.5 shrink-0 clinical-transition"
              >
                <Play className="w-3.5 h-3.5" /> Bật cảm biến live
              </button>
            )}
          </div>

          <div className="space-y-3">
            <label htmlFor="mqtt-scenario-select" className="block text-[13px] font-semibold text-[var(--ink-secondary)]">
              Chọn kịch bản bắn bản tin thật qua MQTTS TLSv1.3
            </label>
            <div className="flex flex-col sm:flex-row gap-2.5">
              <select
                id="mqtt-scenario-select"
                value={selectedScenario}
                onChange={(e) => setSelectedScenario(e.target.value)}
                className="flex-1 px-3 py-2.5 bg-[var(--bg-canvas)] border border-[var(--border-strong)] rounded-lg text-[14px] text-[var(--ink-primary)] focus:outline-none focus:border-[var(--accent)]"
              >
                <option value="normal_batch">Gửi 5 mẫu GDP chuẩn (hcm-fridge-01 và hn-fridge-01)</option>
                <option value="overtemp_spike">Bơm quá nhiệt 9.5°C (kích hoạt P1 và Auto-Hold)</option>
                <option value="poison_pill_dlq">Bơm gói rác Poison Pill vào Dead Letter Queue</option>
                <option value="lwt_disconnect">Phát tín hiệu sập nguồn LWT OFFLINE</option>
              </select>
              <button
                disabled={Boolean(busyKey)}
                onClick={runSelectedMqttScenario}
                className="px-4 py-2.5 rounded-lg bg-[var(--accent)] hover:bg-[var(--accent-hover)] disabled:opacity-50 text-white text-[14px] font-semibold shrink-0 clinical-transition"
              >
                {busyKey === selectedScenario ? "Đang gửi..." : "Thực thi ngay"}
              </button>
            </div>
          </div>

          {mqttOutput && (
            <div className="p-3.5 rounded-lg bg-[var(--bg-canvas)] border border-[var(--border-hairline)] text-[13px] space-y-1">
              <div className="font-semibold text-[var(--ink-primary)]">
                {mqttOutput.label} ({mqttOutput.elapsed_ms} ms)
              </div>
              {mqttOutput.details.map((line, i) => (
                <div key={i} className="font-mono text-[12px] text-[var(--ink-secondary)]">
                  {line}
                </div>
              ))}
            </div>
          )}

          {bridge.recent_logs?.length > 0 && (
            <div>
              <div className="text-[13px] font-semibold text-[var(--ink-secondary)] mb-1.5">
                Nhật ký trực tiếp của bridge.py
              </div>
              <pre className="bg-[var(--bg-marine)] text-teal-200 rounded-lg p-3.5 max-h-40 overflow-y-auto font-mono text-[12px] whitespace-pre-wrap">
                {bridge.recent_logs.slice(-20).join("\n")}
              </pre>
            </div>
          )}
        </section>

        {/* Right: Allowlisted Verification Script Runner */}
        <section className="bg-white border border-[var(--border-hairline)] rounded-xl p-6 space-y-5">
          <div className="pb-4 border-b border-[var(--border-hairline)]">
            <h2 className="text-lg font-bold text-[var(--ink-primary)]">
              Trình chạy kiểm chứng hạ tầng theo danh sách cho phép
            </h2>
            <p className="text-[13px] text-[var(--ink-muted)] mt-1">
              Không mở shell tùy ý. Mọi lệnh hợp lệ đều tự động ghi vết vào chuỗi kiểm toán SHA-256.
            </p>
          </div>

          {/* Continuous Live MQTTS Sensor Feed Toggle */}
          <div className="p-4 rounded-lg bg-[var(--bg-canvas)] border border-[var(--border-hairline)] flex flex-wrap items-center justify-between gap-3">
            <div>
              <div className="text-[14px] font-bold text-[var(--ink-primary)] flex items-center gap-2">
                <span
                  className={`inline-block w-2.5 h-2.5 rounded-full ${
                    liveFeed.running ? "bg-[var(--safe)] animate-pulse" : "bg-slate-400"
                  }`}
                />
                Cảm biến live liên tục (3 tủ · {liveFeed.interval_sec || 3}s/chu kỳ)
              </div>
              <div className="text-[12.5px] text-[var(--ink-muted)] mt-0.5 tabular-nums">
                {liveFeed.running
                  ? `Đang phát MQTTS TLSv1.3 thật (hcm-fridge-01/02, hn-fridge-01) · Đã gửi: ${liveFeed.messages_sent || 0} bản tin`
                  : "Tự động bật Bridge và phát nhiệt độ thật liên tục sang Kafka → Dashboard SSE."}
              </div>
            </div>
            {liveFeed.running ? (
              <button
                disabled={Boolean(busyKey)}
                onClick={() => handleLiveFeed("stop")}
                className="px-3.5 py-2 rounded-lg border border-rose-300 bg-[var(--danger-tint)] text-[var(--danger)] text-[13px] font-semibold inline-flex items-center gap-1.5 shrink-0 clinical-transition"
              >
                <Square className="w-3.5 h-3.5" /> Dừng cảm biến live
              </button>
            ) : (
              <button
                disabled={Boolean(busyKey)}
                onClick={() => handleLiveFeed("start")}
                className="px-3.5 py-2 rounded-lg bg-[var(--accent)] hover:bg-[var(--accent-hover)] text-white text-[13px] font-semibold inline-flex items-center gap-1.5 shrink-0 clinical-transition"
              >
                <Play className="w-3.5 h-3.5" /> Bật cảm biến live
              </button>
            )}
          </div>

          <div className="space-y-3">
            <label htmlFor="allowlist-script-select" className="block text-[13px] font-semibold text-[var(--ink-secondary)]">
              Chọn kịch bản kiểm chứng hệ thống
            </label>
            <div className="flex flex-col sm:flex-row gap-2.5">
              <select
                id="allowlist-script-select"
                value={selectedScript}
                onChange={(e) => setSelectedScript(e.target.value)}
                className="flex-1 px-3 py-2.5 bg-[var(--bg-canvas)] border border-[var(--border-strong)] rounded-lg text-[14px] text-[var(--ink-primary)] focus:outline-none focus:border-[var(--accent)]"
              >
                <option value="exp9_security_audit">EXP-9: Kiểm chứng bảo mật 3 lớp MQTTS TLSv1.3, Auth và ACL</option>
                <option value="kafka_topic_offsets">Kiểm tra Kafka 3-Broker Topics, ISR và Watermark Offsets</option>
                <option value="unit_tests">Chạy bộ 9 Unit Tests lõi (DLQ, Z-Score, Multi-Broker)</option>
              </select>
              <button
                disabled={Boolean(busyKey)}
                onClick={runSelectedScript}
                className="px-4 py-2.5 rounded-lg bg-[var(--accent)] hover:bg-[var(--accent-hover)] disabled:opacity-50 text-white text-[14px] font-semibold shrink-0 clinical-transition"
              >
                {busyKey === selectedScript ? "Đang chạy..." : "Chạy kiểm chứng"}
              </button>
            </div>
          </div>

          {scriptOutput ? (
            <div className="space-y-2">
              <div className="flex items-center justify-between text-[13px]">
                <span className="font-semibold text-[var(--ink-primary)]">{scriptOutput.label}</span>
                <span
                  className={`font-mono font-semibold ${
                    scriptOutput.exit_code === 0 ? "text-[var(--safe)]" : "text-[var(--danger)]"
                  }`}
                >
                  exit={scriptOutput.exit_code} ({scriptOutput.elapsed_ms} ms)
                </span>
              </div>
              <pre className="bg-[var(--bg-marine)] text-emerald-300 rounded-lg p-4 max-h-64 overflow-auto font-mono text-[12px] whitespace-pre-wrap leading-relaxed">
                {scriptOutput.stdout}
              </pre>
            </div>
          ) : (
            <div className="p-6 rounded-lg bg-[var(--bg-canvas)] border border-dashed border-[var(--border-strong)] text-[13px] text-[var(--ink-muted)] text-center">
              Chọn một kịch bản ở trên và bấm Chạy kiểm chứng để xem kết quả trực tiếp từ cụm Azure.
            </div>
          )}
        </section>
      </div>
    </div>
  );
}

function SocMetric({ label, value, note, tone }) {
  return (
    <div className="p-5">
      <div className="text-[13px] font-medium text-[var(--ink-muted)]">{label}</div>
      <div className={`text-2xl font-extrabold tabular-nums tracking-[-0.02em] mt-1.5 ${tone}`}>{value}</div>
      <div className="text-[13px] text-[var(--ink-muted)] mt-1">{note}</div>
    </div>
  );
}
