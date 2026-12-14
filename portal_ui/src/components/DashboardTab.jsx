import React, { useMemo, useState } from "react";
import {
  Activity,
  AlertOctagon,
  CheckCircle2,
  Database,
  Server,
  ShieldAlert,
  Thermometer,
  Wrench,
  Wifi,
  WifiOff,
  Zap,
} from "lucide-react";
import {
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ReferenceArea,
  ReferenceLine,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { apiRequest, fmtTime } from "../api";

const DEVICE_COLORS = {
  "hcm-fridge-01": "#38bdf8",
  "hcm-fridge-02": "#a78bfa",
  "hn-fridge-01": "#34d399",
};

function badgeHaVerdict(verdict) {
  if (verdict === "HA_HEALTHY") {
    return { cls: "bg-emerald-500/15 text-emerald-300 border-emerald-500/40", label: "HA HEALTHY (FULL QUORUM)" };
  }
  if (verdict === "HA_DEGRADED_SURVIVING") {
    return { cls: "bg-amber-500/15 text-amber-300 border-amber-500/40", label: "FAILOVER ACTIVE — 0% DATA LOSS" };
  }
  return { cls: "bg-rose-500/15 text-rose-300 border-rose-500/40", label: verdict || "HA CRITICAL" };
}

export default function DashboardTab({ user, dashboard, readings, haStatus, demoMode, onRefresh, notify }) {
  const [selectedDevice, setSelectedDevice] = useState("ALL");
  const [maintTarget, setMaintTarget] = useState(null);
  const [maintReason, setMaintReason] = useState("Bảo trì định kỳ / hiệu chuẩn cảm biến");
  const [maintDuration, setMaintDuration] = useState(30);
  const [busy, setBusy] = useState(false);

  const devices = dashboard?.devices || [];
  const kpis = dashboard?.kpis || {};
  const ha = haStatus || dashboard?.ha_status || {};
  const verdictMeta = badgeHaVerdict(ha.verdict);

  // Build Recharts timeline series
  const chartData = useMemo(() => {
    const filtered =
      selectedDevice === "ALL" ? readings : readings.filter((r) => r.device_id === selectedDevice);
    const buckets = new Map();
    for (const r of filtered.slice(-150)) {
      const tsKey = Math.floor(r.ts || Date.now() / 1000);
      if (!buckets.has(tsKey)) {
        buckets.set(tsKey, { ts: tsKey, timeLabel: fmtTime(tsKey) });
      }
      buckets.get(tsKey)[r.device_id] = r.temp;
    }
    return Array.from(buckets.values()).sort((a, b) => a.ts - b.ts);
  }, [readings, selectedDevice]);

  const activeDeviceIds = useMemo(() => {
    if (selectedDevice !== "ALL") return [selectedDevice];
    return devices.map((d) => d.device_id);
  }, [devices, selectedDevice]);

  async function toggleMaintenance(device, enabled) {
    setBusy(true);
    try {
      await apiRequest(`/api/devices/${encodeURIComponent(device.device_id)}/maintenance`, {
        method: "POST",
        body: {
          enabled,
          reason: enabled ? maintReason : "Hoàn tất bảo trì",
          duration_minutes: Number(maintDuration) || 30,
        },
      });
      notify(
        enabled
          ? `Đã bật Maintenance Mode cho ${device.device_id} (tạm chặn cảnh báo giả)`
          : `Đã tắt Maintenance Mode cho ${device.device_id}`,
        "success"
      );
      setMaintTarget(null);
      onRefresh();
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusy(false);
    }
  }

  async function injectDemo(payload, label) {
    setBusy(true);
    try {
      await apiRequest("/api/demo/inject", { method: "POST", body: payload });
      notify(`Demo Injector: ${label}`, "success");
      onRefresh();
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="space-y-6">
      {/* KPI Strip */}
      <div className="grid grid-cols-2 lg:grid-cols-5 gap-4">
        <KpiCard
          title="Thiết bị trong phạm vi"
          value={`${kpis.online_devices ?? 0} / ${kpis.total_devices ?? 0}`}
          sub={`Scope: ${user.site_scope}`}
          icon={<Thermometer className="w-5 h-5 text-sky-400" />}
        />
        <KpiCard
          title="Sự cố P1 Critical"
          value={kpis.p1_critical ?? 0}
          sub="Vượt ngưỡng GDP / LWT"
          accent={(kpis.p1_critical ?? 0) > 0 ? "text-rose-400" : "text-emerald-400"}
          icon={<AlertOctagon className="w-5 h-5 text-rose-400" />}
        />
        <KpiCard
          title="Cảnh báo sớm P2"
          value={kpis.p2_warning ?? 0}
          sub="Z-Score / Thermal Drift"
          accent={(kpis.p2_warning ?? 0) > 0 ? "text-amber-300" : "text-slate-200"}
          icon={<Activity className="w-5 h-5 text-amber-400" />}
        />
        <KpiCard
          title="Tủ đang Cách ly"
          value={kpis.quarantined_devices ?? 0}
          sub="Quarantine / Auto-Hold"
          accent={(kpis.quarantined_devices ?? 0) > 0 ? "text-orange-300" : "text-emerald-400"}
          icon={<ShieldAlert className="w-5 h-5 text-orange-400" />}
        />
        <KpiCard
          title="Gói lỗi DLQ đã chặn"
          value={kpis.dlq_blocked ?? 0}
          sub="Poison Pill cách ly (0 crash)"
          icon={<Zap className="w-5 h-5 text-violet-400" />}
        />
      </div>

      {/* Cloud HA Topology Panel */}
      <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5">
        <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
          <div>
            <h2 className="text-base font-bold text-white flex items-center gap-2">
              <Server className="w-5 h-5 text-sky-400" />
              Trạng thái Hạ tầng Cloud HA Thực tế (Azure 2-VM Topology)
            </h2>
            <p className="text-xs text-slate-400 mt-0.5">{ha.summary || "Đang đồng bộ trạng thái cụm..."}</p>
          </div>
          <div className="flex items-center gap-3">
            <span className={`text-xs font-bold px-3 py-1 rounded-full border ${verdictMeta.cls}`}>
              {verdictMeta.label}
            </span>
            <span className="text-[11px] font-mono text-slate-500">
              Cập nhật: {ha.last_checked_at ? fmtTime(ha.last_checked_at) : "—"}
            </span>
          </div>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-3 gap-4">
          {/* VM-1 Edge HAProxy + Mosquitto */}
          <div className="bg-slate-950/70 border border-slate-800 rounded-xl p-4">
            <div className="flex items-center justify-between mb-3">
              <span className="text-xs font-semibold uppercase tracking-wider text-sky-400">
                VM-1 Edge (74.176.209.42)
              </span>
              <StatusPill up={ha.edge?.status === "UP"} text={`HAProxy: ${ha.edge?.status || "—"}`} />
            </div>
            <div className="space-y-2">
              {(ha.edge?.backends || []).map((b) => (
                <div
                  key={b.name}
                  className="flex items-center justify-between p-2.5 rounded-lg bg-slate-900 border border-slate-800/80 text-xs"
                >
                  <div>
                    <div className="font-mono font-semibold text-slate-100">{b.name}</div>
                    <div className="text-[11px] text-slate-400">
                      Check: {b.check_status || "—"} • Conn: {b.scur} (Tổng {b.stot})
                    </div>
                  </div>
                  <StatusPill up={b.status === "UP"} text={b.status} />
                </div>
              ))}
            </div>
          </div>

          {/* VM-2 Core Kafka 3-Broker KRaft */}
          <div className="bg-slate-950/70 border border-slate-800 rounded-xl p-4">
            <div className="flex items-center justify-between mb-3">
              <span className="text-xs font-semibold uppercase tracking-wider text-violet-400">
                VM-2 Core: Kafka 3-Broker KRaft
              </span>
              <span className="text-[11px] font-mono text-slate-400">RF=3 • min.ISR=2</span>
            </div>
            <div className="grid grid-cols-3 gap-2 mb-3">
              {(ha.kafka?.brokers || []).map((b) => (
                <div
                  key={b.id}
                  className={`p-2.5 rounded-lg border text-center ${
                    b.status === "UP"
                      ? "bg-emerald-500/10 border-emerald-500/30"
                      : "bg-rose-500/15 border-rose-500/40"
                  }`}
                >
                  <div className="font-mono text-xs font-bold text-white">kafka-{b.id}</div>
                  <div
                    className={`text-[11px] font-semibold mt-0.5 ${
                      b.status === "UP" ? "text-emerald-300" : "text-rose-300"
                    }`}
                  >
                    {b.status}
                  </div>
                </div>
              ))}
            </div>
            <div className="space-y-1 text-[11px]">
              {(ha.kafka?.topics || []).map((t) => {
                const minIsr = t.partitions?.length
                  ? Math.min(...t.partitions.map((p) => p.isr_count))
                  : 0;
                return (
                  <div key={t.topic} className="flex items-center justify-between text-slate-300 font-mono">
                    <span className="truncate">{t.topic}</span>
                    <span className={t.min_isr_ok ? "text-emerald-400" : "text-rose-400"}>
                      {t.exists ? `P=${t.partition_count} ISR=${minIsr}/${t.replication_factor}` : "not created"}
                    </span>
                  </div>
                );
              })}
            </div>
          </div>

          {/* VM-2 Core PostgreSQL 16 WORM */}
          <div className="bg-slate-950/70 border border-slate-800 rounded-xl p-4 flex flex-col justify-between">
            <div>
              <div className="flex items-center justify-between mb-3">
                <span className="text-xs font-semibold uppercase tracking-wider text-emerald-400">
                  VM-2 Persistence & WORM DB
                </span>
                <StatusPill up={ha.database?.status === "UP"} text={ha.database?.status || "—"} />
              </div>
              <div className="space-y-2 text-xs">
                <div className="flex justify-between p-2 rounded bg-slate-900">
                  <span className="text-slate-400 flex items-center gap-1.5">
                    <Database className="w-3.5 h-3.5 text-emerald-400" /> Engine
                  </span>
                  <span className="font-mono text-white font-semibold">{ha.database?.engine || "—"}</span>
                </div>
                <div className="flex justify-between p-2 rounded bg-slate-900">
                  <span className="text-slate-400">WORM Triggers (UPD/DEL/TRUNC)</span>
                  <span className={ha.database?.worm_triggers_active ? "text-emerald-400 font-semibold" : "text-rose-400"}>
                    {ha.database?.worm_triggers_active ? "ACTIVE" : "INACTIVE"}
                  </span>
                </div>
                <div className="flex justify-between p-2 rounded bg-slate-900">
                  <span className="text-slate-400">Telemetry / Audit Records</span>
                  <span className="font-mono text-slate-200">
                    {ha.database?.telemetry_count ?? 0} / {ha.database?.audit_count ?? 0}
                  </span>
                </div>
                <div className="flex justify-between p-2 rounded bg-slate-900">
                  <span className="text-slate-400">DB Latency</span>
                  <span className="font-mono text-sky-300">{ha.database?.latency_ms ?? "—"} ms</span>
                </div>
              </div>
            </div>
          </div>
        </div>

        {/* Optional Local Offline Demo Controls */}
        {demoMode && (user.role === "admin" || user.role === "operator") && (
          <div className="mt-4 pt-3 border-t border-slate-800 flex flex-wrap items-center gap-2 text-xs">
            <span className="text-amber-300 font-semibold mr-2">Offline Demo Controls:</span>
            <button
              disabled={busy}
              onClick={() =>
                injectDemo(
                  { event_kind: "temp", device_id: user.site_scope === "site-hn" ? "hn-fridge-01" : "hcm-fridge-01", temp: 9.6 },
                  "Bơm quá nhiệt 9.6°C (P1 Critical)"
                )
              }
              className="px-2.5 py-1 rounded bg-rose-500/20 border border-rose-500/40 text-rose-200 hover:bg-rose-500/30"
            >
              + Bơm quá nhiệt 9.6°C
            </button>
            <button
              disabled={busy}
              onClick={() =>
                injectDemo(
                  { event_kind: "lwt_offline", device_id: user.site_scope === "site-hn" ? "hn-fridge-01" : "hcm-fridge-01" },
                  "Mô phỏng sập nguồn LWT OFFLINE"
                )
              }
              className="px-2.5 py-1 rounded bg-orange-500/20 border border-orange-500/40 text-orange-200 hover:bg-orange-500/30"
            >
              + Rút nguồn (LWT)
            </button>
            {user.role === "admin" && (
              <>
                <button
                  disabled={busy}
                  onClick={() =>
                    injectDemo({ event_kind: "node_toggle", node_name: "iot-kafka-2", node_up: false }, "Giả lập kill iot-kafka-2")
                  }
                  className="px-2.5 py-1 rounded bg-amber-500/20 border border-amber-500/40 text-amber-200 hover:bg-amber-500/30"
                >
                  Kill iot-kafka-2
                </button>
                <button
                  disabled={busy}
                  onClick={() =>
                    injectDemo({ event_kind: "node_toggle", node_name: "iot-kafka-2", node_up: true }, "Khôi phục iot-kafka-2")
                  }
                  className="px-2.5 py-1 rounded bg-emerald-500/20 border border-emerald-500/40 text-emerald-200 hover:bg-emerald-500/30"
                >
                  Restore iot-kafka-2
                </button>
              </>
            )}
          </div>
        )}
      </div>

      {/* Live Temperature Chart */}
      <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5">
        <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
          <div>
            <h2 className="text-base font-bold text-white">
              Biểu đồ Nhiệt độ Chuỗi lạnh Thời gian thực (Vùng an toàn GDP: 2.0°C – 8.0°C)
            </h2>
            <p className="text-xs text-slate-400">
              Dữ liệu streaming trực tiếp qua SSE từ cụm Kafka 3-Broker KRaft — tự lọc theo phạm vi quyền ({user.site_scope})
            </p>
          </div>
          <select
            value={selectedDevice}
            onChange={(e) => setSelectedDevice(e.target.value)}
            className="bg-slate-950 border border-slate-700 rounded-lg px-3 py-1.5 text-xs text-white focus:outline-none focus:border-sky-500"
          >
            <option value="ALL">Tất cả thiết bị được phép ({devices.length})</option>
            {devices.map((d) => (
              <option key={d.device_id} value={d.device_id}>
                {d.device_id} ({d.site_id})
              </option>
            ))}
          </select>
        </div>

        <div className="h-80 w-full">
          {chartData.length === 0 ? (
            <div className="h-full flex items-center justify-center text-sm text-slate-500 border border-dashed border-slate-800 rounded-xl">
              Chưa có dữ liệu nhiệt độ — hãy chạy sensor.py + bridge.py để xem luồng dữ liệu nhảy realtime!
            </div>
          ) : (
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={chartData} margin={{ top: 10, right: 20, left: 0, bottom: 5 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis dataKey="timeLabel" stroke="#94a3b8" tick={{ fontSize: 11 }} />
                <YAxis domain={[0, 12]} stroke="#94a3b8" tick={{ fontSize: 11 }} unit="°C" />
                <Tooltip
                  contentStyle={{ backgroundColor: "#0f172a", border: "1px solid #334155", borderRadius: 10 }}
                  labelStyle={{ color: "#e2e8f0", fontWeight: 600 }}
                />
                <Legend />
                <ReferenceArea y1={2} y2={8} fill="#10b981" fillOpacity={0.09} />
                <ReferenceLine y={8} stroke="#f43f5e" strokeDasharray="4 4" label={{ value: "Max GDP 8°C", fill: "#fda4af", fontSize: 11 }} />
                <ReferenceLine y={2} stroke="#38bdf8" strokeDasharray="4 4" label={{ value: "Min GDP 2°C", fill: "#7dd3fc", fontSize: 11 }} />
                {activeDeviceIds.map((devId, idx) => (
                  <Line
                    key={devId}
                    type="monotone"
                    dataKey={devId}
                    stroke={DEVICE_COLORS[devId] || ["#f472b6", "#fbbf24", "#22d3ee"][idx % 3]}
                    strokeWidth={2.5}
                    dot={false}
                    connectNulls
                    isAnimationActive={false}
                  />
                ))}
              </LineChart>
            </ResponsiveContainer>
          )}
        </div>
      </div>

      {/* Device Fleet Cards */}
      <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
        {devices.map((d) => {
          const isHot = d.last_temp != null && (d.last_temp > d.max_temp || d.last_temp < d.min_temp);
          return (
            <div key={d.device_id} className="bg-slate-900 border border-slate-800 rounded-2xl p-4 flex flex-col justify-between">
              <div>
                <div className="flex items-start justify-between gap-2 mb-2">
                  <div>
                    <div className="font-mono font-bold text-white text-sm">{d.device_id}</div>
                    <div className="text-xs text-slate-400">{d.label}</div>
                  </div>
                  <span
                    className={`text-[11px] font-semibold px-2 py-0.5 rounded-full flex items-center gap-1 ${
                      d.status === "ONLINE"
                        ? "bg-emerald-500/15 text-emerald-300"
                        : d.status === "OFFLINE"
                        ? "bg-rose-500/20 text-rose-300"
                        : "bg-slate-800 text-slate-400"
                    }`}
                  >
                    {d.status === "ONLINE" ? <Wifi className="w-3 h-3" /> : <WifiOff className="w-3 h-3" />}
                    {d.status}
                  </span>
                </div>

                <div className="my-3 flex items-baseline justify-between">
                  <div className={`text-3xl font-bold font-mono ${isHot ? "text-rose-400" : "text-sky-300"}`}>
                    {d.last_temp != null ? `${d.last_temp.toFixed(2)}°C` : "—"}
                  </div>
                  <div className="text-right text-xs text-slate-400">
                    <div>Z-Score: {d.last_z_score != null ? d.last_z_score.toFixed(2) : "—"}</div>
                    <div>Cập nhật: {fmtTime(d.last_seen_ts)}</div>
                  </div>
                </div>

                <div className="flex flex-wrap gap-1.5 mb-3">
                  <span className="text-[11px] px-2 py-0.5 rounded bg-slate-800 text-slate-300 font-mono">
                    {d.site_id}
                  </span>
                  {d.maintenance_mode && (
                    <span className="text-[11px] px-2 py-0.5 rounded bg-amber-500/20 text-amber-300 font-semibold flex items-center gap-1">
                      <Wrench className="w-3 h-3" /> MAINTENANCE
                    </span>
                  )}
                  {d.quarantine_status !== "CLEAR" && (
                    <span className="text-[11px] px-2 py-0.5 rounded bg-rose-500/20 text-rose-300 font-semibold">
                      {d.quarantine_status}
                    </span>
                  )}
                </div>
              </div>

              {user.role === "admin" && (
                <div className="pt-3 border-t border-slate-800">
                  {d.maintenance_mode ? (
                    <button
                      disabled={busy}
                      onClick={() => toggleMaintenance(d, false)}
                      className="w-full py-1.5 px-3 rounded-lg bg-emerald-500/15 hover:bg-emerald-500/25 border border-emerald-500/40 text-emerald-300 text-xs font-semibold flex items-center justify-center gap-1.5"
                    >
                      <CheckCircle2 className="w-3.5 h-3.5" /> Tắt Maintenance Mode
                    </button>
                  ) : (
                    <button
                      disabled={busy}
                      onClick={() => setMaintTarget(d)}
                      className="w-full py-1.5 px-3 rounded-lg bg-amber-500/15 hover:bg-amber-500/25 border border-amber-500/40 text-amber-300 text-xs font-semibold flex items-center justify-center gap-1.5"
                    >
                      <Wrench className="w-3.5 h-3.5" /> Bật Maintenance Mode
                    </button>
                  )}
                </div>
              )}
            </div>
          );
        })}
      </div>

      {/* Maintenance Modal (Admin) */}
      {maintTarget && (
        <div className="fixed inset-0 z-50 bg-black/70 flex items-center justify-center p-4">
          <div className="bg-slate-900 border border-slate-700 rounded-2xl p-6 w-full max-w-md space-y-4">
            <h3 className="text-base font-bold text-white">
              Bật Maintenance Mode — <span className="font-mono text-amber-300">{maintTarget.device_id}</span>
            </h3>
            <p className="text-xs text-slate-400">
              Dữ liệu nhiệt độ vẫn được ghi nhận vào PostgreSQL (không đứt lịch sử GDP), nhưng tạm chặn tạo sự cố giả trong thời gian kỹ thuật mở tủ bảo trì.
            </p>
            <div>
              <label className="block text-xs text-slate-300 mb-1">Lý do bảo trì / hiệu chuẩn</label>
              <input
                value={maintReason}
                onChange={(e) => setMaintReason(e.target.value)}
                className="w-full px-3 py-2 bg-slate-950 border border-slate-700 rounded-lg text-sm text-white"
              />
            </div>
            <div>
              <label className="block text-xs text-slate-300 mb-1">Thời lượng tự động tắt (phút)</label>
              <input
                type="number"
                min={5}
                max={480}
                value={maintDuration}
                onChange={(e) => setMaintDuration(e.target.value)}
                className="w-full px-3 py-2 bg-slate-950 border border-slate-700 rounded-lg text-sm text-white"
              />
            </div>
            <div className="flex justify-end gap-2 pt-2">
              <button
                onClick={() => setMaintTarget(null)}
                className="px-4 py-2 rounded-lg bg-slate-800 text-slate-300 text-xs font-semibold"
              >
                Hủy
              </button>
              <button
                disabled={busy}
                onClick={() => toggleMaintenance(maintTarget, true)}
                className="px-4 py-2 rounded-lg bg-amber-500 hover:bg-amber-400 text-slate-950 text-xs font-bold"
              >
                Xác nhận bật bảo trì
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

function KpiCard({ title, value, sub, icon, accent = "text-white" }) {
  return (
    <div className="bg-slate-900 border border-slate-800 rounded-2xl p-4">
      <div className="flex items-center justify-between mb-2">
        <span className="text-xs text-slate-400 font-medium">{title}</span>
        {icon}
      </div>
      <div className={`text-2xl font-bold font-mono ${accent}`}>{value}</div>
      <div className="text-[11px] text-slate-500 mt-1">{sub}</div>
    </div>
  );
}

function StatusPill({ up, text }) {
  return (
    <span
      className={`text-[11px] font-bold px-2 py-0.5 rounded-full ${
        up ? "bg-emerald-500/20 text-emerald-300" : "bg-rose-500/20 text-rose-300"
      }`}
    >
      {text}
    </span>
  );
}
