import React, { useMemo, useState } from "react";
import { CheckCircle2, Wrench } from "lucide-react";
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
  "hcm-fridge-01": "#0f52ba",
  "hcm-fridge-02": "#0f766e",
  "hn-fridge-01": "#6d28d9",
};

function haVerdictText(verdict) {
  if (verdict === "HA_HEALTHY") return { text: "Cụm HA khỏe mạnh (đủ Quorum)", cls: "text-[var(--safe)]" };
  if (verdict === "HA_DEGRADED_SURVIVING")
    return { text: "Đang chạy dự phòng Failover (0% mất gói)", cls: "text-[var(--warn)]" };
  return { text: verdict || "Cảnh báo Quorum HA", cls: "text-[var(--danger)]" };
}

export default function DashboardTab({ user, dashboard, readings, haStatus, demoMode, onRefresh, notify }) {
  const [selectedDevice, setSelectedDevice] = useState("ALL");
  const [maintTarget, setMaintTarget] = useState(null);
  const [maintReason, setMaintReason] = useState("Bảo trì định kỳ và hiệu chuẩn cảm biến");
  const [maintDuration, setMaintDuration] = useState(30);
  const [busy, setBusy] = useState(false);

  const devices = dashboard?.devices || [];
  const kpis = dashboard?.kpis || {};
  const ha = haStatus || dashboard?.ha_status || {};
  const verdictMeta = haVerdictText(ha.verdict);

  const chartData = useMemo(() => {
    const filtered = selectedDevice === "ALL" ? readings : readings.filter((r) => r.device_id === selectedDevice);
    const buckets = new Map();
    for (const r of filtered.slice(-150)) {
      const tsKey = Math.floor(r.ts || Date.now() / 1000);
      if (!buckets.has(tsKey)) {
        buckets.set(tsKey, { ts: tsKey, timeLabel: fmtTime(tsKey) });
      }
      buckets.get(tsKey)[r.device_id] = r.temp;
    }
    return Array.from(buckets.values())
      .sort((a, b) => a.ts - b.ts)
      .slice(-45);
  }, [readings, selectedDevice]);

  const latestTs = chartData.length > 0 ? chartData[chartData.length - 1].ts : null;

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
          ? `Đã bật chế độ bảo trì cho ${device.device_id}. Hệ thống vẫn lưu nhiệt độ nhưng tạm chặn cảnh báo giả.`
          : `Đã tắt chế độ bảo trì cho ${device.device_id}.`,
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
      notify(`Đã chạy mô phỏng: ${label}`, "success");
      onRefresh();
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="space-y-8">
      {/* Opening Operational Ledger: Direct Title + 5-Column Metric Ledger (Zero Nested Card Cages) */}
      <section className="bg-white border border-[var(--border-hairline)] rounded-xl overflow-hidden">
        <div className="px-6 py-5 border-b border-[var(--border-hairline)] flex flex-wrap items-baseline justify-between gap-2">
          <div>
            <h1 className="text-2xl font-extrabold tracking-[-0.025em] text-[var(--ink-primary)]">
              Giám sát chuỗi lạnh và hạ tầng Cloud HA
            </h1>
            <p className="text-[15px] text-[var(--ink-muted)] mt-1">
              Dữ liệu luồng thực tế theo phạm vi quyền truy cập ({user.site_scope}).
            </p>
          </div>
          <div className={`text-[13px] font-bold ${verdictMeta.cls}`}>{verdictMeta.text}</div>
        </div>

        <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-5 divide-y sm:divide-y-0 sm:divide-x divide-[var(--border-hairline)]">
          <MetricCell
            label="Thiết bị trực tuyến"
            value={`${kpis.online_devices ?? 0} / ${kpis.total_devices ?? 0}`}
            note={`Phạm vi: ${user.site_scope}`}
          />
          <MetricCell
            label="Sự cố nghiêm trọng P1"
            value={kpis.p1_critical ?? 0}
            note="Vượt ngưỡng GDP hoặc LWT"
            tone={(kpis.p1_critical ?? 0) > 0 ? "text-[var(--danger)]" : "text-[var(--safe)]"}
          />
          <MetricCell
            label="Cảnh báo sớm P2"
            value={kpis.p2_warning ?? 0}
            note="Rolling Z-Score và trôi nhiệt"
            tone={(kpis.p2_warning ?? 0) > 0 ? "text-[var(--warn)]" : "text-[var(--ink-primary)]"}
          />
          <MetricCell
            label="Tủ đang cách ly"
            value={kpis.quarantined_devices ?? 0}
            note="Khóa xuất kho chờ QA duyệt"
            tone={(kpis.quarantined_devices ?? 0) > 0 ? "text-[var(--warn)]" : "text-[var(--safe)]"}
          />
          <MetricCell
            label="Gói lỗi DLQ đã chặn"
            value={kpis.dlq_blocked ?? 0}
            note="Cách ly Poison Pill, 0 crash"
          />
        </div>
      </section>

      {/* Real-Time Temperature Telemetry Chart */}
      <section className="bg-white border border-[var(--border-hairline)] rounded-xl p-6">
        <div className="flex flex-wrap items-center justify-between gap-4 pb-5 border-b border-[var(--border-hairline)]">
          <div>
            <h2 className="text-xl font-bold tracking-[-0.02em] text-[var(--ink-primary)]">
              Biểu đồ nhiệt độ tủ bảo quản vaccine
            </h2>
            <p className="text-[13px] text-[var(--ink-muted)] mt-1 flex flex-wrap items-center gap-2">
              <span>Dải màu xanh nhạt là vùng an toàn chuẩn WHO GDP từ 2.0°C đến 8.0°C.</span>
              {latestTs && (
                <span className="inline-flex items-center gap-1.5 font-semibold text-[var(--safe)] tabular-nums">
                  <span className="inline-block w-2 h-2 rounded-full bg-[var(--safe)] animate-pulse" />
                  Mẫu mới nhất: {fmtTime(latestTs)}
                </span>
              )}
            </p>
          </div>

          {/* Connected Segmented Control (No Loose Button Wall) */}
          <div
            role="tablist"
            aria-label="Lọc thiết bị trên biểu đồ"
            className="inline-flex rounded-lg bg-[var(--bg-subtle)] p-1 border border-[var(--border-hairline)]"
          >
            <button
              type="button"
              role="tab"
              aria-selected={selectedDevice === "ALL"}
              onClick={() => setSelectedDevice("ALL")}
              className={`px-3 py-1.5 text-[13px] rounded-md clinical-transition ${
                selectedDevice === "ALL"
                  ? "bg-white text-[var(--ink-primary)] font-semibold shadow-sm"
                  : "text-[var(--ink-muted)] hover:text-[var(--ink-primary)]"
              }`}
            >
              Tất cả ({devices.length})
            </button>
            {devices.map((d) => (
              <button
                key={d.device_id}
                type="button"
                role="tab"
                aria-selected={selectedDevice === d.device_id}
                onClick={() => setSelectedDevice(d.device_id)}
                className={`px-3 py-1.5 text-[13px] rounded-md clinical-transition ${
                  selectedDevice === d.device_id
                    ? "bg-white text-[var(--ink-primary)] font-semibold shadow-sm"
                    : "text-[var(--ink-muted)] hover:text-[var(--ink-primary)]"
                }`}
              >
                {d.device_id}
              </button>
            ))}
          </div>
        </div>

        <div className="h-80 w-full mt-5">
          {chartData.length === 0 ? (
            <div className="h-full flex items-center justify-center text-[15px] text-[var(--ink-muted)] bg-[var(--bg-canvas)] rounded-lg border border-dashed border-[var(--border-strong)]">
              Chưa có mẫu nhiệt độ. Bật Bridge và gửi dữ liệu từ tab Vận hành & SOC hoặc cảm biến MQTTS để quan sát luồng trực tiếp.
            </div>
          ) : (
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={chartData} margin={{ top: 12, right: 24, left: 0, bottom: 4 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2eaf2" />
                <XAxis dataKey="timeLabel" stroke="#52677d" tick={{ fontSize: 12 }} />
                <YAxis domain={[0, 12]} stroke="#52677d" tick={{ fontSize: 12 }} unit="°C" />
                <Tooltip
                  contentStyle={{
                    backgroundColor: "#ffffff",
                    border: "1px solid #b9c8d8",
                    borderRadius: 8,
                    color: "#0b1d33",
                    fontSize: 13,
                  }}
                />
                <Legend wrapperStyle={{ fontSize: 13 }} />
                <ReferenceArea y1={2} y2={8} fill="#0f766e" fillOpacity={0.07} />
                <ReferenceLine
                  y={8}
                  stroke="#be123c"
                  strokeDasharray="4 4"
                  label={{ value: "Ngưỡng cao 8.0°C", fill: "#be123c", fontSize: 12, position: "insideTopRight" }}
                />
                <ReferenceLine
                  y={2}
                  stroke="#0f52ba"
                  strokeDasharray="4 4"
                  label={{ value: "Ngưỡng thấp 2.0°C", fill: "#0f52ba", fontSize: 12, position: "insideBottomRight" }}
                />
                {activeDeviceIds.map((devId, idx) => (
                  <Line
                    key={devId}
                    type="monotone"
                    dataKey={devId}
                    stroke={DEVICE_COLORS[devId] || ["#0f52ba", "#0f766e", "#6d28d9"][idx % 3]}
                    strokeWidth={2.4}
                    dot={false}
                    connectNulls
                    isAnimationActive={false}
                  />
                ))}
              </LineChart>
            </ResponsiveContainer>
          )}
        </div>
      </section>

      {/* Fleet Status Table (Clean Typographic Table, No Nested Cards) */}
      <section className="bg-white border border-[var(--border-hairline)] rounded-xl overflow-hidden">
        <div className="px-6 py-5 border-b border-[var(--border-hairline)]">
          <h2 className="text-xl font-bold tracking-[-0.02em] text-[var(--ink-primary)]">
            Danh sách tủ lạnh đang giám sát
          </h2>
          <p className="text-[13px] text-[var(--ink-muted)] mt-1">
            Trạng thái nhiệt độ, độ lệch thống kê Z-Score, cách ly GDP và chế độ bảo trì từng thiết bị.
          </p>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="border-b border-[var(--border-hairline)] bg-[var(--bg-canvas)] text-[13px] font-semibold text-[var(--ink-secondary)]">
                <th className="py-3 px-6">Mã thiết bị</th>
                <th className="py-3 px-4">Chi nhánh</th>
                <th className="py-3 px-4">Nhiệt độ hiện tại</th>
                <th className="py-3 px-4">Z-Score</th>
                <th className="py-3 px-4">Kết nối</th>
                <th className="py-3 px-4">Trạng thái GDP</th>
                <th className="py-3 px-4">Cập nhật</th>
                {user.role === "admin" && <th className="py-3 px-6 text-right">Bảo trì</th>}
              </tr>
            </thead>
            <tbody className="divide-y divide-[var(--border-hairline)] text-[14px]">
              {devices.map((d) => {
                const isBreach = d.last_temp != null && (d.last_temp > d.max_temp || d.last_temp < d.min_temp);
                return (
                  <tr key={d.device_id} className="hover:bg-[var(--bg-canvas)] clinical-transition">
                    <td className="py-4 px-6">
                      <div className="font-semibold text-[var(--ink-primary)]">{d.device_id}</div>
                      <div className="text-[13px] text-[var(--ink-muted)]">{d.label}</div>
                    </td>
                    <td className="py-4 px-4 text-[var(--ink-secondary)]">{d.site_id}</td>
                    <td
                      className={`py-4 px-4 font-bold tabular-nums text-[16px] ${
                        isBreach ? "text-[var(--danger)]" : "text-[var(--ink-primary)]"
                      }`}
                    >
                      {d.last_temp != null ? `${d.last_temp.toFixed(2)}°C` : "Chưa có"}
                    </td>
                    <td className="py-4 px-4 tabular-nums text-[var(--ink-secondary)]">
                      {d.last_z_score != null ? d.last_z_score.toFixed(2) : "N/A"}
                    </td>
                    <td className="py-4 px-4">
                      <span
                        className={`text-[13px] font-semibold ${
                          d.status === "ONLINE"
                            ? "text-[var(--safe)]"
                            : d.status === "OFFLINE"
                            ? "text-[var(--danger)]"
                            : "text-[var(--ink-muted)]"
                        }`}
                      >
                        {d.status === "ONLINE" ? "Trực tuyến" : d.status === "OFFLINE" ? "Mất kết nối (LWT)" : d.status}
                      </span>
                    </td>
                    <td className="py-4 px-4 text-[13px]">
                      {d.maintenance_mode ? (
                        <span className="font-semibold text-[var(--warn)]">Đang bảo trì</span>
                      ) : d.quarantine_status !== "CLEAR" ? (
                        <span className="font-semibold text-[var(--danger)]">{d.quarantine_status}</span>
                      ) : (
                        <span className="font-semibold text-[var(--safe)]">An toàn GDP</span>
                      )}
                    </td>
                    <td className="py-4 px-4 tabular-nums text-[13px] text-[var(--ink-muted)]">
                      {fmtTime(d.last_seen_ts)}
                    </td>
                    {user.role === "admin" && (
                      <td className="py-4 px-6 text-right">
                        {d.maintenance_mode ? (
                          <button
                            disabled={busy}
                            onClick={() => toggleMaintenance(d, false)}
                            className="px-3 py-1.5 rounded-md bg-[var(--safe-tint)] text-[var(--safe)] hover:bg-teal-100 text-[13px] font-semibold inline-flex items-center gap-1.5 clinical-transition"
                          >
                            <CheckCircle2 className="w-3.5 h-3.5" /> Tắt bảo trì
                          </button>
                        ) : (
                          <button
                            disabled={busy}
                            onClick={() => setMaintTarget(d)}
                            className="px-3 py-1.5 rounded-md border border-[var(--border-strong)] hover:border-[var(--warn)] hover:text-[var(--warn)] text-[var(--ink-secondary)] text-[13px] font-semibold inline-flex items-center gap-1.5 clinical-transition"
                          >
                            <Wrench className="w-3.5 h-3.5" /> Bật bảo trì
                          </button>
                        )}
                      </td>
                    )}
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>

      {/* Cloud HA Infrastructure Health (3-Column Hairline Split, Zero Nested Cards) */}
      <section className="bg-white border border-[var(--border-hairline)] rounded-xl overflow-hidden">
        <div className="px-6 py-5 border-b border-[var(--border-hairline)] flex flex-wrap items-baseline justify-between gap-2">
          <div>
            <h2 className="text-xl font-bold tracking-[-0.02em] text-[var(--ink-primary)]">
              Sức khỏe cụm hạ tầng Cloud HA trên Microsoft Azure
            </h2>
            <p className="text-[13px] text-[var(--ink-muted)] mt-1">{ha.summary || "Đang đồng bộ trạng thái cụm."}</p>
          </div>
          <span className="text-[13px] tabular-nums text-[var(--ink-muted)]">
            Kiểm tra gần nhất: {ha.last_checked_at ? fmtTime(ha.last_checked_at) : "Chưa rõ"}
          </span>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-3 divide-y lg:divide-y-0 lg:divide-x divide-[var(--border-hairline)]">
          {/* Column 1: VM-1 Edge */}
          <div className="p-6 space-y-4">
            <div className="flex items-baseline justify-between">
              <h3 className="text-[15px] font-bold text-[var(--ink-primary)]">Tầng Edge (VM-1 HAProxy)</h3>
              <NodeStatusText up={ha.edge?.status === "UP"} label={ha.edge?.status || "N/A"} />
            </div>
            <div className="divide-y divide-[var(--border-hairline)] text-[13px]">
              {(ha.edge?.backends || []).map((b) => (
                <div key={b.name} className="py-2.5 flex items-center justify-between gap-2">
                  <div>
                    <div className="font-semibold text-[var(--ink-primary)]">{b.name}</div>
                    <div className="text-[var(--ink-muted)] tabular-nums">
                      Kiểm tra {b.check_status || "TCP"}, kết nối hiện tại {b.scur} (tổng {b.stot})
                    </div>
                  </div>
                  <NodeStatusText up={b.status === "UP"} label={b.status} />
                </div>
              ))}
            </div>
          </div>

          {/* Column 2: VM-2 Kafka 3-Broker KRaft */}
          <div className="p-6 space-y-4">
            <div className="flex items-baseline justify-between">
              <h3 className="text-[15px] font-bold text-[var(--ink-primary)]">Tầng Core (Kafka 3-Broker KRaft)</h3>
              <span className="text-[13px] text-[var(--ink-muted)] tabular-nums">RF=3, min.ISR=2</span>
            </div>
            <div className="divide-y divide-[var(--border-hairline)] text-[13px]">
              {(ha.kafka?.brokers || []).map((b) => (
                <div key={b.id} className="py-2 flex items-center justify-between">
                  <span className="font-semibold text-[var(--ink-primary)]">{b.name}</span>
                  <NodeStatusText up={b.status === "UP"} label={b.status} />
                </div>
              ))}
            </div>
            <div className="pt-2 border-t border-[var(--border-hairline)] space-y-1 text-[13px] font-mono">
              {(ha.kafka?.topics || []).map((t) => {
                const minIsr = t.partitions?.length ? Math.min(...t.partitions.map((p) => p.isr_count)) : 0;
                return (
                  <div key={t.topic} className="flex items-center justify-between gap-2">
                    <span className="text-[var(--ink-secondary)] truncate">{t.topic}</span>
                    <span className={t.min_isr_ok ? "text-[var(--safe)] font-semibold" : "text-[var(--danger)] font-semibold"}>
                      {t.exists ? `P=${t.partition_count}, ISR=${minIsr}/${t.replication_factor}` : "chưa tạo"}
                    </span>
                  </div>
                );
              })}
            </div>
          </div>

          {/* Column 3: VM-2 PostgreSQL 16 WORM */}
          <div className="p-6 space-y-4">
            <div className="flex items-baseline justify-between">
              <h3 className="text-[15px] font-bold text-[var(--ink-primary)]">Lưu trữ bền vững (WORM DB)</h3>
              <NodeStatusText up={ha.database?.status === "UP"} label={ha.database?.status || "N/A"} />
            </div>
            <dl className="divide-y divide-[var(--border-hairline)] text-[13px]">
              <div className="py-2 flex justify-between">
                <dt className="text-[var(--ink-muted)]">Hệ quản trị cơ sở dữ liệu</dt>
                <dd className="font-semibold text-[var(--ink-primary)]">{ha.database?.engine || "N/A"}</dd>
              </div>
              <div className="py-2 flex justify-between">
                <dt className="text-[var(--ink-muted)]">Trigger chống sửa/xóa WORM</dt>
                <dd className={ha.database?.worm_triggers_active ? "font-semibold text-[var(--safe)]" : "font-semibold text-[var(--danger)]"}>
                  {ha.database?.worm_triggers_active ? "Đang bảo vệ" : "Chưa kích hoạt"}
                </dd>
              </div>
              <div className="py-2 flex justify-between">
                <dt className="text-[var(--ink-muted)]">Bản ghi nhiệt độ / kiểm toán</dt>
                <dd className="font-semibold tabular-nums text-[var(--ink-primary)]">
                  {ha.database?.telemetry_count ?? 0} / {ha.database?.audit_count ?? 0}
                </dd>
              </div>
              <div className="py-2 flex justify-between">
                <dt className="text-[var(--ink-muted)]">Độ trễ truy vấn DB</dt>
                <dd className="font-semibold tabular-nums text-[var(--ink-primary)]">
                  {ha.database?.latency_ms != null ? `${ha.database.latency_ms} ms` : "N/A"}
                </dd>
              </div>
            </dl>
          </div>
        </div>

        {demoMode && (user.role === "admin" || user.role === "operator") && (
          <div className="px-6 py-4 border-t border-[var(--border-hairline)] bg-[var(--bg-canvas)] flex flex-wrap items-center gap-3 text-[13px]">
            <span className="font-semibold text-[var(--ink-secondary)]">Bộ kích mô phỏng cục bộ:</span>
            <button
              disabled={busy}
              onClick={() =>
                injectDemo(
                  { event_kind: "temp", device_id: user.site_scope === "site-hn" ? "hn-fridge-01" : "hcm-fridge-01", temp: 9.6 },
                  "Bơm quá nhiệt 9.6°C"
                )
              }
              className="px-3 py-1.5 rounded-md bg-white border border-[var(--border-strong)] hover:border-[var(--danger)] text-[var(--danger)] font-semibold clinical-transition"
            >
              Bơm quá nhiệt 9.6°C
            </button>
            <button
              disabled={busy}
              onClick={() =>
                injectDemo(
                  { event_kind: "lwt_offline", device_id: user.site_scope === "site-hn" ? "hn-fridge-01" : "hcm-fridge-01" },
                  "Mất nguồn LWT"
                )
              }
              className="px-3 py-1.5 rounded-md bg-white border border-[var(--border-strong)] hover:border-[var(--warn)] text-[var(--warn)] font-semibold clinical-transition"
            >
              Rút nguồn LWT
            </button>
            {user.role === "admin" && (
              <>
                <button
                  disabled={busy}
                  onClick={() => injectDemo({ event_kind: "node_toggle", node_name: "iot-kafka-2", node_up: false }, "Tắt iot-kafka-2")}
                  className="px-3 py-1.5 rounded-md bg-white border border-[var(--border-strong)] font-semibold text-[var(--ink-secondary)] clinical-transition"
                >
                  Tắt kafka-2
                </button>
                <button
                  disabled={busy}
                  onClick={() => injectDemo({ event_kind: "node_toggle", node_name: "iot-kafka-2", node_up: true }, "Bật lại iot-kafka-2")}
                  className="px-3 py-1.5 rounded-md bg-white border border-[var(--border-strong)] font-semibold text-[var(--safe)] clinical-transition"
                >
                  Khôi phục kafka-2
                </button>
              </>
            )}
          </div>
        )}
      </section>

      {/* Maintenance Mode Dialog */}
      {maintTarget && (
        <div className="fixed inset-0 z-50 bg-slate-900/50 backdrop-blur-xs flex items-center justify-center p-4">
          <div className="bg-white border border-[var(--border-hairline)] rounded-xl shadow-2xl p-6 w-full max-w-md space-y-4">
            <h3 className="text-lg font-bold text-[var(--ink-primary)]">
              Bật chế độ bảo trì cho {maintTarget.device_id}
            </h3>
            <p className="text-[13px] text-[var(--ink-muted)]">
              Hệ thống vẫn lưu toàn bộ mẫu nhiệt độ vào PostgreSQL để bảo toàn chuỗi dữ liệu GDP, nhưng tạm ngừng mở sự cố giả trong thời gian kỹ thuật thao tác.
            </p>
            <div>
              <label className="block text-[13px] font-semibold text-[var(--ink-secondary)] mb-1">Lý do bảo trì</label>
              <input
                value={maintReason}
                onChange={(e) => setMaintReason(e.target.value)}
                className="w-full px-3 py-2 bg-[var(--bg-canvas)] border border-[var(--border-strong)] rounded-lg text-[14px] text-[var(--ink-primary)] focus:outline-none focus:border-[var(--accent)]"
              />
            </div>
            <div>
              <label className="block text-[13px] font-semibold text-[var(--ink-secondary)] mb-1">Thời lượng tự tắt (phút)</label>
              <input
                type="number"
                min={5}
                max={480}
                value={maintDuration}
                onChange={(e) => setMaintDuration(e.target.value)}
                className="w-full px-3 py-2 bg-[var(--bg-canvas)] border border-[var(--border-strong)] rounded-lg text-[14px] tabular-nums text-[var(--ink-primary)] focus:outline-none focus:border-[var(--accent)]"
              />
            </div>
            <div className="flex justify-end gap-2 pt-2">
              <button
                onClick={() => setMaintTarget(null)}
                className="px-4 py-2 rounded-lg border border-[var(--border-strong)] text-[13px] font-semibold text-[var(--ink-secondary)] hover:bg-[var(--bg-subtle)] clinical-transition"
              >
                Hủy
              </button>
              <button
                disabled={busy}
                onClick={() => toggleMaintenance(maintTarget, true)}
                className="px-4 py-2 rounded-lg bg-[var(--accent)] hover:bg-[var(--accent-hover)] text-white text-[13px] font-semibold clinical-transition"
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

function MetricCell({ label, value, note, tone = "text-[var(--ink-primary)]" }) {
  return (
    <div className="p-5">
      <div className="text-[13px] font-medium text-[var(--ink-muted)]">{label}</div>
      <div className={`text-2xl font-extrabold tabular-nums tracking-[-0.02em] mt-1.5 ${tone}`}>{value}</div>
      <div className="text-[13px] text-[var(--ink-muted)] mt-1">{note}</div>
    </div>
  );
}

function NodeStatusText({ up, label }) {
  return (
    <span className={`text-[13px] font-bold ${up ? "text-[var(--safe)]" : "text-[var(--danger)]"}`}>
      {label}
    </span>
  );
}
