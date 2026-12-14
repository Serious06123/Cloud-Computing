import React, { useState } from "react";
import { AlertTriangle, CheckCircle2, Lock, ShieldAlert, ClipboardCheck } from "lucide-react";
import { apiRequest, fmtDateTime } from "../api";

const STEPS = [
  { key: "OPEN", label: "1. Alert Mở" },
  { key: "ACKNOWLEDGED", label: "2. Operator Ack" },
  { key: "QUARANTINED", label: "3. Cách ly (Quarantine)" },
  { key: "CLOSED", label: "4. QA CAPA Đóng" },
];

function stepIndex(status) {
  if (status === "OPEN") return 0;
  if (status === "ACKNOWLEDGED") return 1;
  if (status === "QUARANTINED") return 2;
  return 3;
}

export default function IncidentsTab({ user, incidents, onRefresh, notify }) {
  const [selected, setSelected] = useState(null);
  const [ackNote, setAckNote] = useState("Đã kiểm tra tủ tại kho, xác nhận nhiệt độ vượt ngưỡng, đang kích hoạt tủ dự phòng.");
  const [lotCode, setLotCode] = useState("LOT-VAC-2026-A01");
  const [quarNote, setQuarNote] = useState("Đã chuyển lô hàng sang khu cách ly vật lý & khóa xuất kho.");
  const [qaDecision, setQaDecision] = useState("RELEASE");
  const [capaRoot, setCapaRoot] = useState("Cửa tủ đóng không kín do gioăng cao su lão hóa làm nhiệt độ tăng dần.");
  const [capaAction, setCapaAction] = useState("Thay gioăng cửa mới, kiểm tra MKT trong giới hạn ổn định của nhà sản xuất và bổ sung lịch bảo trì.");
  const [busy, setBusy] = useState(false);

  const activeInc = selected ? incidents.find((i) => i.id === selected.id) || selected : incidents[0] || null;

  async function doAction(url, body, okMsg) {
    setBusy(true);
    try {
      const res = await apiRequest(url, { method: "POST", body });
      notify(okMsg, "success");
      if (res.incident) setSelected(res.incident);
      onRefresh();
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="grid grid-cols-1 lg:grid-cols-12 gap-5">
      {/* Left: Incident Queue */}
      <div className="lg:col-span-7 bg-slate-900 border border-slate-800 rounded-2xl p-5">
        <div className="flex items-center justify-between mb-4">
          <div>
            <h2 className="text-base font-bold text-white">Hàng đợi Sự cố Chuỗi lạnh GDP</h2>
            <p className="text-xs text-slate-400">
              Quy trình tách biệt nhiệm vụ (SoD): Operator chi nhánh Ack/Quarantine → QA độc quyền ký duyệt Release/Reject + CAPA
            </p>
          </div>
          <span className="text-xs font-mono px-2.5 py-1 rounded bg-slate-800 text-slate-300">
            {incidents.length} sự cố
          </span>
        </div>

        {incidents.length === 0 ? (
          <div className="p-8 text-center text-sm text-slate-500 border border-dashed border-slate-800 rounded-xl">
            Không có sự cố nào trong phạm vi ({user.site_scope}). Hệ thống đang vận hành an toàn chuẩn GDP 2.0–8.0°C!
          </div>
        ) : (
          <div className="space-y-2.5 max-h-[600px] overflow-y-auto pr-1">
            {incidents.map((inc) => {
              const isSelected = activeInc && activeInc.id === inc.id;
              return (
                <button
                  key={inc.id}
                  onClick={() => setSelected(inc)}
                  className={`w-full text-left p-3.5 rounded-xl border transition ${
                    isSelected
                      ? "bg-sky-500/10 border-sky-500/60"
                      : "bg-slate-950/60 border-slate-800 hover:border-slate-700"
                  }`}
                >
                  <div className="flex items-center justify-between gap-2 mb-1">
                    <div className="flex items-center gap-2">
                      <span className="font-mono text-xs text-slate-400">#{inc.id}</span>
                      <span className="font-mono font-bold text-sm text-white">{inc.device_id}</span>
                      <span className="text-[11px] font-mono px-1.5 py-0.5 rounded bg-slate-800 text-slate-300">
                        {inc.site_id}
                      </span>
                    </div>
                    <span
                      className={`text-[11px] font-bold px-2 py-0.5 rounded-full ${
                        inc.severity === "P1_CRITICAL"
                          ? "bg-rose-500/20 text-rose-300"
                          : "bg-amber-500/20 text-amber-300"
                      }`}
                    >
                      {inc.severity}
                    </span>
                  </div>
                  <div className="flex flex-wrap items-center justify-between text-xs text-slate-400 mt-1.5">
                    <span>
                      {inc.incident_type} • Peak:{" "}
                      <strong className="text-slate-200">
                        {inc.peak_temp != null ? `${inc.peak_temp}°C` : "LWT"}
                      </strong>{" "}
                      • MKT:{" "}
                      <strong className="text-sky-300">
                        {inc.mkt_celsius != null ? `${inc.mkt_celsius}°C` : "—"}
                      </strong>
                    </span>
                    <StatusBadge status={inc.status} />
                  </div>
                </button>
              );
            })}
          </div>
        )}
      </div>

      {/* Right: Selected Incident Detail & Role-Based Action Drawer */}
      <div className="lg:col-span-5 bg-slate-900 border border-slate-800 rounded-2xl p-5">
        {!activeInc ? (
          <div className="text-sm text-slate-500 text-center py-12">Chọn một sự cố bên trái để xem chi tiết và xử lý.</div>
        ) : (
          <div className="space-y-4">
            <div className="flex items-center justify-between">
              <h3 className="text-base font-bold text-white">
                Sự cố #{activeInc.id} — <span className="font-mono text-sky-300">{activeInc.device_id}</span>
              </h3>
              <StatusBadge status={activeInc.status} />
            </div>

            {/* 4-Step Pipeline Bar */}
            <div className="grid grid-cols-4 gap-1.5">
              {STEPS.map((st, idx) => {
                const done = idx <= stepIndex(activeInc.status);
                return (
                  <div
                    key={st.key}
                    className={`p-2 rounded-lg text-center text-[11px] font-semibold border ${
                      done
                        ? "bg-sky-500/15 border-sky-500/40 text-sky-200"
                        : "bg-slate-950 border-slate-800 text-slate-500"
                    }`}
                  >
                    {st.label}
                  </div>
                );
              })}
            </div>

            {/* Metrics Summary */}
            <div className="grid grid-cols-2 gap-2.5 text-xs">
              <InfoBox label="Loại sự cố" value={activeInc.incident_type} />
              <InfoBox label="Thời điểm mở" value={fmtDateTime(activeInc.opened_at)} />
              <InfoBox
                label="Đỉnh nhiệt / MKT (USP <1079>)"
                value={`${activeInc.peak_temp ?? "—"}°C / ${activeInc.mkt_celsius ?? "—"}°C`}
              />
              <InfoBox label="Mã lô cách ly" value={activeInc.quarantine_lot || "Chưa gắn mã lô"} />
            </div>

            {activeInc.ack_by && (
              <div className="p-3 rounded-xl bg-slate-950 border border-slate-800 text-xs space-y-1">
                <div className="text-sky-300 font-semibold">Operator Ack ({activeInc.ack_by})</div>
                <div className="text-slate-300">{activeInc.ack_note}</div>
              </div>
            )}

            {activeInc.quarantined_by && (
              <div className="p-3 rounded-xl bg-orange-500/10 border border-orange-500/30 text-xs space-y-1">
                <div className="text-orange-300 font-semibold">
                  Quarantined ({activeInc.quarantined_by}) — Lô: {activeInc.quarantine_lot}
                </div>
                <div className="text-slate-300">{activeInc.quarantine_note}</div>
              </div>
            )}

            {activeInc.qa_by && (
              <div className="p-3 rounded-xl bg-emerald-500/10 border border-emerald-500/30 text-xs space-y-1">
                <div className="text-emerald-300 font-semibold flex items-center gap-1.5">
                  <CheckCircle2 className="w-4 h-4" />
                  QA Disposition: {activeInc.qa_decision} ({activeInc.qa_by})
                </div>
                <div className="text-slate-200"><strong>Root Cause:</strong> {activeInc.capa_root_cause}</div>
                <div className="text-slate-200"><strong>CAPA Action:</strong> {activeInc.capa_action}</div>
              </div>
            )}

            {/* Action Forms Based on Current Status & User Role */}
            {activeInc.status === "OPEN" && user.role === "operator" && (
              <div className="p-4 rounded-xl bg-slate-950 border border-sky-500/30 space-y-3">
                <div className="text-xs font-bold text-sky-300 flex items-center gap-1.5">
                  <AlertTriangle className="w-4 h-4" /> Bước 1: Xác nhận tiếp nhận (Operator Ack)
                </div>
                <textarea
                  rows={2}
                  value={ackNote}
                  onChange={(e) => setAckNote(e.target.value)}
                  className="w-full p-2.5 bg-slate-900 border border-slate-700 rounded-lg text-xs text-white"
                />
                <button
                  disabled={busy}
                  onClick={() =>
                    doAction(`/api/incidents/${activeInc.id}/ack`, { note: ackNote }, `Đã Ack sự cố #${activeInc.id}`)
                  }
                  className="w-full py-2 rounded-lg bg-sky-500 hover:bg-sky-400 text-slate-950 text-xs font-bold"
                >
                  Xác nhận tiếp nhận (Acknowledge)
                </button>
              </div>
            )}

            {(activeInc.status === "OPEN" || activeInc.status === "ACKNOWLEDGED") && user.role === "operator" && (
              <div className="p-4 rounded-xl bg-slate-950 border border-orange-500/30 space-y-3">
                <div className="text-xs font-bold text-orange-300 flex items-center gap-1.5">
                  <ShieldAlert className="w-4 h-4" /> Bước 2: Cách ly lô hàng (Quarantine)
                </div>
                <input
                  value={lotCode}
                  onChange={(e) => setLotCode(e.target.value)}
                  placeholder="Mã lô vaccine (vd: LOT-VAC-2026-A01)"
                  className="w-full px-3 py-2 bg-slate-900 border border-slate-700 rounded-lg text-xs text-white font-mono"
                />
                <textarea
                  rows={2}
                  value={quarNote}
                  onChange={(e) => setQuarNote(e.target.value)}
                  className="w-full p-2.5 bg-slate-900 border border-slate-700 rounded-lg text-xs text-white"
                />
                <button
                  disabled={busy}
                  onClick={() =>
                    doAction(
                      `/api/incidents/${activeInc.id}/quarantine`,
                      { quarantine_lot: lotCode, note: quarNote },
                      `Đã gắn cách ly lô ${lotCode} cho sự cố #${activeInc.id}`
                    )
                  }
                  className="w-full py-2 rounded-lg bg-orange-500 hover:bg-orange-400 text-slate-950 text-xs font-bold"
                >
                  Khóa xuất & Cách ly lô hàng (Quarantine)
                </button>
              </div>
            )}

            {activeInc.status === "QUARANTINED" && user.role === "qa" && (
              <div className="p-4 rounded-xl bg-slate-950 border border-emerald-500/30 space-y-3">
                <div className="text-xs font-bold text-emerald-300 flex items-center gap-1.5">
                  <ClipboardCheck className="w-4 h-4" /> Bước 3: Thẩm định QA & Đóng phiếu CAPA (Độc quyền QA)
                </div>
                <div className="grid grid-cols-2 gap-2">
                  <button
                    type="button"
                    onClick={() => setQaDecision("RELEASE")}
                    className={`py-2 rounded-lg text-xs font-bold border ${
                      qaDecision === "RELEASE"
                        ? "bg-emerald-500/25 border-emerald-400 text-emerald-200"
                        : "bg-slate-900 border-slate-700 text-slate-400"
                    }`}
                  >
                    RELEASE (Mở khóa)
                  </button>
                  <button
                    type="button"
                    onClick={() => setQaDecision("REJECT")}
                    className={`py-2 rounded-lg text-xs font-bold border ${
                      qaDecision === "REJECT"
                        ? "bg-rose-500/25 border-rose-400 text-rose-200"
                        : "bg-slate-900 border-slate-700 text-slate-400"
                    }`}
                  >
                    REJECT (Hủy lô)
                  </button>
                </div>
                <div>
                  <label className="block text-[11px] text-slate-400 mb-1">Nguyên nhân gốc (Root Cause ≥ 10 ký tự)</label>
                  <textarea
                    rows={2}
                    value={capaRoot}
                    onChange={(e) => setCapaRoot(e.target.value)}
                    className="w-full p-2 bg-slate-900 border border-slate-700 rounded-lg text-xs text-white"
                  />
                </div>
                <div>
                  <label className="block text-[11px] text-slate-400 mb-1">Hành động CAPA (Khắc phục & Phòng ngừa ≥ 10 ký tự)</label>
                  <textarea
                    rows={2}
                    value={capaAction}
                    onChange={(e) => setCapaAction(e.target.value)}
                    className="w-full p-2 bg-slate-900 border border-slate-700 rounded-lg text-xs text-white"
                  />
                </div>
                <button
                  disabled={busy}
                  onClick={() =>
                    doAction(
                      `/api/incidents/${activeInc.id}/qa-resolve`,
                      { decision: qaDecision, capa_root_cause: capaRoot, capa_action: capaAction },
                      `QA đã ký duyệt ${qaDecision} & đóng CAPA cho sự cố #${activeInc.id}`
                    )
                  }
                  className="w-full py-2 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-slate-950 text-xs font-bold"
                >
                  Ký duyệt QA & Đóng phiếu CAPA
                </button>
              </div>
            )}

            {/* Separation of Duties Explanation Banner */}
            {activeInc.status === "QUARANTINED" && user.role !== "qa" && (
              <div className="p-3 rounded-xl bg-slate-950 border border-slate-700 text-xs text-slate-300 flex items-start gap-2">
                <Lock className="w-4 h-4 text-amber-400 shrink-0 mt-0.5" />
                <span>
                  <strong>Separation of Duties (SoD):</strong> Vai trò <code>{user.role}</code> không được phép phê duyệt mở khóa/hủy lô hàng. Hãy đăng nhập <code>qa_officer</code> để ký duyệt CAPA.
                </span>
              </div>
            )}
            {(activeInc.status === "OPEN" || activeInc.status === "ACKNOWLEDGED") && user.role !== "operator" && (
              <div className="p-3 rounded-xl bg-slate-950 border border-slate-700 text-xs text-slate-300 flex items-start gap-2">
                <Lock className="w-4 h-4 text-sky-400 shrink-0 mt-0.5" />
                <span>
                  <strong>Separation of Duties (SoD):</strong> Bước Ack & Quarantine thuộc quyền Thủ kho chi nhánh (<code>operator_{activeInc.site_id === "site-hn" ? "hn" : "hcm"}</code>).
                </span>
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  );
}

function StatusBadge({ status }) {
  const styles = {
    OPEN: "bg-rose-500/20 text-rose-300",
    ACKNOWLEDGED: "bg-sky-500/20 text-sky-300",
    QUARANTINED: "bg-orange-500/20 text-orange-300",
    CLOSED_RELEASED: "bg-emerald-500/20 text-emerald-300",
    CLOSED_REJECTED: "bg-purple-500/20 text-purple-300",
  };
  return (
    <span className={`text-[11px] font-bold px-2 py-0.5 rounded-full ${styles[status] || "bg-slate-800 text-slate-300"}`}>
      {status}
    </span>
  );
}

function InfoBox({ label, value }) {
  return (
    <div className="p-2.5 rounded-lg bg-slate-950 border border-slate-800">
      <div className="text-[11px] text-slate-500">{label}</div>
      <div className="text-xs text-slate-100 font-semibold mt-0.5 break-all">{value}</div>
    </div>
  );
}
