import React, { useState } from "react";
import { Lock } from "lucide-react";
import { apiRequest, fmtDateTime } from "../api";

const WORKFLOW_STEPS = [
  { key: "OPEN", label: "Bước 1: Cảnh báo mở" },
  { key: "ACKNOWLEDGED", label: "Bước 2: Thủ kho tiếp nhận" },
  { key: "QUARANTINED", label: "Bước 3: Cách ly lô hàng" },
  { key: "CLOSED", label: "Bước 4: QA đóng CAPA" },
];

function stepIndex(status) {
  if (status === "OPEN") return 0;
  if (status === "ACKNOWLEDGED") return 1;
  if (status === "QUARANTINED") return 2;
  return 3;
}

export default function IncidentsTab({ user, incidents, onRefresh, notify }) {
  const [selected, setSelected] = useState(null);
  const [ackNote, setAckNote] = useState("Đã kiểm tra tủ tại kho, xác nhận nhiệt độ vượt ngưỡng và kích hoạt tủ dự phòng.");
  const [lotCode, setLotCode] = useState("LOT-VAC-2026-A01");
  const [quarNote, setQuarNote] = useState("Đã chuyển lô hàng sang khu cách ly vật lý và khóa xuất kho.");
  const [qaDecision, setQaDecision] = useState("RELEASE");
  const [capaRoot, setCapaRoot] = useState("Cửa tủ đóng không kín do gioăng cao su lão hóa làm nhiệt độ tăng dần.");
  const [capaAction, setCapaAction] = useState("Thay gioăng cửa mới, xác minh MKT trong giới hạn ổn định của nhà sản xuất và bổ sung lịch bảo trì.");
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
    <div className="bg-white border border-[var(--border-hairline)] rounded-xl overflow-hidden">
      <div className="px-6 py-5 border-b border-[var(--border-hairline)] flex flex-wrap items-baseline justify-between gap-2">
        <div>
          <h1 className="text-2xl font-extrabold tracking-[-0.025em] text-[var(--ink-primary)]">
            Quy trình xử lý sự cố chuỗi lạnh GDP và CAPA
          </h1>
          <p className="text-[15px] text-[var(--ink-muted)] mt-1">
            Tách biệt nhiệm vụ nghiêm ngặt: Thủ kho chi nhánh tiếp nhận và cách ly lô hàng, chuyên viên QA độc quyền phê duyệt mở khóa hoặc hủy lô.
          </p>
        </div>
        <span className="text-[13px] font-semibold tabular-nums text-[var(--ink-secondary)]">
          Tổng cộng {incidents.length} sự cố trong phạm vi
        </span>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-12 divide-y lg:divide-y-0 lg:divide-x divide-[var(--border-hairline)]">
        {/* Left Incident Queue */}
        <div className="lg:col-span-6">
          {incidents.length === 0 ? (
            <div className="p-10 text-center text-[15px] text-[var(--ink-muted)]">
              Chưa ghi nhận sự cố nào trong phạm vi ({user.site_scope}). Hệ thống đang duy trì an toàn nhiệt độ GDP.
            </div>
          ) : (
            <div className="divide-y divide-[var(--border-hairline)] max-h-[680px] overflow-y-auto">
              {incidents.map((inc) => {
                const isSelected = activeInc && activeInc.id === inc.id;
                return (
                  <button
                    key={inc.id}
                    type="button"
                    onClick={() => setSelected(inc)}
                    className={`w-full text-left px-6 py-4 clinical-transition ${
                      isSelected ? "bg-[var(--accent-tint)]" : "hover:bg-[var(--bg-canvas)]"
                    }`}
                  >
                    <div className="flex items-baseline justify-between gap-3">
                      <div className="font-bold text-[15px] text-[var(--ink-primary)]">
                        #{inc.id} {inc.device_id}{" "}
                        <span className="font-normal text-[13px] text-[var(--ink-muted)]">({inc.site_id})</span>
                      </div>
                      <span
                        className={`text-[13px] font-bold ${
                          inc.severity === "P1_CRITICAL" ? "text-[var(--danger)]" : "text-[var(--warn)]"
                        }`}
                      >
                        {inc.severity}
                      </span>
                    </div>
                    <div className="mt-1.5 flex flex-wrap items-baseline justify-between gap-2 text-[13px] text-[var(--ink-secondary)] tabular-nums">
                      <span>
                        {inc.incident_type}, đỉnh {inc.peak_temp != null ? `${inc.peak_temp}°C` : "LWT"}, MKT{" "}
                        {inc.mkt_celsius != null ? `${inc.mkt_celsius}°C` : "chưa tính"}
                      </span>
                      <StatusText status={inc.status} />
                    </div>
                  </button>
                );
              })}
            </div>
          )}
        </div>

        {/* Right Detail & Workflow Actions */}
        <div className="lg:col-span-6 p-6">
          {!activeInc ? (
            <div className="py-16 text-center text-[15px] text-[var(--ink-muted)]">
              Chọn một sự cố ở danh sách bên trái để xem hồ sơ và thực hiện bước xử lý tiếp theo.
            </div>
          ) : (
            <div className="space-y-6">
              <div className="flex items-baseline justify-between gap-3 pb-4 border-b border-[var(--border-hairline)]">
                <h2 className="text-xl font-bold text-[var(--ink-primary)]">
                  Hồ sơ sự cố #{activeInc.id}: {activeInc.device_id}
                </h2>
                <StatusText status={activeInc.status} />
              </div>

              {/* Clean 4-Step Progress Bar */}
              <ol className="grid grid-cols-2 sm:grid-cols-4 gap-2">
                {WORKFLOW_STEPS.map((st, idx) => {
                  const done = idx <= stepIndex(activeInc.status);
                  return (
                    <li
                      key={st.key}
                      className={`pt-2 border-t-2 text-[13px] ${
                        done
                          ? "border-[var(--accent)] text-[var(--ink-primary)] font-semibold"
                          : "border-[var(--border-hairline)] text-[var(--ink-muted)]"
                      }`}
                    >
                      {st.label}
                    </li>
                  );
                })}
              </ol>

              {/* Key Incident Metrics */}
              <dl className="grid grid-cols-2 gap-x-6 gap-y-3 text-[13px] py-4 border-t border-b border-[var(--border-hairline)]">
                <div>
                  <dt className="text-[var(--ink-muted)]">Loại sự cố</dt>
                  <dd className="font-semibold text-[var(--ink-primary)] mt-0.5">{activeInc.incident_type}</dd>
                </div>
                <div>
                  <dt className="text-[var(--ink-muted)]">Thời điểm phát hiện</dt>
                  <dd className="font-semibold tabular-nums text-[var(--ink-primary)] mt-0.5">
                    {fmtDateTime(activeInc.opened_at)}
                  </dd>
                </div>
                <div>
                  <dt className="text-[var(--ink-muted)]">Đỉnh nhiệt độ / MKT USP &lt;1079&gt;</dt>
                  <dd className="font-semibold tabular-nums text-[var(--ink-primary)] mt-0.5">
                    {activeInc.peak_temp ?? "N/A"}°C / {activeInc.mkt_celsius ?? "N/A"}°C
                  </dd>
                </div>
                <div>
                  <dt className="text-[var(--ink-muted)]">Mã lô cách ly</dt>
                  <dd className="font-semibold text-[var(--ink-primary)] mt-0.5">
                    {activeInc.quarantine_lot || "Chưa gắn mã lô"}
                  </dd>
                </div>
              </dl>

              {/* Audit History of This Incident */}
              {(activeInc.ack_by || activeInc.quarantined_by || activeInc.qa_by) && (
                <div className="space-y-3 text-[13px] bg-[var(--bg-canvas)] rounded-lg p-4">
                  {activeInc.ack_by && (
                    <div>
                      <span className="font-semibold text-[var(--accent)]">Tiếp nhận ({activeInc.ack_by}):</span>{" "}
                      <span className="text-[var(--ink-secondary)]">{activeInc.ack_note}</span>
                    </div>
                  )}
                  {activeInc.quarantined_by && (
                    <div>
                      <span className="font-semibold text-[var(--warn)]">
                        Cách ly ({activeInc.quarantined_by}, lô {activeInc.quarantine_lot}):
                      </span>{" "}
                      <span className="text-[var(--ink-secondary)]">{activeInc.quarantine_note}</span>
                    </div>
                  )}
                  {activeInc.qa_by && (
                    <div className="pt-2 border-t border-[var(--border-hairline)] space-y-1">
                      <div className="font-bold text-[var(--safe)]">
                        Phán quyết QA ({activeInc.qa_by}): {activeInc.qa_decision}
                      </div>
                      <div className="text-[var(--ink-secondary)]">
                        <strong>Nguyên nhân gốc:</strong> {activeInc.capa_root_cause}
                      </div>
                      <div className="text-[var(--ink-secondary)]">
                        <strong>Hành động CAPA:</strong> {activeInc.capa_action}
                      </div>
                    </div>
                  )}
                </div>
              )}

              {/* Operator ACK Form */}
              {activeInc.status === "OPEN" && user.role === "operator" && (
                <div className="space-y-3 pt-2">
                  <h3 className="text-[15px] font-bold text-[var(--ink-primary)]">Xác nhận tiếp nhận tại kho</h3>
                  <textarea
                    rows={2}
                    value={ackNote}
                    onChange={(e) => setAckNote(e.target.value)}
                    className="w-full p-3 bg-[var(--bg-canvas)] border border-[var(--border-strong)] rounded-lg text-[14px] text-[var(--ink-primary)] focus:outline-none focus:border-[var(--accent)]"
                  />
                  <button
                    disabled={busy}
                    onClick={() =>
                      doAction(`/api/incidents/${activeInc.id}/ack`, { note: ackNote }, `Đã tiếp nhận sự cố #${activeInc.id}.`)
                    }
                    className="px-4 py-2.5 rounded-lg bg-[var(--accent)] hover:bg-[var(--accent-hover)] text-white text-[14px] font-semibold clinical-transition"
                  >
                    Xác nhận tiếp nhận (Acknowledge)
                  </button>
                </div>
              )}

              {/* Operator Quarantine Form */}
              {(activeInc.status === "OPEN" || activeInc.status === "ACKNOWLEDGED") && user.role === "operator" && (
                <div className="space-y-3 pt-4 border-t border-[var(--border-hairline)]">
                  <h3 className="text-[15px] font-bold text-[var(--ink-primary)]">Cách ly lô hàng và khóa xuất kho</h3>
                  <input
                    value={lotCode}
                    onChange={(e) => setLotCode(e.target.value)}
                    placeholder="Mã lô vaccine (ví dụ LOT-VAC-2026-A01)"
                    className="w-full px-3 py-2.5 bg-[var(--bg-canvas)] border border-[var(--border-strong)] rounded-lg text-[14px] text-[var(--ink-primary)] focus:outline-none focus:border-[var(--accent)]"
                  />
                  <textarea
                    rows={2}
                    value={quarNote}
                    onChange={(e) => setQuarNote(e.target.value)}
                    className="w-full p-3 bg-[var(--bg-canvas)] border border-[var(--border-strong)] rounded-lg text-[14px] text-[var(--ink-primary)] focus:outline-none focus:border-[var(--accent)]"
                  />
                  <button
                    disabled={busy}
                    onClick={() =>
                      doAction(
                        `/api/incidents/${activeInc.id}/quarantine`,
                        { quarantine_lot: lotCode, note: quarNote },
                        `Đã gắn cách ly lô ${lotCode} cho sự cố #${activeInc.id}.`
                      )
                    }
                    className="px-4 py-2.5 rounded-lg bg-[var(--warn)] hover:bg-amber-800 text-white text-[14px] font-semibold clinical-transition"
                  >
                    Khóa xuất và cách ly lô hàng
                  </button>
                </div>
              )}

              {/* QA Exclusive CAPA Form */}
              {activeInc.status === "QUARANTINED" && user.role === "qa" && (
                <div className="space-y-4 pt-2">
                  <h3 className="text-[15px] font-bold text-[var(--ink-primary)]">
                    Thẩm định chất lượng QA và đóng phiếu CAPA
                  </h3>

                  {/* Connected Segmented Decision Selector */}
                  <div className="inline-flex rounded-lg bg-[var(--bg-subtle)] p-1 border border-[var(--border-hairline)]">
                    <button
                      type="button"
                      onClick={() => setQaDecision("RELEASE")}
                      className={`px-4 py-1.5 rounded-md text-[13px] font-semibold clinical-transition ${
                        qaDecision === "RELEASE" ? "bg-white text-[var(--safe)] shadow-sm" : "text-[var(--ink-muted)]"
                      }`}
                    >
                      Mở khóa xuất kho (Release)
                    </button>
                    <button
                      type="button"
                      onClick={() => setQaDecision("REJECT")}
                      className={`px-4 py-1.5 rounded-md text-[13px] font-semibold clinical-transition ${
                        qaDecision === "REJECT" ? "bg-white text-[var(--danger)] shadow-sm" : "text-[var(--ink-muted)]"
                      }`}
                    >
                      Hủy lô hàng (Reject)
                    </button>
                  </div>

                  <div>
                    <label className="block text-[13px] font-semibold text-[var(--ink-secondary)] mb-1">
                      Nguyên nhân gốc (tối thiểu 10 ký tự)
                    </label>
                    <textarea
                      rows={2}
                      value={capaRoot}
                      onChange={(e) => setCapaRoot(e.target.value)}
                      className="w-full p-3 bg-[var(--bg-canvas)] border border-[var(--border-strong)] rounded-lg text-[14px] text-[var(--ink-primary)] focus:outline-none focus:border-[var(--accent)]"
                    />
                  </div>
                  <div>
                    <label className="block text-[13px] font-semibold text-[var(--ink-secondary)] mb-1">
                      Hành động khắc phục và phòng ngừa CAPA (tối thiểu 10 ký tự)
                    </label>
                    <textarea
                      rows={2}
                      value={capaAction}
                      onChange={(e) => setCapaAction(e.target.value)}
                      className="w-full p-3 bg-[var(--bg-canvas)] border border-[var(--border-strong)] rounded-lg text-[14px] text-[var(--ink-primary)] focus:outline-none focus:border-[var(--accent)]"
                    />
                  </div>
                  <button
                    disabled={busy}
                    onClick={() =>
                      doAction(
                        `/api/incidents/${activeInc.id}/qa-resolve`,
                        { decision: qaDecision, capa_root_cause: capaRoot, capa_action: capaAction },
                        `QA đã ký duyệt ${qaDecision} và đóng phiếu CAPA cho sự cố #${activeInc.id}.`
                      )
                    }
                    className="px-5 py-2.5 rounded-lg bg-[var(--safe)] hover:bg-teal-800 text-white text-[14px] font-semibold clinical-transition"
                  >
                    Ký duyệt QA và đóng phiếu CAPA
                  </button>
                </div>
              )}

              {/* Separation of Duties Notice */}
              {activeInc.status === "QUARANTINED" && user.role !== "qa" && (
                <div className="p-4 rounded-lg bg-[var(--bg-canvas)] border border-[var(--border-hairline)] text-[13px] text-[var(--ink-secondary)] flex items-start gap-2.5">
                  <Lock className="w-4 h-4 text-[var(--warn)] shrink-0 mt-0.5" />
                  <span>
                    Tách biệt nhiệm vụ (Separation of Duties): Vai trò <strong>{user.role}</strong> không có quyền mở khóa hoặc hủy lô hàng. Đăng nhập tài khoản <code>qa_officer</code> để ký duyệt CAPA.
                  </span>
                </div>
              )}
              {(activeInc.status === "OPEN" || activeInc.status === "ACKNOWLEDGED") && user.role !== "operator" && (
                <div className="p-4 rounded-lg bg-[var(--bg-canvas)] border border-[var(--border-hairline)] text-[13px] text-[var(--ink-secondary)] flex items-start gap-2.5">
                  <Lock className="w-4 h-4 text-[var(--accent)] shrink-0 mt-0.5" />
                  <span>
                    Bước tiếp nhận và cách ly thuộc thẩm quyền thủ kho chi nhánh (<code>operator_{activeInc.site_id === "site-hn" ? "hn" : "hcm"}</code>).
                  </span>
                </div>
              )}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

function StatusText({ status }) {
  const map = {
    OPEN: "text-[var(--danger)]",
    ACKNOWLEDGED: "text-[var(--accent)]",
    QUARANTINED: "text-[var(--warn)]",
    CLOSED_RELEASED: "text-[var(--safe)]",
    CLOSED_REJECTED: "text-purple-700",
  };
  return <span className={`text-[13px] font-bold ${map[status] || "text-[var(--ink-muted)]"}`}>{status}</span>;
}
