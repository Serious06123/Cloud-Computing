import React, { useEffect, useState } from "react";
import {
  CheckCircle2,
  Download,
  FileSpreadsheet,
  HardDrive,
  Lock,
  ShieldCheck,
  Trash2,
  AlertTriangle,
} from "lucide-react";
import { apiRequest, fmtBytes, fmtDateTime } from "../api";

export default function AuditBackupTab({ user, notify }) {
  const [logs, setLogs] = useState([]);
  const [verifyResult, setVerifyResult] = useState(null);
  const [backups, setBackups] = useState([]);
  const [busy, setBusy] = useState(false);

  async function loadAll() {
    if (user.role !== "qa" && user.role !== "admin") return;
    try {
      const aud = await apiRequest("/api/audit?limit=120");
      setLogs(aud.audit_logs || []);
      if (user.role === "admin") {
        const b = await apiRequest("/api/backups");
        setBackups(b.backups || []);
      }
    } catch (err) {
      notify(err.message, "error");
    }
  }

  useEffect(() => {
    loadAll();
  }, [user.username]);

  async function verifyChain() {
    setBusy(true);
    try {
      const res = await apiRequest("/api/audit/verify");
      setVerifyResult(res);
      notify(
        res.valid
          ? `Xác minh SHA-256 THÀNH CÔNG: ${res.checked_records}/${res.checked_records} bản ghi nguyên vẹn!`
          : `CẢNH BÁO GIẢ MẠO tại bản ghi #${res.broken_at_seq}!`,
        res.valid ? "success" : "error"
      );
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusy(false);
    }
  }

  async function testWormDelete() {
    setBusy(true);
    try {
      await apiRequest("/api/audit", { method: "DELETE" });
    } catch (err) {
      notify(`Đã CHẶN xóa log (HTTP ${err.status}): ${err.message}`, "info");
      loadAll();
    } finally {
      setBusy(false);
    }
  }

  async function createBackup() {
    setBusy(true);
    try {
      const res = await apiRequest("/api/backup", { method: "POST" });
      notify(`Đã tạo Backup nóng: ${res.backup.filename} (${fmtBytes(res.backup.size_bytes)})`, "success");
      loadAll();
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusy(false);
    }
  }

  if (user.role !== "qa" && user.role !== "admin") {
    return (
      <div className="bg-slate-900 border border-rose-500/30 rounded-2xl p-8 text-center">
        <Lock className="w-8 h-8 text-rose-400 mx-auto mb-2" />
        <h3 className="text-base font-bold text-white">Không đủ quyền truy cập Nhật ký Kiểm toán</h3>
        <p className="text-xs text-slate-400 mt-1">
          Theo nguyên tắc <strong>Least Privilege</strong>, chỉ <code>qa_officer</code> và <code>admin_ops</code> được xem Immutable Audit Trail.
        </p>
      </div>
    );
  }

  return (
    <div className="space-y-6">
      {/* Top Action Cards: Verify SHA-256 + Export GDP (QA) + Hot Backup (Admin) */}
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-4">
        {/* Cryptographic Verification */}
        <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5 flex flex-col justify-between">
          <div>
            <h3 className="text-sm font-bold text-white flex items-center gap-2 mb-1">
              <ShieldCheck className="w-4 h-4 text-emerald-400" />
              Kiểm chứng Toàn vẹn SHA-256 Hash Chain
            </h3>
            <p className="text-xs text-slate-400 mb-3">
              Tính lại mã băm SHA-256 từ bản ghi Genesis đến hiện tại + kiểm chứng WORM Trigger cấp PostgreSQL.
            </p>
            {verifyResult && (
              <div
                className={`p-2.5 rounded-lg text-xs mb-3 border ${
                  verifyResult.valid
                    ? "bg-emerald-500/15 border-emerald-500/40 text-emerald-200"
                    : "bg-rose-500/20 border-rose-500/40 text-rose-200"
                }`}
              >
                <div className="font-bold flex items-center gap-1.5">
                  {verifyResult.valid ? <CheckCircle2 className="w-4 h-4" /> : <AlertTriangle className="w-4 h-4" />}
                  {verifyResult.valid
                    ? `VALID — ${verifyResult.checked_records} bản ghi nguyên vẹn`
                    : `BROKEN tại #${verifyResult.broken_at_seq}`}
                </div>
                <div className="font-mono text-[10px] mt-1 truncate">Head: {verifyResult.head_hash}</div>
              </div>
            )}
          </div>
          <div className="flex gap-2">
            <button
              disabled={busy}
              onClick={verifyChain}
              className="flex-1 py-2 px-3 rounded-lg bg-emerald-500 hover:bg-emerald-400 text-slate-950 text-xs font-bold"
            >
              Verify SHA-256 Chain
            </button>
            <button
              disabled={busy}
              onClick={testWormDelete}
              title="Thử gửi DELETE /api/audit để chứng minh WORM chặn cả Admin"
              className="py-2 px-3 rounded-lg bg-rose-500/15 hover:bg-rose-500/25 border border-rose-500/40 text-rose-300 text-xs font-semibold flex items-center gap-1"
            >
              <Trash2 className="w-3.5 h-3.5" /> Test Xóa Log
            </button>
          </div>
        </div>

        {/* GDP Compliance Export (Strict SoD: QA Only) */}
        <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5 flex flex-col justify-between">
          <div>
            <h3 className="text-sm font-bold text-white flex items-center gap-2 mb-1">
              <FileSpreadsheet className="w-4 h-4 text-sky-400" />
              Xuất Báo cáo Tuân thủ GDP (Độc quyền QA)
            </h3>
            <p className="text-xs text-slate-400 mb-3">
              Xuất dữ liệu sự cố, MKT USP &lt;1079&gt;, CAPA và chuỗi bằng chứng kiểm toán cho thanh tra (chống CSV Formula Injection).
            </p>
          </div>
          {user.role === "qa" ? (
            <div className="flex gap-2">
              <a
                href="/api/export/gdp.csv"
                className="flex-1 py-2 px-3 rounded-lg bg-sky-500 hover:bg-sky-400 text-slate-950 text-xs font-bold text-center flex items-center justify-center gap-1.5"
              >
                <Download className="w-3.5 h-3.5" /> Tải GDP CSV
              </a>
              <a
                href="/api/export/compliance.json"
                className="flex-1 py-2 px-3 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-100 text-xs font-semibold text-center flex items-center justify-center gap-1.5"
              >
                <Download className="w-3.5 h-3.5" /> JSON Package
              </a>
            </div>
          ) : (
            <div className="p-2.5 rounded-lg bg-slate-950 border border-slate-800 text-xs text-slate-400 flex items-center gap-2">
              <Lock className="w-4 h-4 text-amber-400 shrink-0" />
              <span>Strict SoD: Chỉ <code>qa_officer</code> được Export báo cáo GDP.</span>
            </div>
          )}
        </div>

        {/* Cloud DB Backup (Strict SoD: Admin Only) */}
        <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5 flex flex-col justify-between">
          <div>
            <h3 className="text-sm font-bold text-white flex items-center gap-2 mb-1">
              <HardDrive className="w-4 h-4 text-amber-400" />
              Sao lưu Nóng Database (Độc quyền Admin)
            </h3>
            <p className="text-xs text-slate-400 mb-3">
              Tạo bản sao lưu nén nguyên tử (<code>pg_dump | gzip</code> trên PostgreSQL 16) phục vụ khôi phục thảm họa DR/RPO.
            </p>
          </div>
          {user.role === "admin" ? (
            <button
              disabled={busy}
              onClick={createBackup}
              className="w-full py-2 px-3 rounded-lg bg-amber-500 hover:bg-amber-400 text-slate-950 text-xs font-bold"
            >
              + Tạo Backup Snapshot Ngay
            </button>
          ) : (
            <div className="p-2.5 rounded-lg bg-slate-950 border border-slate-800 text-xs text-slate-400 flex items-center gap-2">
              <Lock className="w-4 h-4 text-amber-400 shrink-0" />
              <span>Strict SoD: Chỉ <code>admin_ops</code> được quản trị Backup hạ tầng.</span>
            </div>
          )}
        </div>
      </div>

      {/* Backup Snapshots List (Admin) */}
      {user.role === "admin" && backups.length > 0 && (
        <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5">
          <h3 className="text-sm font-bold text-white mb-3">Danh sách Bản sao lưu (Backup Snapshots)</h3>
          <div className="space-y-2">
            {backups.map((b) => (
              <div
                key={b.filename}
                className="flex items-center justify-between p-3 rounded-xl bg-slate-950 border border-slate-800 text-xs"
              >
                <div>
                  <span className="font-mono font-semibold text-amber-300">{b.filename}</span>
                  <span className="text-slate-400 ml-3">{fmtBytes(b.size_bytes)}</span>
                  <span className="text-slate-500 ml-3">{fmtDateTime(b.modified_at)}</span>
                </div>
                <a
                  href={`/api/backups/${encodeURIComponent(b.filename)}`}
                  className="px-3 py-1 rounded bg-slate-800 hover:bg-slate-700 text-sky-300 font-semibold flex items-center gap-1"
                >
                  <Download className="w-3.5 h-3.5" /> Tải về
                </a>
              </div>
            ))}
          </div>
        </div>
      )}

      {/* Immutable Audit Trail Table */}
      <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5 overflow-hidden">
        <div className="flex items-center justify-between mb-3">
          <h3 className="text-sm font-bold text-white">Nhật ký Kiểm toán Bất biến (Immutable Audit Trail — SHA-256)</h3>
          <button
            onClick={loadAll}
            className="text-xs px-3 py-1 rounded bg-slate-800 hover:bg-slate-700 text-slate-300"
          >
            Làm mới
          </button>
        </div>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead>
              <tr className="border-b border-slate-800 text-slate-400">
                <th className="py-2 pr-3">Seq</th>
                <th className="py-2 pr-3">Thời gian (UTC)</th>
                <th className="py-2 pr-3">Tác nhân (Role)</th>
                <th className="py-2 pr-3">Hành động</th>
                <th className="py-2 pr-3">Đối tượng / IP</th>
                <th className="py-2">SHA-256 Hash</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {logs.map((row) => {
                const isSecAlert =
                  row.action.includes("DENIED") || row.action.includes("TAMPER") || row.action.includes("FAILED");
                return (
                  <tr key={row.chain_seq} className="hover:bg-slate-800/30">
                    <td className="py-2.5 pr-3 font-mono text-slate-400">#{row.chain_seq}</td>
                    <td className="py-2.5 pr-3 font-mono text-slate-300 whitespace-nowrap">
                      {row.created_at_iso?.replace("T", " ").slice(0, 19)}
                    </td>
                    <td className="py-2.5 pr-3">
                      <span className="font-mono text-white">{row.actor_username}</span>{" "}
                      <span className="text-[10px] px-1.5 py-0.5 rounded bg-slate-800 text-slate-300">
                        {row.actor_role}
                      </span>
                    </td>
                    <td className="py-2.5 pr-3">
                      <span
                        className={`font-mono text-[11px] font-bold px-2 py-0.5 rounded ${
                          isSecAlert
                            ? "bg-rose-500/20 text-rose-300"
                            : "bg-sky-500/15 text-sky-300"
                        }`}
                      >
                        {row.action}
                      </span>
                    </td>
                    <td className="py-2.5 pr-3 font-mono text-slate-300">
                      {row.target_id} <span className="text-slate-500">({row.ip_address || "—"})</span>
                    </td>
                    <td className="py-2.5 font-mono text-[11px] text-emerald-400/90" title={row.record_hash}>
                      {row.record_hash.slice(0, 18)}…
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
