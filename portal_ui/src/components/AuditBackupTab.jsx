import React, { useEffect, useState } from "react";
import { Download, Lock, RefreshCw, Trash2 } from "lucide-react";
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
          ? `Xác minh chuỗi SHA-256 hợp lệ: ${res.checked_records} bản ghi nguyên vẹn.`
          : `Phát hiện bất thường chuỗi băm tại bản ghi #${res.broken_at_seq}.`,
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
      notify(`Đã chặn xóa nhật ký (HTTP ${err.status}): ${err.message}`, "info");
      loadAll();
    } finally {
      setBusy(false);
    }
  }

  async function createBackup() {
    setBusy(true);
    try {
      const res = await apiRequest("/api/backup", { method: "POST" });
      notify(`Đã tạo bản sao lưu nóng ${res.backup.filename} (${fmtBytes(res.backup.size_bytes)}).`, "success");
      loadAll();
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusy(false);
    }
  }

  if (user.role !== "qa" && user.role !== "admin") {
    return (
      <div className="bg-white border border-[var(--border-hairline)] rounded-xl p-10 text-center">
        <Lock className="w-7 h-7 text-[var(--danger)] mx-auto mb-3" />
        <h2 className="text-xl font-bold text-[var(--ink-primary)]">Không đủ quyền truy cập nhật ký kiểm toán</h2>
        <p className="text-[15px] text-[var(--ink-muted)] mt-1">
          Chỉ chuyên viên QA và quản trị Cloud mới được xem chuỗi kiểm toán bất biến SHA-256.
        </p>
      </div>
    );
  }

  return (
    <div className="space-y-8">
      {/* Unified Compliance & Backup Operations Strip (3-Column Hairline Split) */}
      <section className="bg-white border border-[var(--border-hairline)] rounded-xl overflow-hidden">
        <div className="px-6 py-5 border-b border-[var(--border-hairline)]">
          <h1 className="text-2xl font-extrabold tracking-[-0.025em] text-[var(--ink-primary)]">
            Kiểm toán bất biến SHA-256, báo cáo GDP và sao lưu cơ sở dữ liệu
          </h1>
          <p className="text-[15px] text-[var(--ink-muted)] mt-1">
            Bảo toàn toàn vẹn dữ liệu theo chuẩn 21 CFR Part 11 bằng PL/pgSQL WORM Trigger trên PostgreSQL 16.
          </p>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-3 divide-y lg:divide-y-0 lg:divide-x divide-[var(--border-hairline)]">
          {/* 1. Verify SHA-256 */}
          <div className="p-6 flex flex-col justify-between gap-4">
            <div>
              <h2 className="text-base font-bold text-[var(--ink-primary)]">Kiểm chứng chuỗi băm SHA-256</h2>
              <p className="text-[13px] text-[var(--ink-muted)] mt-1">
                Tính lại mã băm mật mã từ bản ghi gốc Genesis đến hiện tại để chứng minh không có dòng nào bị chỉnh sửa.
              </p>
              {verifyResult && (
                <div
                  className={`mt-3 p-3 rounded-lg text-[13px] border ${
                    verifyResult.valid
                      ? "bg-[var(--safe-tint)] border-teal-200 text-[var(--safe)]"
                      : "bg-[var(--danger-tint)] border-rose-200 text-[var(--danger)]"
                  }`}
                >
                  <div className="font-bold">
                    {verifyResult.valid
                      ? `Hợp lệ: ${verifyResult.checked_records} bản ghi nguyên vẹn`
                      : `Sai lệch tại #${verifyResult.broken_at_seq}`}
                  </div>
                  <div className="font-mono text-[12px] mt-1 truncate">Head: {verifyResult.head_hash}</div>
                </div>
              )}
            </div>
            <div className="flex flex-wrap gap-2">
              <button
                disabled={busy}
                onClick={verifyChain}
                className="px-4 py-2 rounded-lg bg-[var(--safe)] hover:bg-teal-800 text-white text-[13px] font-semibold clinical-transition"
              >
                Xác minh SHA-256
              </button>
              <button
                disabled={busy}
                onClick={testWormDelete}
                className="px-3.5 py-2 rounded-lg border border-[var(--border-strong)] hover:border-[var(--danger)] hover:text-[var(--danger)] text-[var(--ink-secondary)] text-[13px] font-semibold inline-flex items-center gap-1.5 clinical-transition"
              >
                <Trash2 className="w-3.5 h-3.5" /> Thử xóa log
              </button>
            </div>
          </div>

          {/* 2. Export GDP Report (QA Only) */}
          <div className="p-6 flex flex-col justify-between gap-4">
            <div>
              <h2 className="text-base font-bold text-[var(--ink-primary)]">Xuất báo cáo tuân thủ GDP</h2>
              <p className="text-[13px] text-[var(--ink-muted)] mt-1">
                Độc quyền chuyên viên QA. Xuất danh sách sự cố, MKT USP &lt;1079&gt;, CAPA và gói bằng chứng kiểm toán chống CSV Injection.
              </p>
            </div>
            {user.role === "qa" ? (
              <div className="flex flex-wrap gap-2">
                <a
                  href="/api/export/gdp.csv"
                  className="px-4 py-2 rounded-lg bg-[var(--accent)] hover:bg-[var(--accent-hover)] text-white text-[13px] font-semibold inline-flex items-center gap-1.5 clinical-transition"
                >
                  <Download className="w-3.5 h-3.5" /> Tải báo cáo CSV
                </a>
                <a
                  href="/api/export/compliance.json"
                  className="px-3.5 py-2 rounded-lg border border-[var(--border-strong)] hover:border-[var(--accent)] text-[var(--ink-secondary)] text-[13px] font-semibold inline-flex items-center gap-1.5 clinical-transition"
                >
                  <Download className="w-3.5 h-3.5" /> Gói JSON
                </a>
              </div>
            ) : (
              <div className="text-[13px] text-[var(--ink-muted)] flex items-center gap-2">
                <Lock className="w-4 h-4 text-[var(--warn)] shrink-0" />
                <span>Tách biệt nhiệm vụ: chỉ <code>qa_officer</code> được xuất báo cáo GDP.</span>
              </div>
            )}
          </div>

          {/* 3. Hot PostgreSQL Backup (Admin Only) */}
          <div className="p-6 flex flex-col justify-between gap-4">
            <div>
              <h2 className="text-base font-bold text-[var(--ink-primary)]">Sao lưu nóng PostgreSQL 16</h2>
              <p className="text-[13px] text-[var(--ink-muted)] mt-1">
                Độc quyền quản trị Cloud. Tạo bản chụp nén nguyên tử bằng <code>pg_dump | gzip</code> không làm gián đoạn luồng ghi.
              </p>
            </div>
            {user.role === "admin" ? (
              <div>
                <button
                  disabled={busy}
                  onClick={createBackup}
                  className="px-4 py-2 rounded-lg bg-[var(--accent)] hover:bg-[var(--accent-hover)] text-white text-[13px] font-semibold clinical-transition"
                >
                  Tạo bản sao lưu ngay
                </button>
              </div>
            ) : (
              <div className="text-[13px] text-[var(--ink-muted)] flex items-center gap-2">
                <Lock className="w-4 h-4 text-[var(--warn)] shrink-0" />
                <span>Tách biệt nhiệm vụ: chỉ <code>admin_ops</code> được quản trị sao lưu hạ tầng.</span>
              </div>
            )}
          </div>
        </div>
      </section>

      {/* Backup Snapshots Table */}
      {user.role === "admin" && backups.length > 0 && (
        <section className="bg-white border border-[var(--border-hairline)] rounded-xl overflow-hidden">
          <div className="px-6 py-4 border-b border-[var(--border-hairline)]">
            <h2 className="text-lg font-bold text-[var(--ink-primary)]">Danh sách bản sao lưu cơ sở dữ liệu</h2>
          </div>
          <div className="divide-y divide-[var(--border-hairline)] text-[13px]">
            {backups.map((b) => (
              <div key={b.filename} className="px-6 py-3 flex flex-wrap items-center justify-between gap-2">
                <div className="flex flex-wrap items-center gap-4">
                  <span className="font-mono font-semibold text-[var(--ink-primary)]">{b.filename}</span>
                  <span className="tabular-nums text-[var(--ink-muted)]">{fmtBytes(b.size_bytes)}</span>
                  <span className="tabular-nums text-[var(--ink-muted)]">{fmtDateTime(b.modified_at)}</span>
                </div>
                <a
                  href={`/api/backups/${encodeURIComponent(b.filename)}`}
                  className="text-[var(--accent)] hover:underline font-semibold inline-flex items-center gap-1"
                >
                  <Download className="w-3.5 h-3.5" /> Tải xuống
                </a>
              </div>
            ))}
          </div>
        </section>
      )}

      {/* Immutable Audit Trail Table */}
      <section className="bg-white border border-[var(--border-hairline)] rounded-xl overflow-hidden">
        <div className="px-6 py-4 border-b border-[var(--border-hairline)] flex items-center justify-between gap-3">
          <h2 className="text-lg font-bold text-[var(--ink-primary)]">Nhật ký kiểm toán bất biến (Audit Trail)</h2>
          <button
            onClick={loadAll}
            className="px-3 py-1.5 rounded-md border border-[var(--border-strong)] hover:bg-[var(--bg-subtle)] text-[13px] font-semibold text-[var(--ink-secondary)] inline-flex items-center gap-1.5 clinical-transition"
          >
            <RefreshCw className="w-3.5 h-3.5" /> Làm mới
          </button>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="border-b border-[var(--border-hairline)] bg-[var(--bg-canvas)] text-[13px] font-semibold text-[var(--ink-secondary)]">
                <th className="py-3 px-6">Thứ tự</th>
                <th className="py-3 px-4">Thời gian (UTC)</th>
                <th className="py-3 px-4">Tác nhân</th>
                <th className="py-3 px-4">Sự kiện</th>
                <th className="py-3 px-4">Đối tượng và IP</th>
                <th className="py-3 px-6">Mã băm SHA-256</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[var(--border-hairline)] text-[13px]">
              {logs.map((row) => {
                const isSecAlert =
                  row.action.includes("DENIED") || row.action.includes("TAMPER") || row.action.includes("FAILED");
                return (
                  <tr key={row.chain_seq} className="hover:bg-[var(--bg-canvas)] clinical-transition">
                    <td className="py-3 px-6 tabular-nums font-semibold text-[var(--ink-muted)]">#{row.chain_seq}</td>
                    <td className="py-3 px-4 tabular-nums text-[var(--ink-secondary)] whitespace-nowrap">
                      {row.created_at_iso?.replace("T", " ").slice(0, 19)}
                    </td>
                    <td className="py-3 px-4">
                      <span className="font-semibold text-[var(--ink-primary)]">{row.actor_username}</span>{" "}
                      <span className="text-[var(--ink-muted)]">({row.actor_role})</span>
                    </td>
                    <td className="py-3 px-4 font-mono font-semibold">
                      <span className={isSecAlert ? "text-[var(--danger)]" : "text-[var(--accent)]"}>{row.action}</span>
                    </td>
                    <td className="py-3 px-4 font-mono text-[var(--ink-secondary)]">
                      {row.target_id} <span className="text-[var(--ink-muted)]">({row.ip_address || "nội bộ"})</span>
                    </td>
                    <td className="py-3 px-6 font-mono text-[var(--safe)]" title={row.record_hash}>
                      {row.record_hash.slice(0, 18)}…
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}
