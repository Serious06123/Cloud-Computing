import React, { useEffect, useState } from "react";
import { apiRequest } from "../api";

const PROBE_OPTIONS = [
  { id: "read_hn", label: "Đọc dữ liệu chi nhánh Hà Nội (hn-fridge-01)", path: "/api/telemetry?device_id=hn-fridge-01", method: "GET" },
  { id: "read_hcm", label: "Đọc dữ liệu chi nhánh TP.HCM (hcm-fridge-01)", path: "/api/telemetry?device_id=hcm-fridge-01", method: "GET" },
  {
    id: "qa_resolve",
    label: "Ký duyệt QA CAPA cho sự cố #1 (Separation of Duties)",
    path: "/api/incidents/1/qa-resolve",
    method: "POST",
    body: {
      decision: "RELEASE",
      capa_root_cause: "Unauthorized SoD penetration probe test",
      capa_action: "Verify backend rejects non-QA role with 403",
    },
  },
  { id: "backup", label: "Tạo bản sao lưu PostgreSQL 16 (Admin only)", path: "/api/backup", method: "POST" },
  { id: "soc_ssh", label: "Xem nhật ký bot SSH trên máy chủ (SOC Admin only)", path: "/api/ops/ssh-bots", method: "GET" },
  { id: "del_audit", label: "Gửi lệnh DELETE /api/audit (kiểm tra khóa WORM)", path: "/api/audit", method: "DELETE" },
];

export default function RbacTab({ user, rbacMatrix, notify }) {
  const [users, setUsers] = useState([]);
  const [selectedProbe, setSelectedProbe] = useState("read_hn");
  const [proofResults, setProofResults] = useState([]);
  const [busy, setBusy] = useState(false);

  async function loadUsers() {
    if (user.role !== "admin") return;
    try {
      const res = await apiRequest("/api/users");
      setUsers(res.users || []);
    } catch (err) {
      notify(err.message, "error");
    }
  }

  useEffect(() => {
    loadUsers();
  }, [user.username]);

  async function toggleUser(u) {
    setBusy(true);
    try {
      const res = await apiRequest(`/api/users/${u.id}/toggle`, { method: "POST" });
      notify(
        res.user.is_active
          ? `Đã mở khóa tài khoản ${u.username}.`
          : `Đã khóa tài khoản ${u.username} và ngắt ${res.disconnected_sse_streams} luồng SSE đang mở.`,
        "success"
      );
      loadUsers();
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusy(false);
    }
  }

  async function executeProbe() {
    const probe = PROBE_OPTIONS.find((p) => p.id === selectedProbe);
    if (!probe) return;
    setBusy(true);
    try {
      await apiRequest(probe.path, { method: probe.method, body: probe.body });
      setProofResults((prev) => [
        { ts: new Date().toLocaleTimeString("vi-VN"), label: probe.label, status: 200, blocked: false, detail: "Tài khoản hiện tại được cấp quyền hợp lệ cho thao tác này." },
        ...prev.slice(0, 6),
      ]);
      notify(`Thao tác hợp lệ với vai trò ${user.role} (HTTP 200).`, "info");
    } catch (err) {
      const blocked = err.status === 403;
      setProofResults((prev) => [
        { ts: new Date().toLocaleTimeString("vi-VN"), label: probe.label, status: err.status, blocked, detail: err.message },
        ...prev.slice(0, 6),
      ]);
      notify(
        blocked
          ? `Máy chủ FastAPI đã chặn HTTP 403 và ghi sự kiện ACCESS_DENIED vào chuỗi SHA-256.`
          : `Phản hồi HTTP ${err.status}: ${err.message}`,
        blocked ? "success" : "info"
      );
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="space-y-8">
      {/* Live Backend Least Privilege Proof */}
      <section className="bg-white border border-[var(--border-hairline)] rounded-xl p-6 space-y-5">
        <div className="flex flex-wrap items-baseline justify-between gap-2 pb-4 border-b border-[var(--border-hairline)]">
          <div>
            <h1 className="text-2xl font-extrabold tracking-[-0.025em] text-[var(--ink-primary)]">
              Phân quyền theo đặc quyền tối thiểu (Least Privilege)
            </h1>
            <p className="text-[15px] text-[var(--ink-muted)] mt-1">
              Kiểm chứng trực tiếp việc khóa quyền tại máy chủ FastAPI. Mọi yêu cầu vượt thẩm quyền đều trả về HTTP 403 và tự động ghi vết bất biến.
            </p>
          </div>
          <span className="text-[13px] font-semibold text-[var(--accent)]">
            Phiên hiện tại: {user.username} ({user.role}, {user.site_scope})
          </span>
        </div>

        <div className="flex flex-col sm:flex-row gap-3">
          <select
            aria-label="Chọn kịch bản kiểm thử vượt quyền"
            value={selectedProbe}
            onChange={(e) => setSelectedProbe(e.target.value)}
            className="flex-1 px-3.5 py-2.5 bg-[var(--bg-canvas)] border border-[var(--border-strong)] rounded-lg text-[14px] text-[var(--ink-primary)] focus:outline-none focus:border-[var(--accent)]"
          >
            {PROBE_OPTIONS.map((p) => (
              <option key={p.id} value={p.id}>
                {p.label}
              </option>
            ))}
          </select>
          <button
            disabled={busy}
            onClick={executeProbe}
            className="px-5 py-2.5 rounded-lg bg-[var(--accent)] hover:bg-[var(--accent-hover)] disabled:opacity-50 text-white text-[14px] font-semibold shrink-0 clinical-transition"
          >
            {busy ? "Đang gửi..." : "Gửi yêu cầu kiểm thử"}
          </button>
        </div>

        {proofResults.length > 0 && (
          <div className="divide-y divide-[var(--border-hairline)] border-t border-[var(--border-hairline)] pt-2">
            {proofResults.map((p, idx) => (
              <div key={idx} className="py-3 flex items-start justify-between gap-4 text-[13px]">
                <div>
                  <div className="font-semibold text-[var(--ink-primary)]">
                    [{p.ts}] {p.label}
                  </div>
                  <div className="text-[var(--ink-muted)] mt-0.5">{p.detail}</div>
                </div>
                <span
                  className={`font-mono font-bold shrink-0 ${
                    p.blocked ? "text-[var(--safe)]" : "text-[var(--ink-secondary)]"
                  }`}
                >
                  HTTP {p.status}
                </span>
              </div>
            ))}
          </div>
        )}
      </section>

      {/* Admin User Management */}
      {user.role === "admin" && (
        <section className="bg-white border border-[var(--border-hairline)] rounded-xl overflow-hidden">
          <div className="px-6 py-4 border-b border-[var(--border-hairline)]">
            <h2 className="text-lg font-bold text-[var(--ink-primary)]">
              Quản trị tài khoản nhân viên (khóa tức thì phiên SSE)
            </h2>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-left border-collapse">
              <thead>
                <tr className="border-b border-[var(--border-hairline)] bg-[var(--bg-canvas)] text-[13px] font-semibold text-[var(--ink-secondary)]">
                  <th className="py-3 px-6">Tài khoản</th>
                  <th className="py-3 px-4">Họ tên và chức danh</th>
                  <th className="py-3 px-4">Vai trò</th>
                  <th className="py-3 px-4">Phạm vi</th>
                  <th className="py-3 px-4">Trạng thái</th>
                  <th className="py-3 px-6 text-right">Thao tác</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[var(--border-hairline)] text-[14px]">
                {users.map((u) => (
                  <tr key={u.id} className="hover:bg-[var(--bg-canvas)] clinical-transition">
                    <td className="py-3.5 px-6 font-mono font-semibold text-[var(--ink-primary)]">{u.username}</td>
                    <td className="py-3.5 px-4 text-[var(--ink-secondary)]">{u.display_name}</td>
                    <td className="py-3.5 px-4 text-[var(--accent)] font-semibold">{u.role}</td>
                    <td className="py-3.5 px-4 text-[var(--ink-secondary)]">{u.site_scope}</td>
                    <td className="py-3.5 px-4">
                      <span className={`text-[13px] font-semibold ${u.is_active ? "text-[var(--safe)]" : "text-[var(--danger)]"}`}>
                        {u.is_active ? "Đang hoạt động" : "Đã khóa"}
                      </span>
                    </td>
                    <td className="py-3.5 px-6 text-right">
                      <button
                        disabled={busy || u.id === user.id}
                        onClick={() => toggleUser(u)}
                        className={`px-3 py-1.5 rounded-md text-[13px] font-semibold border disabled:opacity-40 clinical-transition ${
                          u.is_active
                            ? "border-rose-300 text-[var(--danger)] hover:bg-[var(--danger-tint)]"
                            : "border-teal-300 text-[var(--safe)] hover:bg-[var(--safe-tint)]"
                        }`}
                      >
                        {u.id === user.id ? "Đang dùng" : u.is_active ? "Khóa tài khoản" : "Mở khóa"}
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}

      {/* Full RBAC Permission Matrix */}
      <section className="bg-white border border-[var(--border-hairline)] rounded-xl overflow-hidden">
        <div className="px-6 py-4 border-b border-[var(--border-hairline)]">
          <h2 className="text-lg font-bold text-[var(--ink-primary)]">
            Ma trận phân quyền chuẩn doanh nghiệp
          </h2>
        </div>
        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="border-b border-[var(--border-hairline)] bg-[var(--bg-canvas)] text-[13px] font-semibold text-[var(--ink-secondary)]">
                <th className="py-3 px-6">Chức năng hệ thống</th>
                <th className="py-3 px-4">Operator (Thủ kho)</th>
                <th className="py-3 px-4">QA GDP Officer</th>
                <th className="py-3 px-6">Cloud Admin</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[var(--border-hairline)] text-[13px]">
              {(rbacMatrix || []).map((row, idx) => (
                <tr key={idx} className="hover:bg-[var(--bg-canvas)] clinical-transition">
                  <td className="py-3.5 px-6 font-semibold text-[var(--ink-primary)]">{row.capability}</td>
                  <td className="py-3.5 px-4 text-[var(--ink-secondary)]">{row.operator}</td>
                  <td className="py-3.5 px-4 text-[var(--ink-secondary)]">{row.qa}</td>
                  <td className="py-3.5 px-6 text-[var(--ink-secondary)]">{row.admin}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}
