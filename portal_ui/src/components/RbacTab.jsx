import React, { useEffect, useState } from "react";
import { ShieldAlert, Users, CheckCircle2, XCircle, Zap } from "lucide-react";
import { apiRequest } from "../api";

export default function RbacTab({ user, rbacMatrix, notify }) {
  const [users, setUsers] = useState([]);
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
          ? `Đã mở khóa tài khoản ${u.username}`
          : `Đã khóa ${u.username} & ngắt ${res.disconnected_sse_streams} luồng SSE đang mở!`,
        "success"
      );
      loadUsers();
    } catch (err) {
      notify(err.message, "error");
    } finally {
      setBusy(false);
    }
  }

  async function runUnauthorizedProbe(label, path, method = "GET", body = undefined) {
    setBusy(true);
    try {
      await apiRequest(path, { method, body });
      setProofResults((prev) => [
        { ts: new Date().toLocaleTimeString("vi-VN"), label, status: 200, ok: false, detail: "ALLOWED (User có quyền)" },
        ...prev.slice(0, 7),
      ]);
    } catch (err) {
      const blocked = err.status === 403;
      setProofResults((prev) => [
        {
          ts: new Date().toLocaleTimeString("vi-VN"),
          label,
          status: err.status,
          ok: blocked,
          detail: err.message,
        },
        ...prev.slice(0, 7),
      ]);
      notify(`Backend trả HTTP ${err.status} (${blocked ? "Chặn thành công + đã ghi Audit Log" : err.message})`, blocked ? "success" : "info");
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="space-y-6">
      {/* Live Least Privilege Proof Box — Available for ALL roles so presenters can prove 403 live! */}
      <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5">
        <div className="flex items-center justify-between mb-2">
          <h2 className="text-base font-bold text-white flex items-center gap-2">
            <ShieldAlert className="w-5 h-5 text-rose-400" />
            Kiểm chứng Thực tế Khóa quyền tại Backend API (Least Privilege & SoD Live Proof)
          </h2>
          <span className="text-xs font-mono text-sky-300">
            Đang đăng nhập: {user.username} ({user.role} / {user.site_scope})
          </span>
        </div>
        <p className="text-xs text-slate-400 mb-4">
          Bấm các nút bên dưới để chủ động gọi thẳng API ngoài phạm vi quyền của tài khoản hiện tại. Backend FastAPI sẽ trả về{" "}
          <strong className="text-rose-300">HTTP 403 Forbidden</strong> và ghi ngay sự kiện <code>ACCESS_DENIED</code> vào chuỗi SHA-256 Audit Trail!
        </p>

        <div className="flex flex-wrap gap-2 mb-4">
          <button
            disabled={busy}
            onClick={() => runUnauthorizedProbe("Đọc telemetry chi nhánh HN (hn-fridge-01)", "/api/telemetry?device_id=hn-fridge-01")}
            className="px-3 py-2 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs text-slate-100 font-semibold flex items-center gap-1.5"
          >
            <Zap className="w-3.5 h-3.5 text-sky-400" /> Thử đọc tủ Hà Nội
          </button>
          <button
            disabled={busy}
            onClick={() => runUnauthorizedProbe("Đọc telemetry chi nhánh HCM (hcm-fridge-01)", "/api/telemetry?device_id=hcm-fridge-01")}
            className="px-3 py-2 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs text-slate-100 font-semibold flex items-center gap-1.5"
          >
            <Zap className="w-3.5 h-3.5 text-cyan-400" /> Thử đọc tủ TP.HCM
          </button>
          <button
            disabled={busy}
            onClick={() =>
              runUnauthorizedProbe("Ký duyệt QA CAPA (#1)", "/api/incidents/1/qa-resolve", "POST", {
                decision: "RELEASE",
                capa_root_cause: "Unauthorized SoD penetration probe test",
                capa_action: "Verify backend rejects non-QA role with 403",
              })
            }
            className="px-3 py-2 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs text-slate-100 font-semibold flex items-center gap-1.5"
          >
            <Zap className="w-3.5 h-3.5 text-emerald-400" /> Thử ký duyệt QA (SoD)
          </button>
          <button
            disabled={busy}
            onClick={() => runUnauthorizedProbe("Tạo Backup Database", "/api/backup", "POST")}
            className="px-3 py-2 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs text-slate-100 font-semibold flex items-center gap-1.5"
          >
            <Zap className="w-3.5 h-3.5 text-amber-400" /> Thử tạo Backup PG
          </button>
          <button
            disabled={busy}
            onClick={() => runUnauthorizedProbe("Xem nhật ký SSH Bot (SOC)", "/api/ops/ssh-bots", "GET")}
            className="px-3 py-2 rounded-lg bg-slate-800 hover:bg-slate-700 text-xs text-slate-100 font-semibold flex items-center gap-1.5"
          >
            <Zap className="w-3.5 h-3.5 text-violet-400" /> Thử xem SOC SSH Log
          </button>
          <button
            disabled={busy}
            onClick={() => runUnauthorizedProbe("Xóa Audit Log (WORM Test)", "/api/audit", "DELETE")}
            className="px-3 py-2 rounded-lg bg-rose-500/20 hover:bg-rose-500/30 border border-rose-500/40 text-xs text-rose-200 font-semibold flex items-center gap-1.5"
          >
            <Zap className="w-3.5 h-3.5 text-rose-400" /> Thử DELETE Audit Log
          </button>
        </div>

        {proofResults.length > 0 && (
          <div className="space-y-2">
            {proofResults.map((p, idx) => (
              <div
                key={idx}
                className={`p-3 rounded-xl border text-xs flex items-start justify-between gap-3 ${
                  p.ok
                    ? "bg-emerald-500/10 border-emerald-500/30 text-emerald-200"
                    : "bg-slate-950 border-slate-800 text-slate-300"
                }`}
              >
                <div>
                  <div className="font-semibold">
                    [{p.ts}] {p.label}
                  </div>
                  <div className="text-[11px] opacity-85 mt-0.5">{p.detail}</div>
                </div>
                <span className="font-mono font-bold px-2 py-0.5 rounded bg-slate-900 shrink-0">
                  HTTP {p.status}
                </span>
              </div>
            ))}
          </div>
        )}
      </div>

      {/* Admin User Management Table */}
      {user.role === "admin" && (
        <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5">
          <h3 className="text-sm font-bold text-white flex items-center gap-2 mb-3">
            <Users className="w-4 h-4 text-amber-400" />
            Quản lý Tài khoản Nhân viên (Khóa tài khoản = Thu hồi Token & Ngắt SSE tức thì)
          </h3>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead>
                <tr className="border-b border-slate-800 text-slate-400">
                  <th className="py-2 pr-3">Username</th>
                  <th className="py-2 pr-3">Họ tên / Chức danh</th>
                  <th className="py-2 pr-3">Vai trò</th>
                  <th className="py-2 pr-3">Phạm vi (Scope)</th>
                  <th className="py-2 pr-3">Trạng thái</th>
                  <th className="py-2 text-right">Thao tác</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70">
                {users.map((u) => (
                  <tr key={u.id}>
                    <td className="py-2.5 pr-3 font-mono font-semibold text-white">{u.username}</td>
                    <td className="py-2.5 pr-3 text-slate-300">{u.display_name}</td>
                    <td className="py-2.5 pr-3 font-mono text-sky-300">{u.role}</td>
                    <td className="py-2.5 pr-3 font-mono text-slate-300">{u.site_scope}</td>
                    <td className="py-2.5 pr-3">
                      {u.is_active ? (
                        <span className="text-emerald-300 flex items-center gap-1 font-semibold">
                          <CheckCircle2 className="w-3.5 h-3.5" /> Active
                        </span>
                      ) : (
                        <span className="text-rose-300 flex items-center gap-1 font-semibold">
                          <XCircle className="w-3.5 h-3.5" /> Locked
                        </span>
                      )}
                    </td>
                    <td className="py-2.5 text-right">
                      <button
                        disabled={busy || u.id === user.id}
                        onClick={() => toggleUser(u)}
                        className={`px-3 py-1 rounded text-xs font-semibold disabled:opacity-40 ${
                          u.is_active
                            ? "bg-rose-500/20 hover:bg-rose-500/30 text-rose-300"
                            : "bg-emerald-500/20 hover:bg-emerald-500/30 text-emerald-300"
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
        </div>
      )}

      {/* Full RBAC Least Privilege Matrix */}
      <div className="bg-slate-900 border border-slate-800 rounded-2xl p-5 overflow-hidden">
        <h3 className="text-sm font-bold text-white mb-3">
          Ma trận Phân quyền Chuẩn Doanh nghiệp (RBAC + Site-Scope + Separation of Duties)
        </h3>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead>
              <tr className="border-b border-slate-800 text-slate-400">
                <th className="py-2 pr-3">Chức năng hệ thống</th>
                <th className="py-2 pr-3 text-sky-300">Operator (Thủ kho)</th>
                <th className="py-2 pr-3 text-emerald-300">QA / GDP Officer</th>
                <th className="py-2 text-amber-300">Cloud Admin</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {(rbacMatrix || []).map((row, idx) => (
                <tr key={idx} className="hover:bg-slate-800/30">
                  <td className="py-2.5 pr-3 font-medium text-slate-100">{row.capability}</td>
                  <td className="py-2.5 pr-3 text-slate-300">{row.operator}</td>
                  <td className="py-2.5 pr-3 text-slate-300">{row.qa}</td>
                  <td className="py-2.5 text-slate-300">{row.admin}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
