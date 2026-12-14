import React, { useState } from "react";
import { ShieldCheck, Lock, User, Snowflake, ArrowRight, AlertTriangle } from "lucide-react";
import { apiRequest } from "../api";

const DEMO_ACCOUNTS = [
  {
    username: "operator_hcm",
    password: "HcmOps@2026!",
    role: "OPERATOR",
    scope: "Chỉ TP.HCM",
    desc: "Chỉ thấy tủ HCM, Ack & Quarantine HCM (403 với HN/QA/Audit)",
    color: "border-sky-500/40 hover:border-sky-400 bg-sky-500/10",
    badge: "bg-sky-500/20 text-sky-300",
  },
  {
    username: "operator_hn",
    password: "HnOps@2026!",
    role: "OPERATOR",
    scope: "Chỉ Hà Nội",
    desc: "Chỉ thấy tủ HN, Ack & Quarantine HN (cô lập hoàn toàn HCM)",
    color: "border-cyan-500/40 hover:border-cyan-400 bg-cyan-500/10",
    badge: "bg-cyan-500/20 text-cyan-300",
  },
  {
    username: "qa_officer",
    password: "QaGdp@2026!",
    role: "QA / GDP",
    scope: "Toàn hệ thống",
    desc: "Độc quyền duyệt Release/Reject + CAPA, Export GDP & Verify SHA-256",
    color: "border-emerald-500/40 hover:border-emerald-400 bg-emerald-500/10",
    badge: "bg-emerald-500/20 text-emerald-300",
  },
  {
    username: "admin_ops",
    password: "AdminCloud@2026!",
    role: "CLOUD ADMIN",
    scope: "Toàn hệ thống",
    desc: "Cloud HA, Maintenance, Backup PG, RBAC (bị chặn duyệt QA & xóa Log)",
    color: "border-amber-500/40 hover:border-amber-400 bg-amber-500/10",
    badge: "bg-amber-500/20 text-amber-300",
  },
];

export default function LoginView({ demoHintsEnabled, onLoginSuccess }) {
  const [username, setUsername] = useState("admin_ops");
  const [password, setPassword] = useState("AdminCloud@2026!");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  async function submitLogin(u, p) {
    setLoading(true);
    setError("");
    try {
      const data = await apiRequest("/api/auth/login", {
        method: "POST",
        body: { username: u, password: p },
      });
      onLoginSuccess(data.user);
    } catch (err) {
      setError(err.message || "Đăng nhập thất bại");
    } finally {
      setLoading(false);
    }
  }

  function handleSubmit(e) {
    e.preventDefault();
    submitLogin(username, password);
  }

  return (
    <div className="min-h-screen bg-slate-950 flex flex-col justify-center items-center p-6 relative overflow-hidden">
      <div className="pointer-events-none absolute inset-0 bg-[radial-gradient(circle_at_top,_rgba(56,189,248,0.14),_transparent_50%)]" />

      <div className="w-full max-w-5xl grid grid-cols-1 lg:grid-cols-12 gap-6 relative z-10">
        {/* Left Branding & Login Form */}
        <div className="lg:col-span-6 bg-slate-900/90 border border-slate-800 rounded-2xl p-8 shadow-2xl">
          <div className="flex items-center gap-3 mb-6">
            <div className="w-11 h-11 rounded-xl bg-sky-500/15 border border-sky-500/40 flex items-center justify-center">
              <Snowflake className="w-6 h-6 text-sky-400" />
            </div>
            <div>
              <div className="text-xs uppercase tracking-wider text-sky-400 font-semibold">
                Microsoft Azure 2-VM Cloud HA
              </div>
              <h1 className="text-xl font-bold text-white">Enterprise Cold-Chain Portal</h1>
            </div>
          </div>

          <p className="text-sm text-slate-400 mb-6">
            Hệ thống giám sát chuỗi lạnh dược phẩm chuẩn <strong className="text-slate-200">WHO GDP / 21 CFR Part 11</strong> —
            kết hợp <strong className="text-slate-200">MQTTS TLSv1.3 + HAProxy + Kafka 3-Broker KRaft + PostgreSQL 16 WORM</strong>.
          </p>

          {error && (
            <div className="mb-4 p-3 rounded-lg bg-rose-500/15 border border-rose-500/40 text-rose-200 text-sm flex items-start gap-2">
              <AlertTriangle className="w-4 h-4 mt-0.5 shrink-0 text-rose-400" />
              <span>{error}</span>
            </div>
          )}

          <form onSubmit={handleSubmit} className="space-y-4">
            <div>
              <label className="block text-xs font-medium text-slate-300 mb-1.5">Tài khoản nhân viên</label>
              <div className="relative">
                <User className="w-4 h-4 text-slate-500 absolute left-3 top-3" />
                <input
                  type="text"
                  value={username}
                  onChange={(e) => setUsername(e.target.value)}
                  className="w-full pl-9 pr-3 py-2.5 bg-slate-950 border border-slate-700 rounded-lg text-sm text-white focus:outline-none focus:border-sky-500"
                  placeholder="operator_hcm / qa_officer / admin_ops"
                  required
                />
              </div>
            </div>
            <div>
              <label className="block text-xs font-medium text-slate-300 mb-1.5">Mật khẩu (PBKDF2-SHA256)</label>
              <div className="relative">
                <Lock className="w-4 h-4 text-slate-500 absolute left-3 top-3" />
                <input
                  type="password"
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  className="w-full pl-9 pr-3 py-2.5 bg-slate-950 border border-slate-700 rounded-lg text-sm text-white focus:outline-none focus:border-sky-500"
                  placeholder="••••••••••••"
                  required
                />
              </div>
            </div>
            <button
              type="submit"
              disabled={loading}
              className="w-full py-2.5 px-4 bg-sky-500 hover:bg-sky-400 disabled:opacity-50 text-slate-950 font-semibold rounded-lg text-sm flex items-center justify-center gap-2 transition"
            >
              <span>{loading ? "Đang xác thực..." : "Đăng nhập hệ thống"}</span>
              <ArrowRight className="w-4 h-4" />
            </button>
          </form>

          <div className="mt-6 pt-5 border-t border-slate-800 flex items-center justify-between text-xs text-slate-400">
            <span className="flex items-center gap-1.5">
              <ShieldCheck className="w-4 h-4 text-emerald-400" />
              RBAC Least Privilege + WORM Audit
            </span>
            <a href="/docs" target="_blank" rel="noreferrer" className="text-sky-400 hover:underline">
              Swagger API (/docs) ↗
            </a>
          </div>
        </div>

        {/* Right Quick-Switch Demo Accounts */}
        <div className="lg:col-span-6 bg-slate-900/70 border border-slate-800 rounded-2xl p-6 flex flex-col justify-between">
          <div>
            <h2 className="text-sm font-semibold text-white uppercase tracking-wider mb-1">
              Phân quyền theo Nguyên tắc Đặc quyền Tối thiểu (Least Privilege)
            </h2>
            <p className="text-xs text-slate-400 mb-4">
              {demoHintsEnabled
                ? "Bấm vào bất kỳ vai trò nào bên dưới để điền nhanh & đăng nhập kiểm thử phân quyền ngay:"
                : "Mỗi vai trò bị khóa quyền chặt tại cả FastAPI Backend lẫn giao diện."}
            </p>
            <div className="space-y-3">
              {DEMO_ACCOUNTS.map((acc) => (
                <button
                  key={acc.username}
                  type="button"
                  disabled={!demoHintsEnabled || loading}
                  onClick={() => {
                    setUsername(acc.username);
                    setPassword(acc.password);
                    if (demoHintsEnabled) submitLogin(acc.username, acc.password);
                  }}
                  className={`w-full text-left p-3.5 rounded-xl border transition ${acc.color} disabled:opacity-60`}
                >
                  <div className="flex items-center justify-between mb-1">
                    <span className="font-mono text-sm font-semibold text-white">{acc.username}</span>
                    <div className="flex items-center gap-1.5">
                      <span className={`text-[11px] font-semibold px-2 py-0.5 rounded-full ${acc.badge}`}>
                        {acc.role}
                      </span>
                      <span className="text-[11px] px-2 py-0.5 rounded-full bg-slate-800 text-slate-300">
                        {acc.scope}
                      </span>
                    </div>
                  </div>
                  <p className="text-xs text-slate-300">{acc.desc}</p>
                </button>
              ))}
            </div>
          </div>
          <div className="mt-4 text-[11px] text-slate-500">
            COMP 1313 — Điện toán Đám mây • Phang Anh Kỳ (49.01.104.079) • Đề tài 34
          </div>
        </div>
      </div>
    </div>
  );
}
