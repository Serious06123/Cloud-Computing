import React, { useRef, useState } from "react";
import { ShieldCheck, Lock, User, Snowflake, ArrowRight, AlertTriangle } from "lucide-react";
import { apiRequest } from "../api";

const ROLE_GUIDE = [
  {
    username: "operator_hcm",
    role: "OPERATOR",
    scope: "Chỉ TP.HCM",
    desc: "Chỉ xem tủ HCM, xác nhận (Ack) & cách ly (Quarantine) sự cố HCM — bị chặn 403 với HN, QA, Audit & Backup.",
    color: "border-sky-500/35 hover:border-sky-400 bg-sky-500/10",
    badge: "bg-sky-500/20 text-sky-300",
  },
  {
    username: "operator_hn",
    role: "OPERATOR",
    scope: "Chỉ Hà Nội",
    desc: "Chỉ xem tủ HN, xác nhận (Ack) & cách ly (Quarantine) sự cố HN — cô lập hoàn toàn dữ liệu TP.HCM.",
    color: "border-cyan-500/35 hover:border-cyan-400 bg-cyan-500/10",
    badge: "bg-cyan-500/20 text-cyan-300",
  },
  {
    username: "qa_officer",
    role: "QA / GDP",
    scope: "Toàn hệ thống",
    desc: "Độc quyền phê duyệt Release/Reject + CAPA, xuất báo cáo GDP (CSV/JSON) và kiểm chứng chuỗi SHA-256.",
    color: "border-emerald-500/35 hover:border-emerald-400 bg-emerald-500/10",
    badge: "bg-emerald-500/20 text-emerald-300",
  },
  {
    username: "admin_ops",
    role: "CLOUD ADMIN",
    scope: "Toàn hệ thống",
    desc: "Quản trị Cloud HA, Maintenance Mode, Backup PostgreSQL, khóa tài khoản — bị chặn duyệt QA & cấm sửa/xóa Log.",
    color: "border-amber-500/35 hover:border-amber-400 bg-amber-500/10",
    badge: "bg-amber-500/20 text-amber-300",
  },
];

export default function LoginView({ demoHintsEnabled, onLoginSuccess }) {
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const passwordInputRef = useRef(null);

  async function handleSubmit(e) {
    e.preventDefault();
    setLoading(true);
    setError("");
    try {
      const data = await apiRequest("/api/auth/login", {
        method: "POST",
        body: { username: username.trim(), password },
      });
      setPassword("");
      onLoginSuccess(data.user);
    } catch (err) {
      setError(err.message || "Đăng nhập thất bại");
    } finally {
      setLoading(false);
    }
  }

  function selectRoleUsername(uname) {
    setUsername(uname);
    setPassword("");
    setError("");
    if (passwordInputRef.current) {
      passwordInputRef.current.focus();
    }
  }

  return (
    <div className="min-h-screen bg-slate-950 flex flex-col justify-center items-center p-6 relative overflow-hidden">
      <div className="pointer-events-none absolute inset-0 bg-[radial-gradient(circle_at_top,_rgba(56,189,248,0.14),_transparent_50%)]" />

      <div className="w-full max-w-5xl grid grid-cols-1 lg:grid-cols-12 gap-6 relative z-10">
        {/* Left Branding & Strict Login Form */}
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

          <form onSubmit={handleSubmit} className="space-y-4" autoComplete="off">
            <div>
              <label className="block text-xs font-medium text-slate-300 mb-1.5">Tên đăng nhập</label>
              <div className="relative">
                <User className="w-4 h-4 text-slate-500 absolute left-3 top-3" />
                <input
                  type="text"
                  name="username"
                  autoComplete="username"
                  value={username}
                  onChange={(e) => setUsername(e.target.value)}
                  className="w-full pl-9 pr-3 py-2.5 bg-slate-950 border border-slate-700 rounded-lg text-sm text-white focus:outline-none focus:border-sky-500"
                  placeholder="Nhập tài khoản nhân viên..."
                  required
                />
              </div>
            </div>
            <div>
              <label className="block text-xs font-medium text-slate-300 mb-1.5">Mật khẩu (PBKDF2-SHA256)</label>
              <div className="relative">
                <Lock className="w-4 h-4 text-slate-500 absolute left-3 top-3" />
                <input
                  ref={passwordInputRef}
                  type="password"
                  name="password"
                  autoComplete="current-password"
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  className="w-full pl-9 pr-3 py-2.5 bg-slate-950 border border-slate-700 rounded-lg text-sm text-white focus:outline-none focus:border-sky-500"
                  placeholder="Nhập mật khẩu..."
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

        {/* Right RBAC Policy Reference (ZERO passwords in client code) */}
        <div className="lg:col-span-6 bg-slate-900/70 border border-slate-800 rounded-2xl p-6 flex flex-col justify-between">
          <div>
            <h2 className="text-sm font-semibold text-white uppercase tracking-wider mb-1">
              Phân quyền theo Nguyên tắc Đặc quyền Tối thiểu (Least Privilege)
            </h2>
            <p className="text-xs text-slate-400 mb-4">
              {demoHintsEnabled
                ? "Mỗi nhân viên chỉ có quyền đúng chức năng và chi nhánh được cấp (bấm vào vai trò để điền tên tài khoản, mật khẩu phải tự nhập):"
                : "Mỗi tài khoản bị khóa chặt theo vai trò và phạm vi chi nhánh tại FastAPI Backend."}
            </p>
            <div className="space-y-3">
              {ROLE_GUIDE.map((acc) => (
                <button
                  key={acc.username}
                  type="button"
                  disabled={!demoHintsEnabled || loading}
                  onClick={() => demoHintsEnabled && selectRoleUsername(acc.username)}
                  className={`w-full text-left p-3.5 rounded-xl border transition ${acc.color} disabled:cursor-default`}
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
