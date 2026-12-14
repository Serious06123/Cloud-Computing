import React, { useRef, useState } from "react";
import { ArrowRight, AlertTriangle, Lock, ShieldCheck, User } from "lucide-react";
import { apiRequest } from "../api";

const ROLE_GUIDE = [
  {
    username: "operator_hcm",
    roleLabel: "Thủ kho TP.HCM",
    scope: "Phạm vi TP.HCM",
    desc: "Theo dõi tủ lạnh TP.HCM, tiếp nhận sự cố và cách ly lô hàng. Bị chặn truy cập Hà Nội, QA và nhật ký kiểm toán.",
  },
  {
    username: "operator_hn",
    roleLabel: "Thủ kho Hà Nội",
    scope: "Phạm vi Hà Nội",
    desc: "Theo dõi tủ lạnh Hà Nội, tiếp nhận sự cố và cách ly lô hàng. Cô lập hoàn toàn dữ liệu chi nhánh TP.HCM.",
  },
  {
    username: "qa_officer",
    roleLabel: "Chuyên viên QA GDP",
    scope: "Toàn hệ thống",
    desc: "Độc quyền phê duyệt mở khóa hoặc hủy lô hàng kèm CAPA, xuất báo cáo tuân thủ GDP và kiểm chứng SHA-256.",
  },
  {
    username: "admin_ops",
    roleLabel: "Quản trị Cloud và SOC",
    scope: "Toàn hệ thống",
    desc: "Giám sát Cloud HA, nhật ký SSH bot, bảo trì tủ, sao lưu PostgreSQL và quản trị tài khoản. Không được duyệt QA hay xóa log.",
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
    <div className="min-h-screen grid grid-cols-1 lg:grid-cols-12 bg-[var(--bg-surface)]">
      {/* Left Deep Marine Architectural Panel */}
      <section className="lg:col-span-7 bg-[var(--bg-marine)] text-white px-8 py-12 lg:px-14 lg:py-16 flex flex-col justify-between">
        <div>
          <div className="flex items-center justify-between border-b border-white/15 pb-6 mb-10">
            <span className="text-lg font-extrabold tracking-tight text-white">ColdChain Portal</span>
            <a
              href="/docs"
              target="_blank"
              rel="noreferrer"
              className="text-[13px] font-medium text-sky-300 hover:text-white clinical-transition"
            >
              Tài liệu API Swagger (/docs)
            </a>
          </div>

          <h1 className="text-3xl sm:text-4xl lg:text-[42px] font-extrabold tracking-[-0.03em] leading-[1.12] text-white max-w-[20ch]">
            Giám sát nhiệt độ chuỗi lạnh dược phẩm theo chuẩn GDP
          </h1>
          <p className="mt-4 text-[15px] text-slate-300 max-w-[54ch]">
            Kết nối trực tiếp cảm biến MQTTS TLSv1.3 qua HAProxy sang cụm Kafka 3-Broker KRaft và lưu trữ bất biến trên PostgreSQL 16.
          </p>

          {/* Clean Bespoke Architecture Schematic SVG */}
          <div className="mt-8 border-t border-b border-white/15 py-5">
            <svg
              viewBox="0 0 680 92"
              className="w-full h-auto"
              role="img"
              aria-label="Sơ đồ luồng dữ liệu 2 VM Azure từ Edge MQTT sang Kafka KRaft và PostgreSQL 16"
            >
              <defs>
                <marker id="arrowBlue" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto">
                  <path d="M 0 1 L 10 5 L 0 9 z" fill="#7dd3fc" />
                </marker>
              </defs>
              <g fontFamily="Plus Jakarta Sans, sans-serif">
                <rect x="2" y="14" width="142" height="64" rx="8" fill="#122947" stroke="#2d4d73" strokeWidth="1.2" />
                <text x="16" y="40" fill="#ffffff" fontSize="13" fontWeight="700">VM-1 Edge MQTT</text>
                <text x="16" y="60" fill="#94b0cf" fontSize="12">HAProxy và TLSv1.3</text>

                <line x1="144" y1="46" x2="178" y2="46" stroke="#7dd3fc" strokeWidth="1.6" markerEnd="url(#arrowBlue)" />

                <rect x="184" y="14" width="152" height="64" rx="8" fill="#122947" stroke="#2d4d73" strokeWidth="1.2" />
                <text x="198" y="40" fill="#ffffff" fontSize="13" fontWeight="700">Kafka KRaft HA</text>
                <text x="198" y="60" fill="#94b0cf" fontSize="12">3 Broker, RF=3, ISR=2</text>

                <line x1="336" y1="46" x2="370" y2="46" stroke="#7dd3fc" strokeWidth="1.6" markerEnd="url(#arrowBlue)" />

                <rect x="376" y="14" width="144" height="64" rx="8" fill="#122947" stroke="#38bdf8" strokeWidth="1.4" />
                <text x="390" y="40" fill="#ffffff" fontSize="13" fontWeight="700">FastAPI Portal</text>
                <text x="390" y="60" fill="#94b0cf" fontSize="12">RBAC, SSE và SOC</text>

                <line x1="520" y1="46" x2="554" y2="46" stroke="#7dd3fc" strokeWidth="1.6" markerEnd="url(#arrowBlue)" />

                <rect x="560" y="14" width="118" height="64" rx="8" fill="#122947" stroke="#2dd4bf" strokeWidth="1.4" />
                <text x="574" y="40" fill="#ffffff" fontSize="13" fontWeight="700">Postgres 16</text>
                <text x="574" y="60" fill="#94b0cf" fontSize="12">WORM SHA-256</text>
              </g>
            </svg>
          </div>

          {/* RBAC Least Privilege Directory */}
          <div className="mt-8">
            <h2 className="text-base font-bold text-white mb-1">Phân quyền nhân viên theo đặc quyền tối thiểu</h2>
            <p className="text-[13px] text-slate-300 mb-4">
              {demoHintsEnabled
                ? "Chọn một vai trò bên dưới để điền nhanh tên đăng nhập. Mật khẩu luôn phải tự nhập để bảo đảm an toàn."
                : "Mỗi tài khoản bị giới hạn nghiêm ngặt theo vai trò và chi nhánh tại máy chủ."}
            </p>
            <div className="divide-y divide-white/10 border-t border-b border-white/10">
              {ROLE_GUIDE.map((item) => (
                <button
                  key={item.username}
                  type="button"
                  disabled={!demoHintsEnabled || loading}
                  onClick={() => demoHintsEnabled && selectRoleUsername(item.username)}
                  className="w-full text-left py-3.5 px-2 hover:bg-white/5 clinical-transition flex flex-col sm:flex-row sm:items-baseline sm:justify-between gap-1 disabled:cursor-default"
                >
                  <div className="min-w-[180px]">
                    <span className="font-mono text-[13px] font-semibold text-sky-300">{item.username}</span>
                    <span className="block text-[13px] font-medium text-white">{item.roleLabel}</span>
                  </div>
                  <div className="flex-1 sm:pl-4">
                    <span className="text-[13px] text-slate-300">{item.desc}</span>
                  </div>
                  <span className="text-[13px] font-medium text-teal-300 shrink-0 sm:pl-4">{item.scope}</span>
                </button>
              ))}
            </div>
          </div>
        </div>

        <footer className="mt-10 text-[13px] text-slate-400">
          Đề tài 34, COMP 1313 Điện toán Đám mây. Sinh viên thực hiện: Phang Anh Kỳ (49.01.104.079).
        </footer>
      </section>

      {/* Right Crisp Cleanroom Sign-in Workspace */}
      <section className="lg:col-span-5 bg-[var(--bg-surface)] px-8 py-12 lg:px-14 flex flex-col justify-center">
        <div className="w-full max-w-sm mx-auto">
          <h2 className="text-2xl font-extrabold tracking-[-0.02em] text-[var(--ink-primary)]">
            Đăng nhập hệ thống vận hành
          </h2>
          <p className="mt-2 text-[15px] text-[var(--ink-muted)]">
            Xác thực phiên bằng khóa ký HMAC-SHA256 và mật khẩu băm PBKDF2.
          </p>

          {error && (
            <div className="mt-6 p-3.5 rounded-lg bg-[var(--danger-tint)] border border-rose-200 text-[var(--danger)] text-[13px] font-medium flex items-start gap-2.5">
              <AlertTriangle className="w-4 h-4 mt-0.5 shrink-0" />
              <span>{error}</span>
            </div>
          )}

          <form onSubmit={handleSubmit} className="mt-8 space-y-5" autoComplete="off">
            <div>
              <label htmlFor="login-user" className="block text-[13px] font-semibold text-[var(--ink-secondary)] mb-1.5">
                Tên đăng nhập
              </label>
              <div className="relative">
                <User className="w-4 h-4 text-[var(--ink-muted)] absolute left-3.5 top-3.5" />
                <input
                  id="login-user"
                  type="text"
                  name="username"
                  autoComplete="username"
                  value={username}
                  onChange={(e) => setUsername(e.target.value)}
                  className="w-full pl-10 pr-3.5 py-2.5 bg-[var(--bg-canvas)] border border-[var(--border-strong)] rounded-lg text-[15px] text-[var(--ink-primary)] focus:outline-none focus:border-[var(--accent)] focus:bg-white clinical-transition"
                  placeholder="Nhập tài khoản nhân viên"
                  required
                />
              </div>
            </div>

            <div>
              <label htmlFor="login-pass" className="block text-[13px] font-semibold text-[var(--ink-secondary)] mb-1.5">
                Mật khẩu
              </label>
              <div className="relative">
                <Lock className="w-4 h-4 text-[var(--ink-muted)] absolute left-3.5 top-3.5" />
                <input
                  id="login-pass"
                  ref={passwordInputRef}
                  type="password"
                  name="password"
                  autoComplete="current-password"
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  className="w-full pl-10 pr-3.5 py-2.5 bg-[var(--bg-canvas)] border border-[var(--border-strong)] rounded-lg text-[15px] text-[var(--ink-primary)] focus:outline-none focus:border-[var(--accent)] focus:bg-white clinical-transition"
                  placeholder="Nhập mật khẩu"
                  required
                />
              </div>
            </div>

            <button
              type="submit"
              disabled={loading}
              className="w-full py-3 px-4 bg-[var(--accent)] hover:bg-[var(--accent-hover)] disabled:opacity-50 text-white font-semibold rounded-lg text-[15px] flex items-center justify-center gap-2 clinical-transition"
            >
              <span>{loading ? "Đang xác thực..." : "Đăng nhập"}</span>
              <ArrowRight className="w-4 h-4" />
            </button>
          </form>

          <div className="mt-8 pt-6 border-t border-[var(--border-hairline)] flex items-center gap-2 text-[13px] text-[var(--ink-muted)]">
            <ShieldCheck className="w-4 h-4 text-[var(--safe)] shrink-0" />
            <span>Mọi lần đăng nhập thất bại và truy cập trái quyền đều ghi vào chuỗi kiểm toán SHA-256.</span>
          </div>
        </div>
      </section>
    </div>
  );
}
