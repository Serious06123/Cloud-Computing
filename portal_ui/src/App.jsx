import React, { useCallback, useEffect, useRef, useState } from "react";
import { ExternalLink, LogOut } from "lucide-react";
import { apiRequest } from "./api";
import LoginView from "./components/LoginView";
import DashboardTab from "./components/DashboardTab";
import IncidentsTab from "./components/IncidentsTab";
import AuditBackupTab from "./components/AuditBackupTab";
import RbacTab from "./components/RbacTab";
import OpsSocTab from "./components/OpsSocTab";

const ROLE_LABELS = {
  operator: "Thủ kho vận hành",
  qa: "Chuyên viên QA GDP",
  admin: "Quản trị Cloud và SOC",
};

export default function App() {
  const [bootLoading, setBootLoading] = useState(true);
  const [demoHintsEnabled, setDemoHintsEnabled] = useState(true);
  const [demoMode, setDemoMode] = useState(false);
  const [user, setUser] = useState(null);
  const [rbacMatrix, setRbacMatrix] = useState([]);
  const [activeTab, setActiveTab] = useState("dashboard");

  const [dashboard, setDashboard] = useState(null);
  const [readings, setReadings] = useState([]);
  const [incidents, setIncidents] = useState([]);
  const [haStatus, setHaStatus] = useState(null);
  const [sseConnected, setSseConnected] = useState(false);
  const [toast, setToast] = useState(null);

  const eventSourceRef = useRef(null);

  const notify = useCallback((message, type = "info") => {
    setToast({ message, type, id: Date.now() });
  }, []);

  useEffect(() => {
    if (!toast) return;
    const t = setTimeout(() => setToast(null), 4800);
    return () => clearTimeout(t);
  }, [toast]);

  const resetAllState = useCallback(() => {
    if (eventSourceRef.current) {
      eventSourceRef.current.close();
      eventSourceRef.current = null;
    }
    setSseConnected(false);
    setDashboard(null);
    setReadings([]);
    setIncidents([]);
    setHaStatus(null);
    setActiveTab("dashboard");
  }, []);

  const loadOperationalData = useCallback(async () => {
    try {
      const [dash, tel, incs] = await Promise.all([
        apiRequest("/api/dashboard"),
        apiRequest("/api/telemetry?limit=120"),
        apiRequest("/api/incidents"),
      ]);
      setDashboard(dash);
      setHaStatus(dash.ha_status);
      setReadings(tel.readings || []);
      setIncidents(incs.incidents || []);
    } catch (err) {
      if (err.status === 401) {
        resetAllState();
        setUser(null);
      }
    }
  }, [resetAllState]);

  useEffect(() => {
    (async () => {
      try {
        const h = await apiRequest("/api/health");
        setDemoHintsEnabled(Boolean(h.demo_hints_enabled));
        setDemoMode(Boolean(h.demo_mode));
      } catch {
        // ignore
      }
      try {
        const me = await apiRequest("/api/auth/me");
        setUser(me.user);
        setRbacMatrix(me.rbac_matrix || []);
        setDemoMode(Boolean(me.demo_mode));
      } catch {
        setUser(null);
      } finally {
        setBootLoading(false);
      }
    })();
  }, []);

  useEffect(() => {
    if (!user) return;
    loadOperationalData();

    if (eventSourceRef.current) {
      eventSourceRef.current.close();
    }
    const es = new EventSource("/api/stream", { withCredentials: true });
    eventSourceRef.current = es;

    es.addEventListener("connected", () => setSseConnected(true));
    es.onerror = () => setSseConnected(false);

    es.addEventListener("telemetry", (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        const { reading, device } = msg.data || {};
        if (reading) {
          setReadings((prev) => [...prev.slice(-179), reading]);
        }
        if (device) {
          setDashboard((prev) => {
            if (!prev) return prev;
            const list = prev.devices || [];
            const exists = list.some((d) => d.device_id === device.device_id);
            const nextDevices = exists
              ? list.map((d) => (d.device_id === device.device_id ? device : d))
              : [...list, device];
            return {
              ...prev,
              devices: nextDevices,
              kpis: {
                ...prev.kpis,
                total_devices: nextDevices.length,
                online_devices: nextDevices.filter((d) => d.status === "ONLINE").length,
                quarantined_devices: nextDevices.filter(
                  (d) => d.quarantine_status === "QUARANTINED" || d.quarantine_status === "AUTO_HOLD"
                ).length,
              },
            };
          });
        }
      } catch {
        // ignore
      }
    });

    es.addEventListener("device_status", () => loadOperationalData());
    es.addEventListener("incident", () => loadOperationalData());
    es.addEventListener("dlq", () => loadOperationalData());

    es.addEventListener("ha_status", (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.data) setHaStatus(msg.data);
      } catch {
        // ignore
      }
    });

    es.addEventListener("revoked", () => {
      notify("Phiên đăng nhập đã bị thu hồi hoặc khóa bởi quản trị viên.", "error");
      resetAllState();
      setUser(null);
    });

    return () => {
      es.close();
      if (eventSourceRef.current === es) eventSourceRef.current = null;
    };
  }, [user, loadOperationalData, notify, resetAllState]);

  async function handleLoginSuccess(loggedUser) {
    resetAllState();
    setUser(loggedUser);
    try {
      const me = await apiRequest("/api/auth/me");
      setRbacMatrix(me.rbac_matrix || []);
    } catch {
      // ignore
    }
    notify(`Đăng nhập thành công: ${loggedUser.display_name}`, "success");
  }

  async function handleLogout() {
    try {
      await apiRequest("/api/auth/logout", { method: "POST" });
    } catch {
      // ignore
    }
    resetAllState();
    setUser(null);
    notify("Đã đăng xuất an toàn và ngắt kết nối thời gian thực.", "info");
  }

  if (bootLoading) {
    return (
      <div className="min-h-screen bg-[var(--bg-canvas)] flex items-center justify-center text-[15px] text-[var(--ink-muted)]">
        Đang kết nối hệ thống ColdChain Portal...
      </div>
    );
  }

  if (!user) {
    return <LoginView demoHintsEnabled={demoHintsEnabled} onLoginSuccess={handleLoginSuccess} />;
  }

  const activeIncCount = dashboard?.kpis?.active_incidents ?? 0;
  const tabs = [
    { id: "dashboard", label: "Tổng quan & Cloud HA" },
    { id: "incidents", label: activeIncCount > 0 ? `Sự cố GDP (${activeIncCount})` : "Sự cố GDP" },
    ...(user.role === "qa" || user.role === "admin" ? [{ id: "audit", label: "Kiểm toán & Sao lưu" }] : []),
    ...(user.role === "admin" ? [{ id: "ops", label: "Vận hành & SOC" }] : []),
    { id: "rbac", label: "Phân quyền" },
  ];

  return (
    <div className="min-h-screen bg-[var(--bg-canvas)] text-[var(--ink-primary)] flex flex-col">
      {/* Single-line Compact Clinical Navigation Header */}
      <header className="sticky top-0 z-30 bg-white/95 backdrop-blur border-b border-[var(--border-hairline)]">
        <div className="max-w-[1360px] mx-auto px-4 sm:px-6 lg:px-8 h-16 flex items-center justify-between gap-4">
          <div className="flex items-center gap-6 min-w-0">
            <span className="text-lg font-extrabold tracking-[-0.03em] text-[var(--ink-primary)] shrink-0">
              ColdChain Portal
            </span>
            <nav className="hidden lg:flex items-center gap-1" aria-label="Điều hướng chính">
              {tabs.map((t) => {
                const active = activeTab === t.id;
                return (
                  <button
                    key={t.id}
                    onClick={() => setActiveTab(t.id)}
                    className={`px-3 py-2 text-[14px] rounded-md clinical-transition whitespace-nowrap ${
                      active
                        ? "font-semibold text-[var(--accent)] bg-[var(--accent-tint)]"
                        : "font-medium text-[var(--ink-secondary)] hover:text-[var(--ink-primary)] hover:bg-[var(--bg-subtle)]"
                    }`}
                  >
                    {t.label}
                  </button>
                );
              })}
            </nav>
          </div>

          <div className="flex items-center gap-4 shrink-0">
            <a
              href="/docs"
              target="_blank"
              rel="noreferrer"
              className="hidden md:inline-flex items-center gap-1 text-[13px] font-medium text-[var(--ink-muted)] hover:text-[var(--accent)] clinical-transition"
            >
              API Docs <ExternalLink className="w-3.5 h-3.5" />
            </a>

            <div className="hidden sm:flex items-center gap-2.5 pl-4 border-l border-[var(--border-hairline)]">
              <div className="text-right leading-tight">
                <div className="text-[13px] font-semibold text-[var(--ink-primary)]">{user.username}</div>
                <div className="text-[13px] text-[var(--ink-muted)]">
                  {ROLE_LABELS[user.role] || user.role} ({user.site_scope})
                </div>
              </div>
            </div>

            <button
              onClick={handleLogout}
              className="px-3 py-1.5 rounded-md border border-[var(--border-strong)] hover:border-[var(--danger)] hover:text-[var(--danger)] text-[13px] font-semibold text-[var(--ink-secondary)] flex items-center gap-1.5 clinical-transition"
              title="Đăng xuất và đổi vai trò"
            >
              <LogOut className="w-3.5 h-3.5" />
              <span className="hidden sm:inline">Đăng xuất</span>
            </button>
          </div>
        </div>

        {/* Mobile / Tablet Compact Tab Strip */}
        <div className="lg:hidden border-t border-[var(--border-hairline)] px-4 flex items-center gap-1 overflow-x-auto bg-white">
          {tabs.map((t) => {
            const active = activeTab === t.id;
            return (
              <button
                key={t.id}
                onClick={() => setActiveTab(t.id)}
                className={`px-3 py-2.5 text-[13px] border-b-2 whitespace-nowrap clinical-transition ${
                  active
                    ? "border-[var(--accent)] font-semibold text-[var(--accent)]"
                    : "border-transparent font-medium text-[var(--ink-muted)]"
                }`}
              >
                {t.label}
              </button>
            );
          })}
        </div>
      </header>

      {/* Direct Operational Workspace (No Hero Filler) */}
      <main className="max-w-[1360px] w-full mx-auto px-4 sm:px-6 lg:px-8 py-7 flex-1">
        {activeTab === "dashboard" && (
          <DashboardTab
            user={user}
            dashboard={dashboard}
            readings={readings}
            haStatus={haStatus}
            sseConnected={sseConnected}
            demoMode={demoMode}
            onRefresh={loadOperationalData}
            notify={notify}
          />
        )}
        {activeTab === "incidents" && (
          <IncidentsTab user={user} incidents={incidents} onRefresh={loadOperationalData} notify={notify} />
        )}
        {activeTab === "audit" && <AuditBackupTab user={user} notify={notify} />}
        {activeTab === "ops" && (
          <OpsSocTab user={user} notify={notify} onRefreshDashboard={loadOperationalData} />
        )}
        {activeTab === "rbac" && <RbacTab user={user} rbacMatrix={rbacMatrix} notify={notify} />}
      </main>

      <footer className="border-t border-[var(--border-hairline)] bg-white py-4 px-4 sm:px-6 lg:px-8">
        <div className="max-w-[1360px] mx-auto flex flex-wrap items-center justify-between gap-2 text-[13px] text-[var(--ink-muted)]">
          <span>ColdChain Portal trên Microsoft Azure (2 VM Edge và Core).</span>
          <span>
            Kết nối thời gian thực:{" "}
            <strong className={sseConnected ? "text-[var(--safe)]" : "text-[var(--warn)]"}>
              {sseConnected ? "Đã đồng bộ SSE" : "Đang kết nối lại"}
            </strong>
          </span>
        </div>
      </footer>

      {toast && (
        <div className="fixed bottom-5 right-5 z-50 max-w-md">
          <div
            className={`px-4 py-3 rounded-lg border shadow-lg text-[13px] font-medium ${
              toast.type === "error"
                ? "bg-[var(--danger-tint)] border-rose-300 text-[var(--danger)]"
                : toast.type === "success"
                ? "bg-[var(--safe-tint)] border-teal-300 text-[var(--safe)]"
                : "bg-white border-[var(--border-strong)] text-[var(--ink-primary)]"
            }`}
          >
            {toast.message}
          </div>
        </div>
      )}
    </div>
  );
}
