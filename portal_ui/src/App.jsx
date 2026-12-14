import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  Activity,
  AlertOctagon,
  ExternalLink,
  LogOut,
  ShieldCheck,
  Snowflake,
  Terminal,
  Users,
  Radio,
} from "lucide-react";
import { apiRequest } from "./api";
import LoginView from "./components/LoginView";
import DashboardTab from "./components/DashboardTab";
import IncidentsTab from "./components/IncidentsTab";
import AuditBackupTab from "./components/AuditBackupTab";
import RbacTab from "./components/RbacTab";
import OpsSocTab from "./components/OpsSocTab";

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
    const t = setTimeout(() => setToast(null), 4500);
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

  // Initial boot: check health + existing cookie session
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

  // Load operational state + attach filtered SSE stream whenever logged-in user changes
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
        // ignore malformed event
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
      notify("Phiên đăng nhập đã bị thu hồi hoặc khóa bởi quản trị viên!", "error");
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
    notify(`Xin chào ${loggedUser.display_name} (${loggedUser.role} / ${loggedUser.site_scope})`, "success");
  }

  async function handleLogout() {
    try {
      await apiRequest("/api/auth/logout", { method: "POST" });
    } catch {
      // ignore
    }
    resetAllState();
    setUser(null);
    notify("Đã đăng xuất an toàn và ngắt kết nối SSE.", "info");
  }

  if (bootLoading) {
    return (
      <div className="min-h-screen bg-slate-950 flex items-center justify-center text-slate-400 text-sm">
        Đang kết nối Enterprise Cold-Chain Portal...
      </div>
    );
  }

  if (!user) {
    return <LoginView demoHintsEnabled={demoHintsEnabled} onLoginSuccess={handleLoginSuccess} />;
  }

  const tabs = [
    { id: "dashboard", label: "Live Dashboard & Cloud HA", icon: Activity },
    {
      id: "incidents",
      label: `Sự cố GDP & CAPA (${dashboard?.kpis?.active_incidents ?? 0})`,
      icon: AlertOctagon,
    },
    ...(user.role === "qa" || user.role === "admin"
      ? [{ id: "audit", label: "Immutable Audit & Backup", icon: ShieldCheck }]
      : []),
    ...(user.role === "admin"
      ? [{ id: "ops", label: "Cloud Ops & SOC", icon: Terminal }]
      : []),
    { id: "rbac", label: "RBAC & Least Privilege", icon: Users },
  ];

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100 flex flex-col">
      {/* Top Navbar */}
      <header className="sticky top-0 z-30 bg-slate-900/95 backdrop-blur border-b border-slate-800">
        <div className="max-w-7xl mx-auto px-4 sm:px-6 h-16 flex items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <div className="w-9 h-9 rounded-lg bg-sky-500/15 border border-sky-500/40 flex items-center justify-center">
              <Snowflake className="w-5 h-5 text-sky-400" />
            </div>
            <div>
              <div className="font-bold text-sm text-white leading-tight">Cold-Chain Operations Portal</div>
              <div className="text-[11px] text-slate-400">Azure 2-VM HA • MQTT TLSv1.3 • Kafka KRaft • PostgreSQL 16</div>
            </div>
          </div>

          <div className="flex items-center gap-3">
            <span
              className={`hidden sm:inline-flex items-center gap-1.5 text-[11px] font-semibold px-2.5 py-1 rounded-full border ${
                sseConnected
                  ? "bg-emerald-500/10 border-emerald-500/30 text-emerald-300"
                  : "bg-slate-800 border-slate-700 text-slate-400"
              }`}
            >
              <Radio className="w-3 h-3" />
              {sseConnected ? "SSE Live" : "Reconnecting"}
            </span>

            <a
              href="/docs"
              target="_blank"
              rel="noreferrer"
              className="hidden md:inline-flex items-center gap-1 text-xs text-sky-400 hover:text-sky-300 px-2.5 py-1 rounded-lg bg-slate-800/80"
            >
              Swagger /docs <ExternalLink className="w-3 h-3" />
            </a>

            <div className="text-right hidden sm:block">
              <div className="text-xs font-semibold text-white">{user.username}</div>
              <div className="text-[10px] font-mono text-sky-300 uppercase">
                {user.role} • {user.site_scope}
              </div>
            </div>

            <button
              onClick={handleLogout}
              className="p-2 rounded-lg bg-slate-800 hover:bg-rose-500/20 hover:text-rose-300 text-slate-300 transition"
              title="Đăng xuất & Đổi vai trò"
            >
              <LogOut className="w-4 h-4" />
            </button>
          </div>
        </div>

        {/* Tab Strip */}
        <div className="max-w-7xl mx-auto px-4 sm:px-6 flex items-center gap-1 overflow-x-auto">
          {tabs.map((t) => {
            const Icon = t.icon;
            const active = activeTab === t.id;
            return (
              <button
                key={t.id}
                onClick={() => setActiveTab(t.id)}
                className={`px-4 py-2.5 text-xs font-semibold border-b-2 flex items-center gap-2 whitespace-nowrap transition ${
                  active
                    ? "border-sky-400 text-sky-300"
                    : "border-transparent text-slate-400 hover:text-slate-200"
                }`}
              >
                <Icon className="w-4 h-4" />
                {t.label}
              </button>
            );
          })}
        </div>
      </header>

      {/* Main Content */}
      <main className="max-w-7xl w-full mx-auto px-4 sm:px-6 py-6 flex-1">
        {activeTab === "dashboard" && (
          <DashboardTab
            user={user}
            dashboard={dashboard}
            readings={readings}
            haStatus={haStatus}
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

      {/* Toast Banner */}
      {toast && (
        <div className="fixed bottom-5 right-5 z-50 max-w-md">
          <div
            className={`px-4 py-3 rounded-xl border shadow-2xl text-xs font-semibold ${
              toast.type === "error"
                ? "bg-rose-950/95 border-rose-500/50 text-rose-200"
                : toast.type === "success"
                ? "bg-emerald-950/95 border-emerald-500/50 text-emerald-200"
                : "bg-slate-900/95 border-sky-500/50 text-sky-200"
            }`}
          >
            {toast.message}
          </div>
        </div>
      )}
    </div>
  );
}
