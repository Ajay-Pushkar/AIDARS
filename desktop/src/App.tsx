import { useCallback, useEffect, useState } from "react";
import { Activity, Layers, ListChecks, PlayCircle, Plus, Server, Settings } from "lucide-react";
import {
  AidarActionableError,
  aidarApi,
  getSidecarConnection,
  type ActionableError,
  type BootstrapResponse,
  type SidecarConnection,
  type UIEvent,
  type WorkerNodeSummary,
  type WorkloadSchema,
} from "./api/client";
import { ActionableErrorBanner } from "./components/ActionableErrorBanner";
import { AddDeviceModal } from "./components/AddDeviceModal";
import { useAidarEvents } from "./hooks/useAidarEvents";
import { openFolderForPath, pickLocalPath } from "./lib/tauriBridge";
import { DashboardView } from "./views/DashboardView";
import { JobsView, type LiveJobItem } from "./views/JobsView";
import { SettingsView } from "./views/SettingsView";
import { WorkloadRunnerView } from "./views/WorkloadRunnerView";

type TabKey = "cluster" | "run" | "jobs" | "settings";

export function App() {
  const [activeTab, setActiveTab] = useState<TabKey>("cluster");
  const [bootstrap, setBootstrap] = useState<BootstrapResponse | null>(null);
  const [catalog, setCatalog] = useState<WorkloadSchema[]>([]);
  const [workers, setWorkers] = useState<WorkerNodeSummary[]>([]);
  const [jobs, setJobs] = useState<LiveJobItem[]>([]);
  const [connection, setConnection] = useState<SidecarConnection | null>(null);
  const [addDeviceOpen, setAddDeviceOpen] = useState(false);
  const [onboardingResetSignal, setOnboardingResetSignal] = useState(0);
  const [diagNotice, setDiagNotice] = useState<string | null>(null);
  const [globalError, setGlobalError] = useState<ActionableError | null>(null);

  const loadBootstrapAndCatalog = useCallback(async () => {
    try {
      const [conn, boot, cat] = await Promise.all([
        getSidecarConnection(),
        aidarApi.getBootstrap(),
        aidarApi.getCatalog(),
      ]);
      setConnection(conn);
      setBootstrap(boot);
      setWorkers(boot.workers ?? []);
      setCatalog(cat);
      setJobs((prev) => {
        const byId = new Map(prev.map((j) => [j.job_id, j]));
        return (boot.active_jobs ?? []).map((j) => ({
          ...byId.get(j.job_id),
          ...j,
        }));
      });
      setGlobalError(null);
    } catch (err) {
      if (err instanceof AidarActionableError) {
        setGlobalError(err.actionable);
      }
    }
  }, []);

  useEffect(() => {
    void loadBootstrapAndCatalog();
  }, [loadBootstrapAndCatalog]);

  const handleEvent = useCallback(
    (ev: UIEvent) => {
      const payload = (ev.payload ?? {}) as Record<string, unknown>;
      if (ev.type === "node.telemetry") {
        const wid = typeof payload.worker_id === "string" ? payload.worker_id : null;
        if (wid) {
          setWorkers((prev) =>
            prev.map((w) =>
              w.worker_id === wid
                ? {
                    ...w,
                    status: typeof payload.status === "string" ? payload.status : w.status,
                    ram_available_bytes:
                      typeof payload.ram_available_bytes === "number"
                        ? payload.ram_available_bytes
                        : w.ram_available_bytes,
                  }
                : w
            )
          );
        }
      } else if (ev.type === "pairing.updated" && payload.status === "paired") {
        void loadBootstrapAndCatalog();
      } else if (ev.type === "job.queued" && ev.job_id) {
        const jobId = ev.job_id;
        setJobs((prev) => {
          if (prev.some((j) => j.job_id === jobId)) return prev;
          return [
            {
              job_id: jobId,
              state: "queued",
              total_chunks: Number(payload.total_chunks ?? 1),
              completed_chunks: 0,
              failed_chunks: 0,
              running_chunks: 0,
              created_at: Date.now() / 1000,
              percent: 0,
              stage: "queued",
              workload_type: typeof payload.workload_type === "string" ? payload.workload_type : undefined,
            },
            ...prev,
          ];
        });
      } else if (ev.type === "job.progress" && ev.job_id) {
        const jobId = ev.job_id;
        setJobs((prev) =>
          prev.map((j) =>
            j.job_id === jobId
              ? {
                  ...j,
                  state: "running",
                  stage: typeof payload.stage === "string" ? payload.stage : "running",
                  percent: typeof payload.percent === "number" ? payload.percent : j.percent,
                  completed_chunks: Number(payload.completed_chunks ?? j.completed_chunks),
                  total_chunks: Number(payload.total_chunks ?? j.total_chunks),
                }
              : j
          )
        );
      } else if (ev.type === "chunk.rescued" && ev.job_id) {
        const jobId = ev.job_id;
        setJobs((prev) => prev.map((j) => (j.job_id === jobId ? { ...j, rescued: true } : j)));
      } else if (ev.type === "job.completed" && ev.job_id) {
        const jobId = ev.job_id;
        setJobs((prev) =>
          prev.map((j) =>
            j.job_id === jobId
              ? {
                  ...j,
                  state: "completed",
                  stage: "completed",
                  percent: 100,
                  completed_chunks: Number(payload.completed_chunks ?? j.total_chunks),
                }
              : j
          )
        );
      } else if (ev.type === "job.failed" && ev.job_id) {
        const jobId = ev.job_id;
        const nextState = payload.cancelled ? "cancelled" : String(payload.state ?? "failed");
        setJobs((prev) =>
          prev.map((j) => (j.job_id === jobId ? { ...j, state: nextState, stage: nextState } : j))
        );
      } else if (ev.type === "error.actionable" && payload.error) {
        setGlobalError(payload.error as ActionableError);
      } else if (ev.type === "guardrails.updated") {
        setBootstrap((prev) =>
          prev
            ? {
                ...prev,
                guardrails:
                  (payload.guardrails as BootstrapResponse["guardrails"]) ?? prev.guardrails,
                worker_accepting_jobs:
                  typeof payload.worker_accepting_jobs === "boolean"
                    ? payload.worker_accepting_jobs
                    : prev.worker_accepting_jobs,
                worker_status_reason:
                  typeof payload.worker_status_reason === "string"
                    ? payload.worker_status_reason
                    : prev.worker_status_reason,
              }
            : prev
        );
      }
    },
    [loadBootstrapAndCatalog]
  );

  const { connected: wsConnected, lastSeq } = useAidarEvents({
    initialSeq: bootstrap?.latest_event_seq ?? 0,
    enabled: Boolean(connection),
    onEvent: handleEvent,
  });

  const handleLocateTool = async (tool: "blender" | "ffmpeg") => {
    const picked = await pickLocalPath({
      title: `Locate ${tool} executable`,
      directory: false,
      acceptExtensions: [".exe", ".bat", ".cmd"],
    });
    if (!picked) return;
    try {
      await aidarApi.setToolPath({ tool, executable_path: picked });
      await loadBootstrapAndCatalog();
    } catch (err) {
      if (err instanceof AidarActionableError) {
        setGlobalError(err.actionable);
      }
    }
  };

  const navItems: Array<{ key: TabKey; label: string; icon: JSX.Element }> = [
    { key: "cluster", label: "Cluster", icon: <Server className="h-4 w-4" /> },
    { key: "run", label: "Run Job", icon: <PlayCircle className="h-4 w-4" /> },
    { key: "jobs", label: "Jobs", icon: <ListChecks className="h-4 w-4" /> },
    { key: "settings", label: "Settings", icon: <Settings className="h-4 w-4" /> },
  ];

  return (
    <div className="flex min-h-screen bg-slate-950 text-slate-100">
      {/* Compact Left Sidebar */}
      <aside className="flex w-56 shrink-0 flex-col border-r border-slate-800/80 bg-slate-900/70 p-4">
        <div className="flex items-center gap-2.5 px-2 pb-6 pt-1">
          <div className="flex h-8 w-8 items-center justify-center rounded-xl bg-indigo-500 text-white shadow-sm">
            <Layers className="h-4 w-4" />
          </div>
          <div>
            <div className="text-sm font-bold tracking-wide text-slate-100">AIDAR</div>
            <div className="text-[11px] text-slate-400">Studio v{bootstrap?.app_version || "0.5.0"}</div>
          </div>
        </div>

        <nav className="flex-1 space-y-1">
          {navItems.map((item) => {
            const active = activeTab === item.key;
            return (
              <button
                key={item.key}
                type="button"
                onClick={() => setActiveTab(item.key)}
                className={`flex w-full items-center gap-3 rounded-xl px-3 py-2.5 text-sm font-medium transition ${
                  active
                    ? "bg-indigo-500/20 text-indigo-200"
                    : "text-slate-400 hover:bg-slate-800/70 hover:text-slate-200"
                }`}
              >
                {item.icon}
                <span>{item.label}</span>
              </button>
            );
          })}
        </nav>

        <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-3 text-xs text-slate-400">
          <div className="flex items-center gap-2">
            <Activity className={`h-3.5 w-3.5 ${wsConnected ? "text-emerald-400" : "text-amber-400"}`} />
            <span>{wsConnected ? "Engine Live" : "Connecting..."}</span>
          </div>
        </div>
      </aside>

      {/* Main Content */}
      <div className="flex min-w-0 flex-1 flex-col">
        <header className="flex items-center justify-between border-b border-slate-800/80 bg-slate-900/40 px-6 py-3.5">
          <div className="flex items-center gap-3 text-xs text-slate-400">
            <span className="rounded-full border border-slate-800 bg-slate-900 px-2.5 py-1 text-slate-300">
              {workers.length} {workers.length === 1 ? "Device" : "Devices"} Online
            </span>
          </div>
          <button
            type="button"
            onClick={() => setAddDeviceOpen(true)}
            className="inline-flex items-center gap-1.5 rounded-xl bg-indigo-500 px-4 py-2 text-xs font-semibold text-white shadow-sm transition hover:bg-indigo-400"
          >
            <Plus className="h-4 w-4" />
            <span>Add+ Device</span>
          </button>
        </header>

        <main className="flex-1 overflow-y-auto p-6">
          <div className="mx-auto max-w-6xl space-y-6">
            {diagNotice && (
              <div className="rounded-xl border border-emerald-500/30 bg-emerald-500/10 px-4 py-3 text-sm text-emerald-200">
                {diagNotice}
              </div>
            )}
            {globalError && (
              <ActionableErrorBanner
                error={globalError}
                onAction={(action) => {
                  if (action.type === "OPEN_ADD_DEVICE") setAddDeviceOpen(true);
                  else if (action.type === "PICK_EXECUTABLE") {
                    const tool = String(action.payload?.tool ?? "blender") === "ffmpeg" ? "ffmpeg" : "blender";
                    void handleLocateTool(tool);
                  } else if (action.type === "RESTART_APP") {
                    void loadBootstrapAndCatalog();
                  } else if (action.type === "EXPORT_DIAGNOSTICS") {
                    void (async () => {
                      try {
                        const res = await aidarApi.exportDiagnostics();
                        setDiagNotice(`Exported sanitized diagnostic bundle: ${res.filename}`);
                        await openFolderForPath(res.zip_path);
                      } catch {
                        // Ignore secondary export error
                      }
                    })();
                  }
                }}
                onDismiss={() => setGlobalError(null)}
              />
            )}

            {activeTab === "cluster" && (
              <DashboardView
                bootstrap={bootstrap}
                workers={workers}
                jobsCount={jobs.length}
                onboardingResetSignal={onboardingResetSignal}
                onRefresh={loadBootstrapAndCatalog}
                onLocateTool={handleLocateTool}
                onOpenAddDevice={() => setAddDeviceOpen(true)}
                onStartFirstJob={() => setActiveTab("run")}
              />
            )}

            {activeTab === "run" && (
              <WorkloadRunnerView
                catalog={catalog}
                onJobSubmitted={(jobId, workloadType, totalChunks) => {
                  setJobs((prev) => {
                    if (prev.some((j) => j.job_id === jobId)) return prev;
                    return [
                      {
                        job_id: jobId,
                        state: "queued",
                        total_chunks: totalChunks,
                        completed_chunks: 0,
                        failed_chunks: 0,
                        running_chunks: 0,
                        created_at: Date.now() / 1000,
                        percent: 0,
                        stage: "queued",
                        workload_type: workloadType,
                      },
                      ...prev,
                    ];
                  });
                  setActiveTab("jobs");
                }}
                onToolConfigured={loadBootstrapAndCatalog}
                onOpenAddDevice={() => setAddDeviceOpen(true)}
              />
            )}

            {activeTab === "jobs" && (
              <JobsView jobs={jobs} onRefresh={loadBootstrapAndCatalog} />
            )}

            {activeTab === "settings" && (
              <SettingsView
                bootstrap={bootstrap}
                connection={connection}
                wsConnected={wsConnected}
                lastSeq={lastSeq}
                onRefresh={loadBootstrapAndCatalog}
                onShowOnboarding={() => {
                  setOnboardingResetSignal((n) => n + 1);
                  setActiveTab("cluster");
                }}
              />
            )}
          </div>
        </main>
      </div>

      <AddDeviceModal
        open={addDeviceOpen}
        onClose={() => setAddDeviceOpen(false)}
        onPaired={() => void loadBootstrapAndCatalog()}
        relayUrl={bootstrap?.relay_url ?? null}
      />
    </div>
  );
}

export default App;
