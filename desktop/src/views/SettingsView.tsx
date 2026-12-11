import { useEffect, useState } from "react";
import {
  Check,
  Copy,
  Download,
  FileArchive,
  FolderOpen,
  Globe,
  Pause,
  Play,
  RefreshCw,
  Save,
  ShieldCheck,
  Sparkles,
} from "lucide-react";
import {
  AidarActionableError,
  aidarApi,
  checkForAppUpdates,
  type ActionableError,
  type AppUpdateCheckResult,
  type BootstrapResponse,
  type DiagnosticExportResponse,
  type GuardrailsStateResponse,
  type RelaySettingResponse,
  type RelaySettingUpdateRequest,
  type SidecarConnection,
  type WorkerGuardrails,
} from "../api/client";
import { ActionableErrorBanner } from "../components/ActionableErrorBanner";
import { clearOnboardingDismissed } from "../components/OnboardingWizard";
import { openFolderForPath, pickLocalPath } from "../lib/tauriBridge";

export interface SettingsViewProps {
  bootstrap: BootstrapResponse | null;
  connection: SidecarConnection | null;
  wsConnected: boolean;
  lastSeq: number;
  onRefresh: () => Promise<void> | void;
  updateGuardrailsFn?: (payload: WorkerGuardrails) => Promise<GuardrailsStateResponse>;
  setRelayUrlFn?: (payload: RelaySettingUpdateRequest) => Promise<RelaySettingResponse>;
  exportDiagnosticsFn?: () => Promise<DiagnosticExportResponse>;
  checkUpdatesFn?: () => Promise<AppUpdateCheckResult>;
  onShowOnboarding?: () => void;
}

const DEFAULT_GUARDRAILS: WorkerGuardrails = {
  max_cpu_percent: 75,
  max_ram_percent: 70,
  pause_when_active: false,
  idle_threshold_seconds: 120,
  paused_manually: false,
};

export function SettingsView({
  bootstrap,
  connection,
  wsConnected,
  lastSeq,
  onRefresh,
  updateGuardrailsFn = aidarApi.updateGuardrails,
  setRelayUrlFn = aidarApi.setRelayUrl,
  exportDiagnosticsFn = () => aidarApi.exportDiagnostics(),
  checkUpdatesFn = checkForAppUpdates,
  onShowOnboarding,
}: SettingsViewProps) {
  const [blenderPath, setBlenderPath] = useState(bootstrap?.tools?.blender?.executable_path ?? "");
  const [ffmpegPath, setFfmpegPath] = useState(bootstrap?.tools?.ffmpeg?.executable_path ?? "");
  const [savingTool, setSavingTool] = useState<"blender" | "ffmpeg" | null>(null);

  const [guardrails, setGuardrails] = useState<WorkerGuardrails>(
    bootstrap?.guardrails ?? DEFAULT_GUARDRAILS
  );
  const [savingGuardrails, setSavingGuardrails] = useState(false);

  const [relayUrl, setRelayUrl] = useState(bootstrap?.relay_url ?? "");
  const [savingRelay, setSavingRelay] = useState(false);
  const [exportingDiag, setExportingDiag] = useState(false);
  const [checkingUpdate, setCheckingUpdate] = useState(false);
  const [updateMsg, setUpdateMsg] = useState<string | null>(null);

  const [savedMsg, setSavedMsg] = useState<string | null>(null);
  const [copiedDiag, setCopiedDiag] = useState(false);
  const [error, setError] = useState<ActionableError | null>(null);

  useEffect(() => {
    setBlenderPath(bootstrap?.tools?.blender?.executable_path ?? "");
    setFfmpegPath(bootstrap?.tools?.ffmpeg?.executable_path ?? "");
    if (bootstrap?.guardrails) {
      setGuardrails(bootstrap.guardrails);
    }
    setRelayUrl(bootstrap?.relay_url ?? "");
  }, [bootstrap]);

  const saveTool = async (tool: "blender" | "ffmpeg", exePath: string) => {
    setSavingTool(tool);
    setError(null);
    setSavedMsg(null);
    try {
      const updated = await aidarApi.setToolPath({ tool, executable_path: exePath });
      setSavedMsg(`Saved ${tool} executable (${updated.version || updated.executable_path}).`);
      await onRefresh();
    } catch (err) {
      if (err instanceof AidarActionableError) {
        setError(err.actionable);
      }
    } finally {
      setSavingTool(null);
    }
  };

  const browseTool = async (tool: "blender" | "ffmpeg") => {
    const picked = await pickLocalPath({
      title: `Locate ${tool} executable`,
      directory: false,
      acceptExtensions: [".exe", ".bat", ".cmd"],
    });
    if (picked) {
      if (tool === "blender") setBlenderPath(picked);
      else setFfmpegPath(picked);
      await saveTool(tool, picked);
    }
  };

  const persistGuardrails = async (next: WorkerGuardrails, msg: string) => {
    setSavingGuardrails(true);
    setError(null);
    setSavedMsg(null);
    try {
      const resp = await updateGuardrailsFn(next);
      setGuardrails(resp.guardrails);
      setSavedMsg(msg);
      await onRefresh();
    } catch (err) {
      if (err instanceof AidarActionableError) {
        setError(err.actionable);
      }
    } finally {
      setSavingGuardrails(false);
    }
  };

  const handleToggleManualPause = async () => {
    const nextPaused = !guardrails.paused_manually;
    const next = { ...guardrails, paused_manually: nextPaused };
    setGuardrails(next);
    await persistGuardrails(
      next,
      nextPaused ? "Worker paused manually." : "Worker resumed and ready for jobs."
    );
  };

  const handleSaveRelay = async () => {
    setSavingRelay(true);
    setError(null);
    setSavedMsg(null);
    try {
      const resp = await setRelayUrlFn({ relay_url: relayUrl.trim() || null });
      setRelayUrl(resp.relay_url ?? "");
      setSavedMsg(
        resp.relay_url
          ? `Saved relay server URL: ${resp.relay_url}`
          : "Cleared custom relay server URL (direct QUIC + LAN mode)."
      );
      await onRefresh();
    } catch (err) {
      if (err instanceof AidarActionableError) {
        setError(err.actionable);
      }
    } finally {
      setSavingRelay(false);
    }
  };

  const handleExportDiagnostics = async () => {
    setExportingDiag(true);
    setError(null);
    setSavedMsg(null);
    try {
      const res = await exportDiagnosticsFn();
      setSavedMsg(
        `Exported sanitized diagnostic bundle: ${res.filename} (${Math.max(1, Math.round(res.size_bytes / 1024))} KB)`
      );
      await openFolderForPath(res.zip_path);
    } catch (err) {
      if (err instanceof AidarActionableError) {
        setError(err.actionable);
      }
    } finally {
      setExportingDiag(false);
    }
  };

  const handleCheckUpdates = async () => {
    setCheckingUpdate(true);
    setUpdateMsg(null);
    try {
      const res = await checkUpdatesFn();
      setUpdateMsg(res.message);
    } catch {
      setUpdateMsg("Updates not configured in dev build");
    } finally {
      setCheckingUpdate(false);
    }
  };

  const handleCopyDiagnostics = async () => {
    const payload = {
      app_version: bootstrap?.app_version,
      ui_mode: bootstrap?.ui_mode,
      coordinator_id: bootstrap?.coordinator_id,
      base_url: connection?.base_url,
      ws_connected: wsConnected,
      last_seq: lastSeq,
      host_hardware: bootstrap?.host_hardware,
      tools: bootstrap?.tools,
      guardrails,
      worker_accepting_jobs: bootstrap?.worker_accepting_jobs,
      worker_status_reason: bootstrap?.worker_status_reason,
    };
    try {
      await navigator.clipboard.writeText(JSON.stringify(payload, null, 2));
      setCopiedDiag(true);
      window.setTimeout(() => setCopiedDiag(false), 2000);
    } catch {
      // Clipboard unavailable in headless environments
    }
  };

  const acceptingJobs = !guardrails.paused_manually && (bootstrap?.worker_accepting_jobs ?? true);
  const statusLabel = guardrails.paused_manually
    ? "Paused Manually"
    : bootstrap?.worker_status_reason === "user_active"
      ? "Paused (PC In Use)"
      : acceptingJobs
        ? "Accepting Jobs"
        : "Paused";

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold text-slate-100">Tools, Safety &amp; Diagnostics</h1>
        <p className="text-sm text-slate-400">
          Configure local worker resource caps, idle auto-pause, external executables, and sidecar telemetry.
        </p>
      </div>

      {error && <ActionableErrorBanner error={error} onDismiss={() => setError(null)} />}
      {savedMsg && (
        <div className="rounded-xl border border-emerald-500/30 bg-emerald-500/10 px-4 py-3 text-sm text-emerald-200">
          {savedMsg}
        </div>
      )}

      {/* Worker Safety & Guardrails */}
      <section
        data-testid="guardrails-section"
        className="space-y-5 rounded-2xl border border-slate-800 bg-slate-900/90 p-5"
      >
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2.5">
            <ShieldCheck className="h-5 w-5 text-indigo-400" />
            <div>
              <h2 className="text-sm font-semibold text-slate-100">Worker Safety &amp; Guardrails</h2>
              <p className="text-xs text-slate-400">
                Keep this PC responsive while sharing compute with the cluster.
              </p>
            </div>
          </div>

          <div className="flex items-center gap-2.5">
            <span
              data-testid="guardrails-status-badge"
              className={`rounded-full px-2.5 py-0.5 text-xs font-medium ${
                acceptingJobs
                  ? "bg-emerald-500/15 text-emerald-300"
                  : "bg-amber-500/15 text-amber-300"
              }`}
            >
              {statusLabel}
            </span>
            <button
              type="button"
              data-testid="toggle-pause-worker-btn"
              disabled={savingGuardrails}
              onClick={() => void handleToggleManualPause()}
              className={`inline-flex items-center gap-1.5 rounded-lg px-3.5 py-2 text-xs font-semibold transition disabled:opacity-50 ${
                guardrails.paused_manually
                  ? "bg-emerald-500 text-slate-950 hover:bg-emerald-400"
                  : "border border-amber-500/40 bg-amber-500/15 text-amber-200 hover:bg-amber-500/25"
              }`}
            >
              {guardrails.paused_manually ? (
                <>
                  <Play className="h-3.5 w-3.5" />
                  <span>Resume Worker</span>
                </>
              ) : (
                <>
                  <Pause className="h-3.5 w-3.5" />
                  <span>Pause Worker</span>
                </>
              )}
            </button>
          </div>
        </div>

        <div className="grid gap-4 md:grid-cols-2">
          <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-4">
            <div className="flex items-center justify-between text-xs font-medium text-slate-300">
              <label htmlFor="guardrails-cpu-slider">CPU Cap</label>
              <span className="font-mono text-indigo-300">{guardrails.max_cpu_percent}%</span>
            </div>
            <input
              id="guardrails-cpu-slider"
              type="range"
              min={25}
              max={100}
              step={5}
              value={guardrails.max_cpu_percent ?? 75}
              onChange={(e) =>
                setGuardrails((prev) => ({
                  ...prev,
                  max_cpu_percent: Number(e.target.value),
                }))
              }
              className="mt-3 w-full accent-indigo-500"
            />
            <div className="mt-1 flex justify-between text-[11px] text-slate-500">
              <span>25% (Quiet)</span>
              <span>100% (Full)</span>
            </div>
          </div>

          <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-4">
            <div className="flex items-center justify-between text-xs font-medium text-slate-300">
              <label htmlFor="guardrails-ram-slider">RAM Cap</label>
              <span className="font-mono text-indigo-300">{guardrails.max_ram_percent}%</span>
            </div>
            <input
              id="guardrails-ram-slider"
              type="range"
              min={25}
              max={90}
              step={5}
              value={guardrails.max_ram_percent ?? 70}
              onChange={(e) =>
                setGuardrails((prev) => ({
                  ...prev,
                  max_ram_percent: Number(e.target.value),
                }))
              }
              className="mt-3 w-full accent-indigo-500"
            />
            <div className="mt-1 flex justify-between text-[11px] text-slate-500">
              <span>25%</span>
              <span>90% Max</span>
            </div>
          </div>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-4 rounded-xl border border-slate-800 bg-slate-950/60 p-4">
          <label className="flex cursor-pointer items-center gap-3 text-sm text-slate-200">
            <input
              type="checkbox"
              checked={Boolean(guardrails.pause_when_active)}
              onChange={(e) =>
                setGuardrails((prev) => ({
                  ...prev,
                  pause_when_active: e.target.checked,
                }))
              }
              className="h-4 w-4 rounded border-slate-600 bg-slate-900 text-indigo-500 focus:ring-indigo-500"
            />
            <span>Pause automatically while I&apos;m using this PC</span>
          </label>

          <div className="flex items-center gap-2">
            <label htmlFor="guardrails-idle-wait" className="text-xs text-slate-400">
              Resume after idle for
            </label>
            <select
              id="guardrails-idle-wait"
              disabled={!guardrails.pause_when_active}
              value={guardrails.idle_threshold_seconds ?? 120}
              onChange={(e) =>
                setGuardrails((prev) => ({
                  ...prev,
                  idle_threshold_seconds: Number(e.target.value),
                }))
              }
              className="rounded-lg border border-slate-700 bg-slate-900 px-2.5 py-1.5 text-xs text-slate-100 disabled:opacity-50"
            >
              <option value={30}>30 seconds</option>
              <option value={60}>1 minute</option>
              <option value={120}>2 minutes</option>
              <option value={300}>5 minutes</option>
              <option value={900}>15 minutes</option>
              <option value={1800}>30 minutes</option>
            </select>

            <button
              type="button"
              data-testid="save-guardrails-btn"
              disabled={savingGuardrails}
              onClick={() =>
                void persistGuardrails(guardrails, "Worker safety guardrails updated.")
              }
              className="inline-flex items-center gap-1.5 rounded-lg bg-indigo-500 px-3 py-1.5 text-xs font-semibold text-white hover:bg-indigo-400 disabled:opacity-50"
            >
              <Save className="h-3.5 w-3.5" />
              <span>Save Guardrails</span>
            </button>
          </div>
        </div>
      </section>

      {/* Tool Paths */}
      <section className="space-y-4 rounded-2xl border border-slate-800 bg-slate-900/90 p-5">
        <h2 className="text-sm font-semibold text-slate-100">External Executables</h2>

        <div className="space-y-1.5">
          <label htmlFor="settings-blender-path" className="block text-xs font-medium text-slate-300">
            Blender Executable ({bootstrap?.tools?.blender?.version || "auto-detect"})
          </label>
          <div className="flex gap-2">
            <input
              id="settings-blender-path"
              type="text"
              value={blenderPath}
              onChange={(e) => setBlenderPath(e.target.value)}
              placeholder="Path to blender.exe"
              className="flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-xs text-slate-100 focus:border-indigo-500 focus:outline-none"
            />
            <button
              type="button"
              onClick={() => void browseTool("blender")}
              className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-2 text-xs font-medium text-slate-200 hover:bg-slate-700"
            >
              <FolderOpen className="h-3.5 w-3.5" />
              <span>Browse...</span>
            </button>
            <button
              type="button"
              disabled={!blenderPath || savingTool === "blender"}
              onClick={() => void saveTool("blender", blenderPath)}
              className="inline-flex items-center gap-1.5 rounded-lg bg-indigo-500 px-3 py-2 text-xs font-semibold text-white hover:bg-indigo-400 disabled:opacity-50"
            >
              <Save className="h-3.5 w-3.5" />
              <span>Save</span>
            </button>
          </div>
        </div>

        <div className="space-y-1.5">
          <label htmlFor="settings-ffmpeg-path" className="block text-xs font-medium text-slate-300">
            FFmpeg Executable ({bootstrap?.tools?.ffmpeg?.version || "auto-detect"})
          </label>
          <div className="flex gap-2">
            <input
              id="settings-ffmpeg-path"
              type="text"
              value={ffmpegPath}
              onChange={(e) => setFfmpegPath(e.target.value)}
              placeholder="Path to ffmpeg.exe"
              className="flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-xs text-slate-100 focus:border-indigo-500 focus:outline-none"
            />
            <button
              type="button"
              onClick={() => void browseTool("ffmpeg")}
              className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-2 text-xs font-medium text-slate-200 hover:bg-slate-700"
            >
              <FolderOpen className="h-3.5 w-3.5" />
              <span>Browse...</span>
            </button>
            <button
              type="button"
              disabled={!ffmpegPath || savingTool === "ffmpeg"}
              onClick={() => void saveTool("ffmpeg", ffmpegPath)}
              className="inline-flex items-center gap-1.5 rounded-lg bg-indigo-500 px-3 py-2 text-xs font-semibold text-white hover:bg-indigo-400 disabled:opacity-50"
            >
              <Save className="h-3.5 w-3.5" />
              <span>Save</span>
            </button>
          </div>
        </div>
      </section>

      {/* Sidecar Diagnostics & Relay */}
      <section className="space-y-4 rounded-2xl border border-slate-800 bg-slate-900/90 p-5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h2 className="text-sm font-semibold text-slate-100">Diagnostics &amp; Cross-ISP Relay</h2>
          <div className="flex flex-wrap items-center gap-2">
            <button
              type="button"
              data-testid="export-diagnostics-btn"
              disabled={exportingDiag}
              onClick={() => void handleExportDiagnostics()}
              className="inline-flex items-center gap-1.5 rounded-lg bg-indigo-500 px-3 py-1.5 text-xs font-semibold text-white hover:bg-indigo-400 disabled:opacity-50"
            >
              <FileArchive className="h-3.5 w-3.5" />
              <span>{exportingDiag ? "Exporting..." : "Export Diagnostic Bundle (.zip)"}</span>
            </button>
            <button
              type="button"
              onClick={() => void handleCopyDiagnostics()}
              className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700"
            >
              {copiedDiag ? <Check className="h-3.5 w-3.5 text-emerald-400" /> : <Copy className="h-3.5 w-3.5" />}
              <span>{copiedDiag ? "Copied Diagnostics" : "Copy Diagnostics"}</span>
            </button>
          </div>
        </div>

        <div className="space-y-1.5 rounded-xl border border-slate-800 bg-slate-950/60 p-4">
          <label htmlFor="settings-relay-url" className="flex items-center gap-1.5 text-xs font-medium text-slate-300">
            <Globe className="h-3.5 w-3.5 text-indigo-400" />
            <span>Relay Server URL (Optional for Cross-ISP CGNAT Fallback)</span>
          </label>
          <div className="flex gap-2">
            <input
              id="settings-relay-url"
              type="url"
              value={relayUrl}
              onChange={(e) => setRelayUrl(e.target.value)}
              placeholder="wss://aidar-relay.fly.dev"
              className="flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-xs text-slate-100 focus:border-indigo-500 focus:outline-none"
            />
            <button
              type="button"
              data-testid="save-relay-url-btn"
              disabled={savingRelay}
              onClick={() => void handleSaveRelay()}
              className="inline-flex items-center gap-1.5 rounded-lg bg-indigo-500 px-3 py-2 text-xs font-semibold text-white hover:bg-indigo-400 disabled:opacity-50"
            >
              <Save className="h-3.5 w-3.5" />
              <span>Save Relay</span>
            </button>
          </div>
        </div>

        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
          <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-3">
            <span className="text-xs text-slate-500">Endpoint</span>
            <p className="mt-1 truncate font-mono text-xs text-slate-200">
              {connection?.base_url || "Resolving..."}
            </p>
          </div>
          <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-3">
            <span className="text-xs text-slate-500">Runtime Mode</span>
            <p className="mt-1 font-mono text-xs uppercase text-slate-200">
              {bootstrap?.ui_mode || "desktop"}
            </p>
          </div>
          <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-3">
            <span className="text-xs text-slate-500">Event Stream</span>
            <p className={`mt-1 text-xs font-semibold ${wsConnected ? "text-emerald-300" : "text-amber-300"}`}>
              {wsConnected ? `Connected (seq #${lastSeq})` : "Reconnecting..."}
            </p>
          </div>
          <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-3">
            <span className="text-xs text-slate-500">Coordinator ID</span>
            <p className="mt-1 truncate font-mono text-xs text-slate-200">
              {bootstrap?.coordinator_id || "--"}
            </p>
          </div>
        </div>
      </section>

      {/* App Version, Updates & Getting Started Guide */}
      <section className="flex flex-wrap items-center justify-between gap-4 rounded-2xl border border-slate-800 bg-slate-900/90 p-5">
        <div>
          <h2 className="text-sm font-semibold text-slate-100">
            App Version v{bootstrap?.app_version || "0.5.0"} &amp; Updates
          </h2>
          <p className="mt-0.5 text-xs text-slate-400">
            {updateMsg || "Check for signed AIDAR Desktop updates or reopen the getting started checklist."}
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            data-testid="show-onboarding-btn"
            onClick={() => {
              clearOnboardingDismissed();
              onShowOnboarding?.();
              setSavedMsg("Getting Started guide restored on the Cluster tab.");
            }}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700"
          >
            <Sparkles className="h-3.5 w-3.5 text-indigo-300" />
            <span>Show Getting Started Guide</span>
          </button>
          <button
            type="button"
            data-testid="check-updates-btn"
            disabled={checkingUpdate}
            onClick={() => void handleCheckUpdates()}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700 disabled:opacity-50"
          >
            {checkingUpdate ? <RefreshCw className="h-3.5 w-3.5 animate-spin" /> : <Download className="h-3.5 w-3.5" />}
            <span>Check for Updates</span>
          </button>
        </div>
      </section>
    </div>
  );
}
