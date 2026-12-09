import { useEffect, useState } from "react";
import { Check, Copy, FolderOpen, Save } from "lucide-react";
import {
  AidarActionableError,
  aidarApi,
  type ActionableError,
  type BootstrapResponse,
  type SidecarConnection,
} from "../api/client";
import { ActionableErrorBanner } from "../components/ActionableErrorBanner";
import { pickLocalPath } from "../lib/tauriBridge";

export interface SettingsViewProps {
  bootstrap: BootstrapResponse | null;
  connection: SidecarConnection | null;
  wsConnected: boolean;
  lastSeq: number;
  onRefresh: () => Promise<void> | void;
}

export function SettingsView({
  bootstrap,
  connection,
  wsConnected,
  lastSeq,
  onRefresh,
}: SettingsViewProps) {
  const [blenderPath, setBlenderPath] = useState(bootstrap?.tools?.blender?.executable_path ?? "");
  const [ffmpegPath, setFfmpegPath] = useState(bootstrap?.tools?.ffmpeg?.executable_path ?? "");
  const [savingTool, setSavingTool] = useState<"blender" | "ffmpeg" | null>(null);
  const [savedMsg, setSavedMsg] = useState<string | null>(null);
  const [copiedDiag, setCopiedDiag] = useState(false);
  const [error, setError] = useState<ActionableError | null>(null);

  useEffect(() => {
    setBlenderPath(bootstrap?.tools?.blender?.executable_path ?? "");
    setFfmpegPath(bootstrap?.tools?.ffmpeg?.executable_path ?? "");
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
    };
    try {
      await navigator.clipboard.writeText(JSON.stringify(payload, null, 2));
      setCopiedDiag(true);
      window.setTimeout(() => setCopiedDiag(false), 2000);
    } catch {
      // Clipboard unavailable in headless environments
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold text-slate-100">Tools & Diagnostics</h1>
        <p className="text-sm text-slate-400">Configure local render executables and inspect sidecar status.</p>
      </div>

      {error && <ActionableErrorBanner error={error} onDismiss={() => setError(null)} />}
      {savedMsg && (
        <div className="rounded-xl border border-emerald-500/30 bg-emerald-500/10 px-4 py-3 text-sm text-emerald-200">
          {savedMsg}
        </div>
      )}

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

      {/* Sidecar Diagnostics */}
      <section className="rounded-2xl border border-slate-800 bg-slate-900/90 p-5">
        <div className="flex items-center justify-between">
          <h2 className="text-sm font-semibold text-slate-100">Local Sidecar Bridge</h2>
          <button
            type="button"
            onClick={() => void handleCopyDiagnostics()}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700"
          >
            {copiedDiag ? <Check className="h-3.5 w-3.5 text-emerald-400" /> : <Copy className="h-3.5 w-3.5" />}
            <span>{copiedDiag ? "Copied Diagnostics" : "Copy Diagnostics"}</span>
          </button>
        </div>

        <div className="mt-4 grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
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
    </div>
  );
}
