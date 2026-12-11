import { Cpu, HardDrive, Laptop, MemoryStick, Plus, RefreshCw, Wrench } from "lucide-react";
import type { BootstrapResponse, DetectedToolInfo, WorkerNodeSummary } from "../api/client";
import { OnboardingWizard } from "../components/OnboardingWizard";
import { formatBytes } from "../lib/format";

export interface DashboardViewProps {
  bootstrap: BootstrapResponse | null;
  workers: WorkerNodeSummary[];
  jobsCount?: number;
  onboardingResetSignal?: number;
  onRefresh: () => Promise<void> | void;
  onLocateTool: (tool: "blender" | "ffmpeg") => Promise<void> | void;
  onOpenAddDevice: () => void;
  onStartFirstJob?: () => void;
}

function statusPillClass(status: string): string {
  const s = status.toLowerCase();
  if (s === "active" || s === "online" || s === "healthy") {
    return "border-emerald-500/30 bg-emerald-500/15 text-emerald-300";
  }
  if (s === "degraded" || s === "draining") {
    return "border-amber-500/30 bg-amber-500/15 text-amber-300";
  }
  return "border-rose-500/30 bg-rose-500/15 text-rose-300";
}

function ToolBadge({
  label,
  info,
  onLocate,
}: {
  label: string;
  info?: DetectedToolInfo;
  onLocate: () => void;
}) {
  const ok = Boolean(info?.available);
  return (
    <div className="flex items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-2">
      <div className="min-w-0">
        <div className="flex items-center gap-2">
          <span
            className={`h-2 w-2 rounded-full ${ok ? "bg-emerald-400" : "bg-amber-400"}`}
          />
          <span className="text-xs font-semibold text-slate-200">{label}</span>
          <span className="text-xs text-slate-400">
            {ok ? info?.version || "Detected" : "Missing"}
          </span>
        </div>
        {info?.executable_path && (
          <p className="mt-0.5 truncate font-mono text-[11px] text-slate-500">{info.executable_path}</p>
        )}
      </div>
      {!ok && (
        <button
          type="button"
          onClick={onLocate}
          className="inline-flex shrink-0 items-center gap-1 rounded-md bg-amber-500 px-2.5 py-1 text-xs font-semibold text-slate-950 transition hover:bg-amber-400"
        >
          <Wrench className="h-3 w-3" />
          <span>Locate...</span>
        </button>
      )}
    </div>
  );
}

export function DashboardView({
  bootstrap,
  workers,
  jobsCount = 0,
  onboardingResetSignal = 0,
  onRefresh,
  onLocateTool,
  onOpenAddDevice,
  onStartFirstJob = () => {},
}: DashboardViewProps) {
  const hw = bootstrap?.host_hardware;
  const ramTotal = hw?.ram_total_bytes ?? 1;
  const ramAvail = hw?.ram_available_bytes ?? 0;
  const ramUsedPct = Math.min(100, Math.max(0, Math.round(((ramTotal - ramAvail) / ramTotal) * 100)));

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-xl font-semibold text-slate-100">Cluster Overview</h1>
          <p className="text-sm text-slate-400">Live hardware capacity, tools, and paired worker PCs.</p>
        </div>
        <button
          type="button"
          onClick={() => void onRefresh()}
          className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs font-medium text-slate-300 transition hover:bg-slate-800"
        >
          <RefreshCw className="h-3.5 w-3.5" />
          <span>Refresh</span>
        </button>
      </div>

      <OnboardingWizard
        bootstrap={bootstrap}
        workersCount={workers.length}
        jobsCount={jobsCount}
        resetSignal={onboardingResetSignal}
        onLocateTool={onLocateTool}
        onOpenAddDevice={onOpenAddDevice}
        onStartFirstJob={onStartFirstJob}
      />

      {/* This PC Card */}
      <section className="rounded-2xl border border-slate-800 bg-slate-900/90 p-5 shadow-sm">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800 pb-4">
          <div className="flex items-center gap-2.5">
            <div className="flex h-9 w-9 items-center justify-center rounded-xl bg-indigo-500/15 text-indigo-300">
              <Laptop className="h-5 w-5" />
            </div>
            <div>
              <h2 className="text-sm font-semibold text-slate-100">
                This PC {hw ? `(${hw.hostname})` : ""}
              </h2>
              <p className="text-xs text-slate-400">
                {hw ? `${hw.os_name} ${hw.os_release}` : "Loading host hardware..."}
              </p>
            </div>
          </div>
          {hw?.gpu_available && hw.gpu_device_name && (
            <span className="rounded-full border border-emerald-500/30 bg-emerald-500/15 px-3 py-1 text-xs font-medium text-emerald-300">
              GPU: {hw.gpu_device_name} ({formatBytes(hw.vram_available_bytes)} free)
            </span>
          )}
        </div>

        <div className="mt-4 grid gap-4 md:grid-cols-3">
          <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-3.5">
            <div className="flex items-center gap-2 text-xs font-medium text-slate-400">
              <Cpu className="h-4 w-4 text-indigo-400" />
              <span>Processor</span>
            </div>
            <p className="mt-2 text-lg font-semibold text-slate-100">
              {hw ? `${hw.cpu_cores_logical} Logical Cores` : "--"}
            </p>
            <p className="text-xs text-slate-500">
              {hw ? `${hw.cpu_cores_physical} physical · ${(hw.cpu_freq_mhz / 1000).toFixed(2)} GHz` : ""}
            </p>
          </div>

          <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-3.5">
            <div className="flex items-center justify-between text-xs font-medium text-slate-400">
              <span className="inline-flex items-center gap-2">
                <MemoryStick className="h-4 w-4 text-emerald-400" />
                <span>Memory (RAM)</span>
              </span>
              <span className="font-mono text-slate-300">{ramUsedPct}% used</span>
            </div>
            <p className="mt-2 text-lg font-semibold text-slate-100">
              {hw ? `${formatBytes(hw.ram_available_bytes)} free` : "--"}
            </p>
            <div className="mt-2 h-2 overflow-hidden rounded-full bg-slate-800">
              <div
                className="h-full rounded-full bg-emerald-400 transition-all"
                style={{ width: `${ramUsedPct}%` }}
              />
            </div>
            <p className="mt-1 text-xs text-slate-500">
              Total: {hw ? formatBytes(hw.ram_total_bytes) : "--"}
            </p>
          </div>

          <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-3.5">
            <div className="flex items-center gap-2 text-xs font-medium text-slate-400">
              <HardDrive className="h-4 w-4 text-sky-400" />
              <span>Local Storage</span>
            </div>
            <p className="mt-2 text-lg font-semibold text-slate-100">
              {hw ? `${formatBytes(hw.disk_free_bytes)} free` : "--"}
            </p>
            <p className="text-xs text-slate-500">
              Capacity: {hw ? formatBytes(hw.disk_total_bytes) : "--"}
            </p>
          </div>
        </div>

        <div className="mt-4 grid gap-3 md:grid-cols-2">
          <ToolBadge
            label="Blender"
            info={bootstrap?.tools?.blender}
            onLocate={() => void onLocateTool("blender")}
          />
          <ToolBadge
            label="FFmpeg"
            info={bootstrap?.tools?.ffmpeg}
            onLocate={() => void onLocateTool("ffmpeg")}
          />
        </div>
      </section>

      {/* Connected Devices Grid */}
      <section className="space-y-3">
        <div className="flex items-center justify-between">
          <h2 className="text-sm font-semibold uppercase tracking-wider text-slate-400">
            Connected Devices ({workers.length})
          </h2>
        </div>

        {workers.length === 0 ? (
          <div className="flex flex-col items-center justify-center rounded-2xl border border-dashed border-slate-800 bg-slate-900/50 px-6 py-12 text-center">
            <Laptop className="h-10 w-10 text-slate-600" />
            <h3 className="mt-3 text-base font-semibold text-slate-200">No worker devices connected yet</h3>
            <p className="mt-1 max-w-md text-sm text-slate-400">
              Pair another PC on your network or local machine to combine CPU, RAM, and GPU power across jobs.
            </p>
            <button
              type="button"
              onClick={onOpenAddDevice}
              className="mt-4 inline-flex items-center gap-2 rounded-xl bg-indigo-500 px-4 py-2 text-sm font-semibold text-white transition hover:bg-indigo-400"
            >
              <Plus className="h-4 w-4" />
              <span>Add+ Device</span>
            </button>
          </div>
        ) : (
          <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
            {workers.map((node) => {
              const nodeTotal = node.ram_total_bytes ?? 0;
              const nodeAvail = node.ram_available_bytes ?? 0;
              return (
                <div
                  key={node.worker_id}
                  className="rounded-xl border border-slate-800 bg-slate-900/90 p-4 shadow-sm"
                >
                  <div className="flex items-start justify-between gap-2">
                    <div className="min-w-0">
                      <h3 className="truncate text-sm font-semibold text-slate-100">
                        {node.hostname || node.worker_id}
                      </h3>
                      <p className="truncate font-mono text-xs text-slate-500">{node.ip_address}</p>
                    </div>
                    <span
                      className={`rounded-full border px-2 py-0.5 text-[11px] font-medium capitalize ${statusPillClass(
                        node.status
                      )}`}
                    >
                      {node.status}
                    </span>
                  </div>

                  <div className="mt-3 space-y-1 text-xs text-slate-400">
                    <p>Cores: {node.cpu_cores_logical ?? "?"} logical</p>
                    <p>
                      RAM:{" "}
                      {nodeTotal > 0
                        ? `${formatBytes(nodeAvail)} free / ${formatBytes(nodeTotal)}`
                        : "Telemetry pending"}
                    </p>
                    {node.gpu_available && node.gpu_device_name && (
                      <p className="truncate text-emerald-300">GPU: {node.gpu_device_name}</p>
                    )}
                  </div>

                  {node.capabilities && node.capabilities.length > 0 && (
                    <div className="mt-3 flex flex-wrap gap-1.5">
                      {node.capabilities.map((cap) => (
                        <span
                          key={cap}
                          className="rounded-md border border-slate-800 bg-slate-950 px-2 py-0.5 text-[11px] text-slate-300"
                        >
                          {cap}
                        </span>
                      ))}
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        )}
      </section>
    </div>
  );
}
