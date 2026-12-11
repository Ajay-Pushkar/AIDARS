import { useEffect, useState } from "react";
import { CheckCircle2, Circle, Laptop, PlayCircle, Sparkles, Wrench, X } from "lucide-react";
import type { BootstrapResponse } from "../api/client";

export const ONBOARDING_DISMISSED_KEY = "aidar_onboarding_dismissed_v1";

export interface OnboardingWizardProps {
  bootstrap: BootstrapResponse | null;
  workersCount: number;
  jobsCount: number;
  resetSignal?: number;
  onLocateTool: (tool: "blender" | "ffmpeg") => Promise<void> | void;
  onOpenAddDevice: () => void;
  onStartFirstJob: () => void;
}

function readDismissedFlag(): boolean {
  try {
    return window.localStorage.getItem(ONBOARDING_DISMISSED_KEY) === "1";
  } catch {
    return false;
  }
}

export function clearOnboardingDismissed(): void {
  try {
    window.localStorage.removeItem(ONBOARDING_DISMISSED_KEY);
  } catch {
    // Ignore storage errors in restricted environments
  }
}

export function OnboardingWizard({
  bootstrap,
  workersCount,
  jobsCount,
  resetSignal = 0,
  onLocateTool,
  onOpenAddDevice,
  onStartFirstJob,
}: OnboardingWizardProps) {
  const [dismissed, setDismissed] = useState<boolean>(() => readDismissedFlag());

  useEffect(() => {
    if (resetSignal > 0) {
      clearOnboardingDismissed();
      setDismissed(false);
    }
  }, [resetSignal]);

  if (dismissed) {
    return null;
  }

  const tools = bootstrap?.tools;
  const hasTools = Boolean(tools?.blender?.available || tools?.ffmpeg?.available);
  const hasSecondPc = workersCount > 0;
  const hasRunJob = jobsCount > 0 || (bootstrap?.active_jobs?.length ?? 0) > 0;

  const handleDismiss = () => {
    try {
      window.localStorage.setItem(ONBOARDING_DISMISSED_KEY, "1");
    } catch {
      // Ignore storage errors
    }
    setDismissed(true);
  };

  return (
    <section
      data-testid="onboarding-wizard"
      className="rounded-2xl border border-indigo-500/30 bg-gradient-to-br from-indigo-950/60 via-slate-900/95 to-slate-900/95 p-5 shadow-md"
    >
      <div className="flex items-start justify-between gap-3">
        <div className="flex items-center gap-2.5">
          <div className="flex h-8 w-8 items-center justify-center rounded-lg bg-indigo-500/20 text-indigo-300">
            <Sparkles className="h-4 w-4" />
          </div>
          <div>
            <h2 className="text-sm font-semibold text-slate-100">Getting Started with AIDAR</h2>
            <p className="text-xs text-slate-400">
              Complete these quick steps to verify tools, pair another PC, and launch your first distributed workload.
            </p>
          </div>
        </div>
        <button
          type="button"
          aria-label="Dismiss getting started guide"
          data-testid="dismiss-onboarding-btn"
          onClick={handleDismiss}
          className="inline-flex items-center gap-1 rounded-lg px-2 py-1 text-xs text-slate-400 transition hover:bg-slate-800 hover:text-slate-200"
        >
          <X className="h-3.5 w-3.5" />
          <span>Dismiss</span>
        </button>
      </div>

      <div className="mt-4 grid gap-3 md:grid-cols-3">
        {/* Step 1: Verify Local Tools */}
        <div className="flex flex-col justify-between rounded-xl border border-slate-800 bg-slate-950/70 p-3.5">
          <div>
            <div className="flex items-center gap-2 text-xs font-semibold text-slate-200">
              {hasTools ? (
                <CheckCircle2 className="h-4 w-4 text-emerald-400" />
              ) : (
                <Circle className="h-4 w-4 text-slate-500" />
              )}
              <span>1. Verify Local Tools</span>
            </div>
            <p className="mt-1.5 text-xs text-slate-400">
              {hasTools
                ? "Blender or FFmpeg is detected and ready on this PC."
                : "Locate Blender or FFmpeg to unlock 3D rendering and video jobs."}
            </p>
          </div>
          {!hasTools && (
            <button
              type="button"
              onClick={() => void onLocateTool("blender")}
              className="mt-3 inline-flex w-fit items-center gap-1.5 rounded-lg bg-amber-500 px-3 py-1.5 text-xs font-semibold text-slate-950 hover:bg-amber-400"
            >
              <Wrench className="h-3.5 w-3.5" />
              <span>Locate Tool...</span>
            </button>
          )}
        </div>

        {/* Step 2: Connect a Second PC */}
        <div className="flex flex-col justify-between rounded-xl border border-slate-800 bg-slate-950/70 p-3.5">
          <div>
            <div className="flex items-center gap-2 text-xs font-semibold text-slate-200">
              {hasSecondPc ? (
                <CheckCircle2 className="h-4 w-4 text-emerald-400" />
              ) : (
                <Circle className="h-4 w-4 text-slate-500" />
              )}
              <span>2. Connect a Second PC (Optional)</span>
            </div>
            <p className="mt-1.5 text-xs text-slate-400">
              {hasSecondPc
                ? `${workersCount} connected worker node${workersCount === 1 ? "" : "s"} in cluster.`
                : "Share a 6-digit code or remote invite link to pool CPU, RAM & GPUs."}
            </p>
          </div>
          <button
            type="button"
            data-testid="onboarding-add-device-btn"
            onClick={onOpenAddDevice}
            className="mt-3 inline-flex w-fit items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700"
          >
            <Laptop className="h-3.5 w-3.5 text-indigo-300" />
            <span>{hasSecondPc ? "Add Another PC" : "Add+ Device"}</span>
          </button>
        </div>

        {/* Step 3: Run First Job */}
        <div className="flex flex-col justify-between rounded-xl border border-slate-800 bg-slate-950/70 p-3.5">
          <div>
            <div className="flex items-center gap-2 text-xs font-semibold text-slate-200">
              {hasRunJob ? (
                <CheckCircle2 className="h-4 w-4 text-emerald-400" />
              ) : (
                <Circle className="h-4 w-4 text-slate-500" />
              )}
              <span>3. Run Your First Job</span>
            </div>
            <p className="mt-1.5 text-xs text-slate-400">
              Pick any Blender, video, or ML workload and let AIDAR split it automatically.
            </p>
          </div>
          <button
            type="button"
            data-testid="onboarding-run-job-btn"
            onClick={onStartFirstJob}
            className="mt-3 inline-flex w-fit items-center gap-1.5 rounded-lg bg-indigo-500 px-3 py-1.5 text-xs font-semibold text-white hover:bg-indigo-400"
          >
            <PlayCircle className="h-3.5 w-3.5" />
            <span>Run First Job</span>
          </button>
        </div>
      </div>
    </section>
  );
}
