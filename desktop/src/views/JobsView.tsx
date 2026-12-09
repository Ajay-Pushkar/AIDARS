import { useState } from "react";
import { FolderOutput, ShieldAlert, XCircle } from "lucide-react";
import { AidarActionableError, aidarApi, type ActionableError, type JobSummary } from "../api/client";
import { ActionableErrorBanner } from "../components/ActionableErrorBanner";
import { ArtifactsDrawer } from "../components/ArtifactsDrawer";
import { formatTimeAgo } from "../lib/format";

export interface LiveJobItem extends JobSummary {
  percent?: number;
  stage?: string;
  rescued?: boolean;
  workload_type?: string;
}

export interface JobsViewProps {
  jobs: LiveJobItem[];
  onRefresh: () => Promise<void> | void;
}

function jobBadgeClass(state: string): string {
  const s = state.toLowerCase();
  if (s === "completed") return "border-emerald-500/30 bg-emerald-500/15 text-emerald-300";
  if (s === "running" || s === "submitted" || s === "queued") {
    return "border-indigo-500/30 bg-indigo-500/15 text-indigo-300";
  }
  if (s === "partially_completed") return "border-amber-500/30 bg-amber-500/15 text-amber-300";
  return "border-rose-500/30 bg-rose-500/15 text-rose-300";
}

export function JobsView({ jobs, onRefresh }: JobsViewProps) {
  const [selectedArtifactsJobId, setSelectedArtifactsJobId] = useState<string | null>(null);
  const [cancellingId, setCancellingId] = useState<string | null>(null);
  const [error, setError] = useState<ActionableError | null>(null);

  const handleCancel = async (jobId: string) => {
    setCancellingId(jobId);
    setError(null);
    try {
      await aidarApi.cancelJob(jobId);
      await onRefresh();
    } catch (err) {
      if (err instanceof AidarActionableError) {
        setError(err.actionable);
      }
    } finally {
      setCancellingId(null);
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold text-slate-100">Jobs & Outputs</h1>
        <p className="text-sm text-slate-400">
          Real-time execution progress streamed over WebSockets with chronological output inspection.
        </p>
      </div>

      {error && <ActionableErrorBanner error={error} onDismiss={() => setError(null)} />}

      {jobs.length === 0 ? (
        <div className="rounded-2xl border border-dashed border-slate-800 bg-slate-900/50 p-12 text-center text-sm text-slate-400">
          No jobs have been submitted in this session yet. Open <strong className="text-slate-200">Run Job</strong> to launch one.
        </div>
      ) : (
        <div className="space-y-3">
          {jobs.map((job) => {
            const stateLower = job.state.toLowerCase();
            const isActive =
              stateLower === "submitted" || stateLower === "queued" || stateLower === "running";
            const pct =
              typeof job.percent === "number"
                ? job.percent
                : job.total_chunks > 0
                  ? Math.round((job.completed_chunks / job.total_chunks) * 100)
                  : stateLower === "completed"
                    ? 100
                    : 0;

            return (
              <div
                key={job.job_id}
                className="rounded-2xl border border-slate-800 bg-slate-900/90 p-5 shadow-sm"
              >
                <div className="flex flex-wrap items-center justify-between gap-3">
                  <div>
                    <div className="flex flex-wrap items-center gap-2">
                      <span className="font-mono text-sm font-semibold text-slate-100">{job.job_id}</span>
                      <span
                        className={`rounded-full border px-2.5 py-0.5 text-[11px] font-medium capitalize ${jobBadgeClass(
                          job.state
                        )}`}
                      >
                        {job.stage || job.state}
                      </span>
                      {job.rescued && (
                        <span className="inline-flex items-center gap-1 rounded-full border border-amber-500/35 bg-amber-500/15 px-2.5 py-0.5 text-[11px] font-medium text-amber-300">
                          <ShieldAlert className="h-3 w-3" />
                          <span>Chunk Rescued</span>
                        </span>
                      )}
                    </div>
                    <p className="mt-1 text-xs text-slate-400">
                      Chunks: {job.completed_chunks} / {job.total_chunks} · Started {formatTimeAgo(job.created_at)}
                    </p>
                  </div>

                  <div className="flex items-center gap-2">
                    {isActive && (
                      <button
                        type="button"
                        disabled={cancellingId === job.job_id}
                        onClick={() => void handleCancel(job.job_id)}
                        className="inline-flex items-center gap-1.5 rounded-lg border border-rose-500/40 bg-rose-500/10 px-3 py-1.5 text-xs font-medium text-rose-300 transition hover:bg-rose-500/20 disabled:opacity-50"
                      >
                        <XCircle className="h-3.5 w-3.5" />
                        <span>{cancellingId === job.job_id ? "Cancelling..." : "Cancel Job"}</span>
                      </button>
                    )}
                    <button
                      type="button"
                      onClick={() => setSelectedArtifactsJobId(job.job_id)}
                      className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 transition hover:bg-slate-700"
                    >
                      <FolderOutput className="h-3.5 w-3.5 text-indigo-300" />
                      <span>View Outputs</span>
                    </button>
                  </div>
                </div>

                <div className="mt-4">
                  <div className="mb-1 flex justify-between text-xs text-slate-400">
                    <span>{job.workload_type || "Distributed Workload"}</span>
                    <span className="font-mono">{pct.toFixed(0)}%</span>
                  </div>
                  <div className="h-2 overflow-hidden rounded-full bg-slate-800">
                    <div
                      className={`h-full rounded-full transition-all ${
                        stateLower === "failed" || stateLower === "cancelled"
                          ? "bg-rose-500"
                          : stateLower === "completed"
                            ? "bg-emerald-400"
                            : "bg-indigo-500"
                      }`}
                      style={{ width: `${Math.min(100, Math.max(0, pct))}%` }}
                    />
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      )}

      <ArtifactsDrawer
        jobId={selectedArtifactsJobId}
        onClose={() => setSelectedArtifactsJobId(null)}
      />
    </div>
  );
}
