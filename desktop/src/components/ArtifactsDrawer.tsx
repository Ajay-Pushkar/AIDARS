import { useEffect, useState } from "react";
import { FileBox, FolderOpen, Image as ImageIcon, X } from "lucide-react";
import { AidarActionableError, aidarApi, type ActionableError, type UIArtifactItem } from "../api/client";
import { formatBytes } from "../lib/format";
import { openFolderForPath } from "../lib/tauriBridge";
import { ActionableErrorBanner } from "./ActionableErrorBanner";

export interface ArtifactsDrawerProps {
  jobId: string | null;
  onClose: () => void;
}

export function ArtifactsDrawer({ jobId, onClose }: ArtifactsDrawerProps) {
  const [loading, setLoading] = useState(false);
  const [artifacts, setArtifacts] = useState<UIArtifactItem[]>([]);
  const [error, setError] = useState<ActionableError | null>(null);

  useEffect(() => {
    if (!jobId) return;
    let cancelled = false;
    setLoading(true);
    setError(null);
    aidarApi
      .getJobArtifacts(jobId)
      .then((res) => {
        if (!cancelled) {
          setArtifacts(res.artifacts ?? []);
        }
      })
      .catch((err) => {
        if (!cancelled) {
          if (err instanceof AidarActionableError) {
            setError(err.actionable);
          } else {
            setError({
              code: "INTERNAL_ENGINE_ERROR",
              title: "Could not load outputs",
              message: "Failed to retrieve job artifacts.",
              recoverable: true,
              action: { type: "NONE", label: "Close", payload: {} },
            });
          }
        }
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [jobId]);

  if (!jobId) return null;

  const firstLocalPath = artifacts.find((a) => Boolean(a.local_path))?.local_path ?? null;

  return (
    <div className="fixed inset-0 z-50 flex justify-end bg-slate-950/70 backdrop-blur-sm">
      <div className="flex h-full w-full max-w-xl flex-col border-l border-slate-800 bg-slate-900 shadow-2xl">
        <div className="flex items-center justify-between border-b border-slate-800 px-5 py-4">
          <div>
            <h2 className="text-base font-semibold text-slate-100">Job Outputs</h2>
            <p className="font-mono text-xs text-slate-400">{jobId}</p>
          </div>
          <div className="flex items-center gap-2">
            {firstLocalPath && (
              <button
                type="button"
                onClick={() => void openFolderForPath(firstLocalPath)}
                className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 transition hover:bg-slate-700"
              >
                <FolderOpen className="h-3.5 w-3.5 text-indigo-300" />
                <span>Open Output Folder</span>
              </button>
            )}
            <button
              type="button"
              aria-label="Close drawer"
              onClick={onClose}
              className="rounded-lg p-1.5 text-slate-400 hover:bg-slate-800 hover:text-slate-100"
            >
              <X className="h-4 w-4" />
            </button>
          </div>
        </div>

        <div className="flex-1 space-y-3 overflow-y-auto p-5">
          {error && <ActionableErrorBanner error={error} />}

          {loading ? (
            <div className="py-12 text-center text-sm text-slate-400">Loading outputs...</div>
          ) : artifacts.length === 0 ? (
            <div className="rounded-xl border border-dashed border-slate-800 p-8 text-center text-sm text-slate-400">
              No output files recorded for this job yet.
            </div>
          ) : (
            artifacts.map((art) => {
              const isImage = art.mime_type.startsWith("image/") && Boolean(art.preview_url);
              return (
                <div
                  key={art.artifact_id}
                  className="rounded-xl border border-slate-800 bg-slate-950/60 p-3.5"
                >
                  <div className="flex items-center justify-between gap-3">
                    <div className="flex min-w-0 items-center gap-2.5">
                      {isImage ? (
                        <ImageIcon className="h-4 w-4 shrink-0 text-emerald-400" />
                      ) : (
                        <FileBox className="h-4 w-4 shrink-0 text-indigo-300" />
                      )}
                      <div className="min-w-0">
                        <p className="truncate font-mono text-sm font-medium text-slate-100">{art.filename}</p>
                        <p className="text-xs text-slate-500">
                          {art.mime_type} · {formatBytes(art.size_bytes)}
                        </p>
                      </div>
                    </div>
                    {art.local_path && (
                      <button
                        type="button"
                        onClick={() => void openFolderForPath(art.local_path!)}
                        className="shrink-0 rounded-md border border-slate-800 bg-slate-900 px-2.5 py-1 text-xs text-slate-300 hover:bg-slate-800"
                      >
                        Show File
                      </button>
                    )}
                  </div>
                  {isImage && art.preview_url && (
                    <div className="mt-3 overflow-hidden rounded-lg border border-slate-800 bg-slate-900">
                      <img
                        src={art.preview_url}
                        alt={art.filename}
                        loading="lazy"
                        className="max-h-48 w-full object-contain"
                      />
                    </div>
                  )}
                </div>
              );
            })
          )}
        </div>
      </div>
    </div>
  );
}
