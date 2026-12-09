import { useMemo, useState } from "react";
import { Boxes, Cpu, Film, Terminal } from "lucide-react";
import {
  AidarActionableError,
  aidarApi,
  type ActionableError,
  type ErrorAction,
  type WorkloadSchema,
} from "../api/client";
import { DynamicJobForm, type FormValues } from "../components/DynamicJobForm";
import { pickLocalPath } from "../lib/tauriBridge";

export interface WorkloadRunnerViewProps {
  catalog: WorkloadSchema[];
  onJobSubmitted: (jobId: string, workloadType: string, totalChunks: number) => void;
  onToolConfigured: () => Promise<void> | void;
  onOpenAddDevice: () => void;
}

const CATEGORY_ORDER: Array<WorkloadSchema["category"]> = ["3D & VFX", "AI & ML", "Video", "General"];

function categoryIcon(cat: WorkloadSchema["category"]) {
  switch (cat) {
    case "3D & VFX":
      return <Boxes className="h-4 w-4 text-indigo-400" />;
    case "AI & ML":
      return <Cpu className="h-4 w-4 text-emerald-400" />;
    case "Video":
      return <Film className="h-4 w-4 text-amber-400" />;
    default:
      return <Terminal className="h-4 w-4 text-slate-400" />;
  }
}

export function WorkloadRunnerView({
  catalog,
  onJobSubmitted,
  onToolConfigured,
  onOpenAddDevice,
}: WorkloadRunnerViewProps) {
  const [selectedId, setSelectedId] = useState<string>(() => catalog[0]?.id ?? "");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<ActionableError | null>(null);

  const grouped = useMemo(() => {
    const map = new Map<WorkloadSchema["category"], WorkloadSchema[]>();
    for (const cat of CATEGORY_ORDER) map.set(cat, []);
    for (const item of catalog) {
      const bucket = map.get(item.category) ?? [];
      bucket.push(item);
      map.set(item.category, bucket);
    }
    return map;
  }, [catalog]);

  const activeSchema = catalog.find((s) => s.id === selectedId) ?? catalog[0] ?? null;

  const handleSubmit = async (values: FormValues) => {
    if (!activeSchema) return;
    setSubmitting(true);
    setError(null);
    try {
      const resp = await aidarApi.submitJob({
        workload_type: activeSchema.id,
        inputs: values,
      });
      onJobSubmitted(resp.job_id, resp.workload_type, resp.chunk_count ?? 1);
    } catch (err) {
      if (err instanceof AidarActionableError) {
        setError(err.actionable);
      } else {
        setError({
          code: "INTERNAL_ENGINE_ERROR",
          title: "Job submission failed",
          message: "Could not submit job to the local AIDAR engine.",
          recoverable: true,
          action: { type: "NONE", label: "Dismiss", payload: {} },
        });
      }
    } finally {
      setSubmitting(false);
    }
  };

  const handleErrorAction = async (action: ErrorAction) => {
    if (action.type === "OPEN_ADD_DEVICE") {
      onOpenAddDevice();
      return;
    }
    if (action.type === "PICK_EXECUTABLE") {
      const toolRaw = String(action.payload?.tool ?? "blender").toLowerCase();
      const tool = toolRaw === "ffmpeg" ? "ffmpeg" : "blender";
      const picked = await pickLocalPath({
        title: `Locate ${tool} executable`,
        directory: false,
        acceptExtensions: [".exe", ".bat", ".cmd"],
      });
      if (picked) {
        try {
          await aidarApi.setToolPath({ tool, executable_path: picked });
          await onToolConfigured();
          setError(null);
        } catch (err) {
          if (err instanceof AidarActionableError) {
            setError(err.actionable);
          }
        }
      }
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold text-slate-100">Run Distributed Job</h1>
        <p className="text-sm text-slate-400">
          Choose a workload template and AIDAR handles cluster splitting automatically.
        </p>
      </div>

      {catalog.length === 0 ? (
        <div className="rounded-2xl border border-slate-800 bg-slate-900 p-8 text-center text-sm text-slate-400">
          Loading workload catalog from local engine...
        </div>
      ) : (
        <div className="grid gap-6 lg:grid-cols-12">
          {/* Category + Workload Selector */}
          <div className="space-y-5 lg:col-span-4">
            {CATEGORY_ORDER.map((cat) => {
              const items = grouped.get(cat) ?? [];
              if (items.length === 0) return null;
              return (
                <div key={cat} className="space-y-2">
                  <div className="flex items-center gap-2 px-1 text-xs font-semibold uppercase tracking-wider text-slate-400">
                    {categoryIcon(cat)}
                    <span>{cat}</span>
                  </div>
                  <div className="space-y-1.5">
                    {items.map((item) => {
                      const active = activeSchema?.id === item.id;
                      return (
                        <button
                          key={item.id}
                          type="button"
                          onClick={() => {
                            setSelectedId(item.id);
                            setError(null);
                          }}
                          className={`w-full rounded-xl border px-3.5 py-2.5 text-left transition ${
                            active
                              ? "border-indigo-500/60 bg-indigo-500/15 text-slate-100"
                              : "border-slate-800 bg-slate-900/70 text-slate-300 hover:border-slate-700 hover:bg-slate-900"
                          }`}
                        >
                          <div className="text-sm font-medium">{item.label}</div>
                          <div className="mt-0.5 line-clamp-2 text-xs text-slate-400">
                            {item.description}
                          </div>
                        </button>
                      );
                    })}
                  </div>
                </div>
              );
            })}
          </div>

          {/* Dynamic Job Form */}
          <div className="lg:col-span-8">
            {activeSchema && (
              <div className="rounded-2xl border border-slate-800 bg-slate-900/90 p-6 shadow-sm">
                <div className="mb-5 border-b border-slate-800 pb-4">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <h2 className="text-lg font-semibold text-slate-100">{activeSchema.label}</h2>
                    {activeSchema.requires_tools && activeSchema.requires_tools.length > 0 && (
                      <div className="flex gap-1.5">
                        {activeSchema.requires_tools.map((t) => (
                          <span
                            key={t}
                            className="rounded-full border border-slate-700 bg-slate-950 px-2.5 py-0.5 text-[11px] font-medium uppercase text-slate-300"
                          >
                            Requires {t}
                          </span>
                        ))}
                      </div>
                    )}
                  </div>
                  <p className="mt-1 text-sm text-slate-400">{activeSchema.description}</p>
                </div>

                <DynamicJobForm
                  schema={activeSchema}
                  submitting={submitting}
                  error={error}
                  onErrorAction={(act) => void handleErrorAction(act)}
                  onClearError={() => setError(null)}
                  onSubmit={handleSubmit}
                />
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  );
}
