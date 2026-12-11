import {
  AlertTriangle,
  FileArchive,
  FolderSearch,
  PlusCircle,
  RefreshCw,
  SlidersHorizontal,
  Wrench,
  X,
} from "lucide-react";
import type { ActionableError, ErrorAction } from "../api/client";

export interface ActionableErrorBannerProps {
  error: ActionableError;
  onAction?: (action: ErrorAction) => void;
  onDismiss?: () => void;
}

function getActionIcon(type: ErrorAction["type"]) {
  switch (type) {
    case "PICK_EXECUTABLE":
      return <Wrench className="h-4 w-4" />;
    case "OPEN_ADD_DEVICE":
      return <PlusCircle className="h-4 w-4" />;
    case "PICK_FILE":
      return <FolderSearch className="h-4 w-4" />;
    case "ADJUST_SETTINGS":
      return <SlidersHorizontal className="h-4 w-4" />;
    case "RETRY_PAIRING":
    case "RESTART_APP":
      return <RefreshCw className="h-4 w-4" />;
    case "EXPORT_DIAGNOSTICS":
      return <FileArchive className="h-4 w-4" />;
    default:
      return null;
  }
}

export function ActionableErrorBanner({ error, onAction, onDismiss }: ActionableErrorBannerProps) {
  const showButton = error.action.type !== "NONE" && Boolean(onAction);

  return (
    <div
      role="alert"
      className="rounded-xl border border-amber-500/35 bg-amber-500/10 p-4 text-slate-100 shadow-sm"
    >
      <div className="flex items-start gap-3">
        <div className="mt-0.5 flex h-8 w-8 shrink-0 items-center justify-center rounded-lg bg-amber-500/20 text-amber-300">
          <AlertTriangle className="h-4 w-4" />
        </div>
        <div className="min-w-0 flex-1">
          <div className="flex items-center justify-between gap-2">
            <h4 className="text-sm font-semibold text-amber-200">{error.title}</h4>
            <span className="rounded bg-slate-900/70 px-2 py-0.5 font-mono text-[10px] uppercase tracking-wide text-amber-300/80">
              {error.code}
            </span>
          </div>
          <p className="mt-1 text-sm leading-relaxed text-slate-300">{error.message}</p>
          {showButton && (
            <div className="mt-3">
              <button
                type="button"
                onClick={() => onAction?.(error.action)}
                className="inline-flex items-center gap-2 rounded-lg bg-amber-500 px-3.5 py-1.5 text-xs font-semibold text-slate-950 transition hover:bg-amber-400 focus:outline-none focus:ring-2 focus:ring-amber-400/60"
              >
                {getActionIcon(error.action.type)}
                <span>{error.action.label}</span>
              </button>
            </div>
          )}
        </div>
        {onDismiss && (
          <button
            type="button"
            aria-label="Dismiss error"
            onClick={onDismiss}
            className="rounded-md p-1 text-slate-400 transition hover:bg-slate-800 hover:text-slate-200"
          >
            <X className="h-4 w-4" />
          </button>
        )}
      </div>
    </div>
  );
}
