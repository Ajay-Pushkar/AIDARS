import { useEffect, useState } from "react";
import { ChevronDown, ChevronRight, FolderOpen, Play } from "lucide-react";
import type { ActionableError, ErrorAction, FieldSchema, WorkloadSchema } from "../api/client";
import { pickLocalPath } from "../lib/tauriBridge";
import { ActionableErrorBanner } from "./ActionableErrorBanner";

export type FormValues = Record<string, string | number | boolean>;

export interface DynamicJobFormProps {
  schema: WorkloadSchema;
  submitting?: boolean;
  error?: ActionableError | null;
  onErrorAction?: (action: ErrorAction) => void;
  onClearError?: () => void;
  onSubmit: (values: FormValues) => Promise<void> | void;
  pickPathFn?: (opts: { title?: string; directory?: boolean; acceptExtensions?: string[] | null }) => Promise<string | null>;
}

function buildDefaults(schema: WorkloadSchema): FormValues {
  const initial: FormValues = {};
  for (const field of schema.fields ?? []) {
    if (field.default !== null && field.default !== undefined) {
      initial[field.key] = field.default;
    } else if (field.type === "boolean") {
      initial[field.key] = false;
    } else if (field.type === "number") {
      initial[field.key] = field.min ?? 1;
    } else if (field.type === "select" && field.options && field.options.length > 0) {
      initial[field.key] = field.options[0].value;
    } else {
      initial[field.key] = "";
    }
  }
  return initial;
}

export function DynamicJobForm({
  schema,
  submitting = false,
  error = null,
  onErrorAction,
  onClearError,
  onSubmit,
  pickPathFn = pickLocalPath,
}: DynamicJobFormProps) {
  const [values, setValues] = useState<FormValues>(() => buildDefaults(schema));
  const [advancedOpen, setAdvancedOpen] = useState(false);

  useEffect(() => {
    setValues(buildDefaults(schema));
    setAdvancedOpen(false);
  }, [schema]);

  const fields = schema.fields ?? [];
  const basicFields = fields.filter((f) => !f.advanced);
  const advancedFields = fields.filter((f) => f.advanced);

  const setFieldValue = (key: string, nextVal: string | number | boolean) => {
    setValues((prev) => ({ ...prev, [key]: nextVal }));
  };

  const handleBrowse = async (field: FieldSchema) => {
    const picked = await pickPathFn({
      title: field.label,
      directory: field.type === "directory",
      acceptExtensions: field.accept ?? undefined,
    });
    if (picked) {
      setFieldValue(field.key, picked);
    }
  };

  const handleFormSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    await onSubmit(values);
  };

  const renderField = (field: FieldSchema) => {
    const val = values[field.key];
    const inputId = `field-${schema.id}-${field.key}`;

    if (field.type === "file" || field.type === "directory") {
      return (
        <div key={field.key} className="space-y-1.5">
          <label htmlFor={inputId} className="flex items-center justify-between text-xs font-medium text-slate-300">
            <span>
              {field.label}
              {field.required && <span className="ml-1 text-rose-400">*</span>}
            </span>
            {field.accept && field.accept.length > 0 && (
              <span className="font-mono text-[11px] text-slate-500">{field.accept.join(", ")}</span>
            )}
          </label>
          <div className="flex gap-2">
            <input
              id={inputId}
              type="text"
              required={Boolean(field.required)}
              value={String(val ?? "")}
              placeholder={field.type === "directory" ? "Select folder..." : "Select file..."}
              onChange={(e) => setFieldValue(field.key, e.target.value)}
              className="flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 placeholder-slate-600 focus:border-indigo-500 focus:outline-none"
            />
            <button
              type="button"
              onClick={() => void handleBrowse(field)}
              className="inline-flex shrink-0 items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-2 text-xs font-medium text-slate-200 transition hover:bg-slate-700"
            >
              <FolderOpen className="h-4 w-4 text-indigo-300" />
              <span>Browse</span>
            </button>
          </div>
          {field.help_text && <p className="text-xs text-slate-500">{field.help_text}</p>}
        </div>
      );
    }

    if (field.type === "select") {
      return (
        <div key={field.key} className="space-y-1.5">
          <label htmlFor={inputId} className="block text-xs font-medium text-slate-300">
            {field.label}
            {field.required && <span className="ml-1 text-rose-400">*</span>}
          </label>
          <select
            id={inputId}
            value={String(val ?? "")}
            onChange={(e) => setFieldValue(field.key, e.target.value)}
            className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 focus:border-indigo-500 focus:outline-none"
          >
            {(field.options ?? []).map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))}
          </select>
          {field.help_text && <p className="text-xs text-slate-500">{field.help_text}</p>}
        </div>
      );
    }

    if (field.type === "number") {
      return (
        <div key={field.key} className="space-y-1.5">
          <label htmlFor={inputId} className="block text-xs font-medium text-slate-300">
            {field.label}
            {field.required && <span className="ml-1 text-rose-400">*</span>}
          </label>
          <input
            id={inputId}
            type="number"
            required={Boolean(field.required)}
            min={field.min ?? undefined}
            max={field.max ?? undefined}
            step={field.step ?? "any"}
            value={typeof val === "number" ? val : Number(val ?? 0)}
            onChange={(e) => {
              const parsed = e.target.value === "" ? 0 : Number(e.target.value);
              setFieldValue(field.key, Number.isNaN(parsed) ? 0 : parsed);
            }}
            className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 focus:border-indigo-500 focus:outline-none"
          />
          {field.help_text && <p className="text-xs text-slate-500">{field.help_text}</p>}
        </div>
      );
    }

    if (field.type === "boolean") {
      const checked = Boolean(val);
      return (
        <div
          key={field.key}
          className="flex items-center justify-between rounded-lg border border-slate-800 bg-slate-950/60 px-3.5 py-2.5"
        >
          <div className="pr-3">
            <label htmlFor={inputId} className="block text-sm font-medium text-slate-200">
              {field.label}
            </label>
            {field.help_text && <p className="text-xs text-slate-500">{field.help_text}</p>}
          </div>
          <button
            id={inputId}
            type="button"
            role="switch"
            aria-checked={checked}
            onClick={() => setFieldValue(field.key, !checked)}
            className={`relative inline-flex h-6 w-11 shrink-0 cursor-pointer rounded-full border-2 border-transparent transition-colors ${
              checked ? "bg-indigo-500" : "bg-slate-700"
            }`}
          >
            <span
              className={`pointer-events-none inline-block h-5 w-5 transform rounded-full bg-white shadow transition ${
                checked ? "translate-x-5" : "translate-x-0"
              }`}
            />
          </button>
        </div>
      );
    }

    return (
      <div key={field.key} className="space-y-1.5">
        <label htmlFor={inputId} className="block text-xs font-medium text-slate-300">
          {field.label}
          {field.required && <span className="ml-1 text-rose-400">*</span>}
        </label>
        <input
          id={inputId}
          type="text"
          required={Boolean(field.required)}
          value={String(val ?? "")}
          onChange={(e) => setFieldValue(field.key, e.target.value)}
          className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 placeholder-slate-600 focus:border-indigo-500 focus:outline-none"
        />
        {field.help_text && <p className="text-xs text-slate-500">{field.help_text}</p>}
      </div>
    );
  };

  return (
    <form onSubmit={handleFormSubmit} className="space-y-5">
      {error && (
        <ActionableErrorBanner
          error={error}
          onAction={onErrorAction}
          onDismiss={onClearError}
        />
      )}

      <div className="space-y-4">{basicFields.map(renderField)}</div>

      {advancedFields.length > 0 && (
        <div className="rounded-xl border border-slate-800 bg-slate-950/40">
          <button
            type="button"
            aria-expanded={advancedOpen}
            onClick={() => setAdvancedOpen((prev) => !prev)}
            className="flex w-full items-center justify-between px-4 py-3 text-left text-xs font-semibold uppercase tracking-wider text-slate-400 hover:text-slate-200"
          >
            <span>Advanced Settings ({advancedFields.length})</span>
            {advancedOpen ? <ChevronDown className="h-4 w-4" /> : <ChevronRight className="h-4 w-4" />}
          </button>
          {advancedOpen && <div className="space-y-4 border-t border-slate-800 p-4">{advancedFields.map(renderField)}</div>}
        </div>
      )}

      <div className="flex items-center justify-end pt-2">
        <button
          type="submit"
          disabled={submitting}
          className="inline-flex items-center gap-2 rounded-xl bg-indigo-500 px-5 py-2.5 text-sm font-semibold text-white shadow-sm transition hover:bg-indigo-400 disabled:cursor-not-allowed disabled:opacity-50"
        >
          <Play className="h-4 w-4" />
          <span>{submitting ? "Submitting Job..." : "Start Job"}</span>
        </button>
      </div>
    </form>
  );
}
