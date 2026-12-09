import { useCallback, useEffect, useState } from "react";
import { Check, Copy, Laptop, Link2, RefreshCw, X } from "lucide-react";
import {
  AidarActionableError,
  aidarApi,
  type ActionableError,
  type PairingRedeemResult,
  type PairingSession,
  type UIPairRequest,
  type UIPairResponse,
} from "../api/client";
import { formatCountdown } from "../lib/format";
import { ActionableErrorBanner } from "./ActionableErrorBanner";

export interface AddDeviceModalProps {
  open: boolean;
  onClose: () => void;
  onPaired?: () => void;
  pairNodeFn?: (payload: UIPairRequest) => Promise<UIPairResponse>;
}

export function AddDeviceModal({
  open,
  onClose,
  onPaired,
  pairNodeFn = aidarApi.pairNode,
}: AddDeviceModalProps) {
  const [tab, setTab] = useState<"host" | "worker">("host");
  const [session, setSession] = useState<PairingSession | null>(null);
  const [loadingCode, setLoadingCode] = useState(false);
  const [copied, setCopied] = useState(false);
  const [nowSeconds, setNowSeconds] = useState(() => Date.now() / 1000);

  const [joinCode, setJoinCode] = useState("");
  const [hostUrl, setHostUrl] = useState("");
  const [joining, setJoining] = useState(false);
  const [redeemed, setRedeemed] = useState<PairingRedeemResult | null>(null);
  const [error, setError] = useState<ActionableError | null>(null);

  const generateHostCode = useCallback(async () => {
    setLoadingCode(true);
    setError(null);
    setCopied(false);
    try {
      const resp = await pairNodeFn({
        action: "create_code",
        ttl_seconds: 300,
        transport_mode: "lan",
      });
      setSession(resp.session ?? null);
    } catch (err) {
      if (err instanceof AidarActionableError) {
        setError(err.actionable);
      } else {
        setError({
          code: "INTERNAL_ENGINE_ERROR",
          title: "Could not create pairing code",
          message: "Unable to generate a pairing code right now.",
          recoverable: true,
          action: { type: "RETRY_PAIRING", label: "Try Again", payload: {} },
        });
      }
    } finally {
      setLoadingCode(false);
    }
  }, [pairNodeFn]);

  useEffect(() => {
    if (!open) return;
    if (tab === "host" && !session) {
      void generateHostCode();
    }
  }, [open, tab, session, generateHostCode]);

  useEffect(() => {
    if (!open || !session) return;
    const timer = window.setInterval(() => {
      setNowSeconds(Date.now() / 1000);
    }, 1000);
    return () => window.clearInterval(timer);
  }, [open, session]);

  if (!open) return null;

  const handleCopyCode = async () => {
    if (!session?.code) return;
    try {
      await navigator.clipboard.writeText(session.code);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 2000);
    } catch {
      // Clipboard may be unavailable in headless environments
    }
  };

  const handleJoinSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setJoining(true);
    setError(null);
    setRedeemed(null);
    try {
      const resp = await pairNodeFn({
        action: "join_code",
        code: joinCode.trim(),
        host_url: hostUrl.trim() || undefined,
        transport_mode: "lan",
        ttl_seconds: 300,
        worker_info: { platform: "desktop" },
      });
      setRedeemed(resp.redeemed ?? null);
      onPaired?.();
    } catch (err) {
      if (err instanceof AidarActionableError) {
        setError(err.actionable);
      } else {
        setError({
          code: "PAIRING_CODE_INVALID",
          title: "Pairing failed",
          message: "Could not join the cluster with that pairing code.",
          recoverable: true,
          action: { type: "RETRY_PAIRING", label: "Check Code", payload: {} },
        });
      }
    } finally {
      setJoining(false);
    }
  };

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-slate-950/75 p-4 backdrop-blur-sm"
      role="dialog"
      aria-modal="true"
      aria-label="Add or Join Device"
    >
      <div className="w-full max-w-lg rounded-2xl border border-slate-800 bg-slate-900 shadow-2xl">
        <div className="flex items-center justify-between border-b border-slate-800 px-5 py-4">
          <div className="flex items-center gap-2.5">
            <Laptop className="h-5 w-5 text-indigo-400" />
            <h2 className="text-base font-semibold text-slate-100">Pair Cluster Device</h2>
          </div>
          <button
            type="button"
            aria-label="Close modal"
            onClick={onClose}
            className="rounded-lg p-1.5 text-slate-400 transition hover:bg-slate-800 hover:text-slate-100"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="flex border-b border-slate-800 px-5 pt-3">
          <button
            type="button"
            onClick={() => {
              setTab("host");
              setError(null);
            }}
            className={`mr-4 border-b-2 pb-2.5 text-sm font-medium transition ${
              tab === "host"
                ? "border-indigo-400 text-indigo-300"
                : "border-transparent text-slate-400 hover:text-slate-200"
            }`}
          >
            Add a PC (Host)
          </button>
          <button
            type="button"
            onClick={() => {
              setTab("worker");
              setError(null);
            }}
            className={`border-b-2 pb-2.5 text-sm font-medium transition ${
              tab === "worker"
                ? "border-indigo-400 text-indigo-300"
                : "border-transparent text-slate-400 hover:text-slate-200"
            }`}
          >
            Join a Cluster (Worker)
          </button>
        </div>

        <div className="space-y-4 p-5">
          {error && (
            <ActionableErrorBanner
              error={error}
              onAction={() => {
                if (tab === "host") void generateHostCode();
                else setError(null);
              }}
              onDismiss={() => setError(null)}
            />
          )}

          {tab === "host" ? (
            <div className="space-y-4">
              <p className="text-sm text-slate-300">
                Enter this 6-digit pairing code on another PC running AIDAR on your network to connect it automatically.
              </p>

              <div className="flex flex-col items-center rounded-xl border border-slate-800 bg-slate-950/70 px-6 py-6">
                {loadingCode ? (
                  <span className="text-sm text-slate-400">Generating pairing code...</span>
                ) : session ? (
                  <>
                    <div
                      data-testid="pairing-code-display"
                      className="flex items-center gap-2 font-mono text-3xl font-bold tracking-[0.25em] text-emerald-300"
                    >
                      {session.code}
                    </div>
                    <div className="mt-3 flex items-center gap-3 text-xs text-slate-400">
                      <span>Expires in {formatCountdown(session.expires_at, nowSeconds)}</span>
                      <button
                        type="button"
                        onClick={handleCopyCode}
                        className="inline-flex items-center gap-1.5 rounded-md border border-slate-700 bg-slate-800 px-2.5 py-1 text-xs font-medium text-slate-200 transition hover:bg-slate-700"
                      >
                        {copied ? <Check className="h-3.5 w-3.5 text-emerald-400" /> : <Copy className="h-3.5 w-3.5" />}
                        <span>{copied ? "Copied" : "Copy Code"}</span>
                      </button>
                      <button
                        type="button"
                        onClick={() => void generateHostCode()}
                        className="inline-flex items-center gap-1 rounded-md border border-slate-700 bg-slate-800 px-2.5 py-1 text-xs font-medium text-slate-200 transition hover:bg-slate-700"
                      >
                        <RefreshCw className="h-3 w-3" />
                        <span>New Code</span>
                      </button>
                    </div>
                    {session.host_endpoints && session.host_endpoints.length > 0 && (
                      <p className="mt-3 text-xs text-slate-500">
                        Host address: <span className="font-mono text-slate-300">{session.host_endpoints[0]}</span>
                      </p>
                    )}
                  </>
                ) : null}
              </div>
            </div>
          ) : (
            <form onSubmit={handleJoinSubmit} className="space-y-4">
              <div>
                <label htmlFor="join-code-input" className="block text-xs font-medium text-slate-300">
                  6-Digit Pairing Code
                </label>
                <input
                  id="join-code-input"
                  type="text"
                  inputMode="numeric"
                  maxLength={6}
                  required
                  placeholder="042819"
                  value={joinCode}
                  onChange={(e) => setJoinCode(e.target.value.replace(/\D/g, "").slice(0, 6))}
                  className="mt-1.5 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-lg tracking-widest text-slate-100 placeholder-slate-600 focus:border-indigo-500 focus:outline-none"
                />
              </div>

              <div>
                <label htmlFor="join-host-url" className="block text-xs font-medium text-slate-300">
                  Host Address (Optional)
                </label>
                <input
                  id="join-host-url"
                  type="url"
                  placeholder="http://host-address:port"
                  value={hostUrl}
                  onChange={(e) => setHostUrl(e.target.value)}
                  className="mt-1.5 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 placeholder-slate-600 focus:border-indigo-500 focus:outline-none"
                />
              </div>

              {redeemed && (
                <div className="rounded-lg border border-emerald-500/30 bg-emerald-500/10 p-3 text-sm text-emerald-200">
                  <div className="flex items-center gap-2 font-medium">
                    <Link2 className="h-4 w-4" />
                    <span>Paired with {redeemed.coordinator_url}</span>
                  </div>
                </div>
              )}

              <div className="flex justify-end gap-2 pt-1">
                <button
                  type="button"
                  onClick={onClose}
                  className="rounded-lg border border-slate-700 px-4 py-2 text-sm text-slate-300 hover:bg-slate-800"
                >
                  Close
                </button>
                <button
                  type="submit"
                  disabled={joining || joinCode.length !== 6}
                  className="rounded-lg bg-indigo-500 px-4 py-2 text-sm font-semibold text-white transition hover:bg-indigo-400 disabled:cursor-not-allowed disabled:opacity-50"
                >
                  {joining ? "Joining..." : "Join Cluster"}
                </button>
              </div>
            </form>
          )}
        </div>
      </div>
    </div>
  );
}
