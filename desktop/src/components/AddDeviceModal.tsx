import { useCallback, useEffect, useState } from "react";
import { Check, Copy, Globe, Laptop, Link2, RefreshCw, Wifi, X } from "lucide-react";
import {
  AidarActionableError,
  aidarApi,
  connectMeshInvite,
  createMeshInvite,
  type ActionableError,
  type MeshConnectResponse,
  type MeshInviteResponse,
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
  relayUrl?: string | null;
  pairNodeFn?: (payload: UIPairRequest) => Promise<UIPairResponse>;
  createMeshInviteFn?: (
    code: string,
    targetPort: number,
    relayUrl?: string | null
  ) => Promise<MeshInviteResponse | null>;
  connectMeshInviteFn?: (ticket: string) => Promise<MeshConnectResponse>;
  defaultHostPort?: number;
}

function extractPortFromEndpoints(endpoints: string[] | undefined, fallbackPort: number): number {
  if (!endpoints || endpoints.length === 0) return fallbackPort;
  for (const raw of endpoints) {
    try {
      const parsed = new URL(raw);
      if (parsed.port) {
        const portNum = Number(parsed.port);
        if (Number.isInteger(portNum) && portNum > 0 && portNum <= 65535) {
          return portNum;
        }
      }
    } catch {
      // Ignore malformed endpoint URLs
    }
  }
  return fallbackPort;
}

export function AddDeviceModal({
  open,
  onClose,
  onPaired,
  relayUrl = null,
  pairNodeFn = aidarApi.pairNode,
  createMeshInviteFn = createMeshInvite,
  connectMeshInviteFn = connectMeshInvite,
  defaultHostPort = 8000,
}: AddDeviceModalProps) {
  const [tab, setTab] = useState<"host" | "worker">("host");
  const [session, setSession] = useState<PairingSession | null>(null);
  const [meshInvite, setMeshInvite] = useState<MeshInviteResponse | null>(null);
  const [loadingCode, setLoadingCode] = useState(false);
  const [copied, setCopied] = useState(false);
  const [copiedLink, setCopiedLink] = useState(false);
  const [nowSeconds, setNowSeconds] = useState(() => Date.now() / 1000);

  const [joinInput, setJoinInput] = useState("");
  const [hostUrl, setHostUrl] = useState("");
  const [joining, setJoining] = useState(false);
  const [redeemed, setRedeemed] = useState<PairingRedeemResult | null>(null);
  const [connectedTransport, setConnectedTransport] = useState<string | null>(null);
  const [error, setError] = useState<ActionableError | null>(null);

  const trimmedJoin = joinInput.trim();
  const isRemoteInvite = trimmedJoin.toLowerCase().startsWith("aidar://pair/");
  const normalizedJoinCode = isRemoteInvite ? trimmedJoin : trimmedJoin.replace(/[\s-]+/g, "");
  const isSixDigitCode = !isRemoteInvite && /^\d{6}$/.test(normalizedJoinCode);

  const generateHostCode = useCallback(async () => {
    setLoadingCode(true);
    setError(null);
    setCopied(false);
    setCopiedLink(false);
    setMeshInvite(null);
    try {
      const resp = await pairNodeFn({
        action: "create_code",
        ttl_seconds: 300,
        transport_mode: "lan",
      });
      const created = resp.session ?? null;
      setSession(created);

      if (created?.code) {
        try {
          const targetPort = extractPortFromEndpoints(created.host_endpoints, defaultHostPort);
          const invite = await createMeshInviteFn(created.code, targetPort, relayUrl);
          if (invite && invite.invite_ticket) {
            setMeshInvite(invite);
          }
        } catch {
          // LAN pairing remains available even if remote mesh endpoint is unavailable
          setMeshInvite(null);
        }
      }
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
  }, [pairNodeFn, createMeshInviteFn, defaultHostPort, relayUrl]);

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

  const handleCopyInviteLink = async () => {
    if (!meshInvite?.invite_ticket) return;
    try {
      await navigator.clipboard.writeText(meshInvite.invite_ticket);
      setCopiedLink(true);
      window.setTimeout(() => setCopiedLink(false), 2000);
    } catch {
      // Clipboard may be unavailable in headless environments
    }
  };

  const handleJoinSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setJoining(true);
    setError(null);
    setRedeemed(null);
    setConnectedTransport(null);

    try {
      if (isRemoteInvite) {
        const res = await connectMeshInviteFn(trimmedJoin);
        const resp = await pairNodeFn({
          action: "join_code",
          code: res.pairing_code,
          host_url: res.local_proxy_url,
          transport_mode: res.transport_mode === "lan" ? "lan" : "mesh",
          ttl_seconds: 300,
          worker_info: {
            platform: "desktop",
            peer_node_id: res.peer_node_id,
            tunnel_transport: res.transport_mode,
          },
        });
        setRedeemed(resp.redeemed ?? null);
        setConnectedTransport(res.transport_mode);
        onPaired?.();
      } else {
        const resp = await pairNodeFn({
          action: "join_code",
          code: normalizedJoinCode,
          host_url: hostUrl.trim() || undefined,
          transport_mode: "lan",
          ttl_seconds: 300,
          worker_info: { platform: "desktop" },
        });
        setRedeemed(resp.redeemed ?? null);
        setConnectedTransport("lan");
        onPaired?.();
      }
    } catch (err) {
      if (err instanceof AidarActionableError) {
        setError(err.actionable);
      } else {
        const underlying =
          typeof err === "string"
            ? err.trim()
            : err instanceof Error
              ? err.message.trim()
              : String(err ?? "").trim();
        if (isRemoteInvite) {
          setError({
            code: "HOST_UNREACHABLE",
            title: "Couldn't reach host PC via remote invite",
            message:
              underlying ||
              "Make sure AIDAR is open on the host PC and double-check the invite link.",
            recoverable: true,
            action: { type: "RETRY_PAIRING", label: "Try Again", payload: {} },
          });
        } else {
          setError({
            code: "PAIRING_CODE_INVALID",
            title: "Pairing failed",
            message:
              underlying ||
              "Could not join the cluster with that pairing code or invite link.",
            recoverable: true,
            action: { type: "RETRY_PAIRING", label: "Check Code", payload: {} },
          });
        }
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
              <div className="flex items-center justify-between gap-2">
                <p className="text-sm text-slate-300">
                  Share the 6-digit code on your local LAN, or copy the remote invite link to connect over the internet.
                </p>
                <span
                  data-testid="host-transport-pill"
                  className={`inline-flex shrink-0 items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-[11px] font-medium ${
                    meshInvite
                      ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-300"
                      : "border-slate-700 bg-slate-800 text-slate-300"
                  }`}
                >
                  {meshInvite ? <Globe className="h-3 w-3" /> : <Wifi className="h-3 w-3" />}
                  <span>{meshInvite ? "Remote Mesh Ready" : "LAN Only"}</span>
                </span>
              </div>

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
                    <div className="mt-3 flex flex-wrap items-center justify-center gap-2 text-xs text-slate-400">
                      <span>Expires in {formatCountdown(session.expires_at, nowSeconds)}</span>
                      {meshInvite && (
                        <button
                          type="button"
                          data-testid="copy-remote-invite-btn"
                          onClick={handleCopyInviteLink}
                          className="inline-flex items-center gap-1.5 rounded-md bg-indigo-500 px-3 py-1.5 text-xs font-semibold text-white shadow-sm transition hover:bg-indigo-400"
                        >
                          {copiedLink ? (
                            <Check className="h-3.5 w-3.5 text-emerald-200" />
                          ) : (
                            <Globe className="h-3.5 w-3.5" />
                          )}
                          <span>
                            {copiedLink
                              ? "Copied Invite Link!"
                              : "Copy Remote Invite Link (Instant Pair)"}
                          </span>
                        </button>
                      )}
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
                    {meshInvite && (
                      <p
                        data-testid="remote-invite-preview"
                        className="mt-3 w-full truncate rounded-lg border border-slate-800 bg-slate-900/70 px-3 py-1.5 font-mono text-[11px] text-slate-400"
                      >
                        {meshInvite.invite_ticket}
                      </p>
                    )}
                    {session.host_endpoints && session.host_endpoints.length > 0 && (
                      <p className="mt-2 text-xs text-slate-500">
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
                  6-Digit Pairing Code or Remote Invite Link
                </label>
                <input
                  id="join-code-input"
                  type="text"
                  required
                  placeholder="042819 or aidar://pair/..."
                  value={joinInput}
                  onChange={(e) => setJoinInput(e.target.value)}
                  className="mt-1.5 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-sm text-slate-100 placeholder-slate-600 focus:border-indigo-500 focus:outline-none"
                />
                <p className="mt-1 text-[11px] text-slate-400">
                  {isRemoteInvite
                    ? "Remote invite detected — AIDAR will automatically establish an encrypted tunnel with no IP entry required."
                    : "Enter the 6-digit LAN code or paste an aidar://pair/... link from any remote host."}
                </p>
              </div>

              {!isRemoteInvite && (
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
              )}

              {redeemed && (
                <div className="rounded-lg border border-emerald-500/30 bg-emerald-500/10 p-3 text-sm text-emerald-200">
                  <div className="flex items-center justify-between gap-2 font-medium">
                    <div className="flex items-center gap-2">
                      <Link2 className="h-4 w-4" />
                      <span>Paired with {redeemed.coordinator_url}</span>
                    </div>
                    {connectedTransport && (
                      <span className="rounded-full bg-emerald-500/20 px-2 py-0.5 text-[11px] uppercase tracking-wide text-emerald-200">
                        {connectedTransport}
                      </span>
                    )}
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
                  disabled={joining || (!isRemoteInvite && !isSixDigitCode)}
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
