import { invoke } from "@tauri-apps/api/core";
import type { components } from "./schema";

export type ActionableError = components["schemas"]["ActionableError"];
export type ErrorAction = components["schemas"]["ErrorAction"];
export type BootstrapResponse = components["schemas"]["BootstrapResponse"];
export type DetectedToolInfo = components["schemas"]["DetectedToolInfo"];
export type HostHardwareSummary = components["schemas"]["HostHardwareSummary"];
export type WorkerNodeSummary = components["schemas"]["WorkerNodeSummary"];
export type JobSummary = components["schemas"]["JobSummary"];
export type WorkloadSchema = components["schemas"]["WorkloadSchema"];
export type FieldSchema = components["schemas"]["FieldSchema"];
export type SelectOption = components["schemas"]["SelectOption"];
export type UIJobSubmitRequest = components["schemas"]["UIJobSubmitRequest"];
export type UIJobSubmitResponse = components["schemas"]["UIJobSubmitResponse"];
export type UIJobCancelResponse = components["schemas"]["UIJobCancelResponse"];
export type UIArtifactItem = components["schemas"]["UIArtifactItem"];
export type UIJobArtifactsResponse = components["schemas"]["UIJobArtifactsResponse"];
export type UIPairRequest = components["schemas"]["UIPairRequest"];
export type UIPairResponse = components["schemas"]["UIPairResponse"];
export type PairingSession = components["schemas"]["PairingSession"];
export type PairingRedeemResult = components["schemas"]["PairingRedeemResult"];
export type ToolSettingUpdateRequest = components["schemas"]["ToolSettingUpdateRequest"];
export type WorkerGuardrails = components["schemas"]["WorkerGuardrails"];
export type GuardrailsStateResponse = components["schemas"]["GuardrailsStateResponse"];
export type TransferProgressSnapshot = components["schemas"]["TransferProgressSnapshot"];
export type DiagnosticExportRequest = components["schemas"]["DiagnosticExportRequest"];
export type DiagnosticExportResponse = components["schemas"]["DiagnosticExportResponse"];
export type RelaySettingResponse = components["schemas"]["RelaySettingResponse"];
export type RelaySettingUpdateRequest = components["schemas"]["RelaySettingUpdateRequest"];
export type UIShutdownResponse = components["schemas"]["UIShutdownResponse"];
export type UIEvent = components["schemas"]["UIEvent"];

export interface MeshStatus {
  enabled: boolean;
  node_id: string | null;
  relay_connected: boolean;
  relay_url?: string | null;
  active_tunnels: number;
  transport_mode: "direct" | "relay" | "lan";
}

export interface AppUpdateCheckResult {
  configured: boolean;
  update_available: boolean;
  version: string | null;
  message: string;
}

export interface MeshInviteResponse {
  invite_ticket: string;
  short_code: string;
  node_id: string;
  relay_url: string | null;
}

export interface MeshConnectResponse {
  local_proxy_url: string;
  peer_node_id: string;
  pairing_code: string;
  transport_mode: "direct" | "relay" | "lan";
}

export interface MeshDisconnectResponse {
  disconnected: boolean;
}

export interface SidecarConnection {
  base_url: string;
  ws_url: string;
  token: string;
}

export class AidarActionableError extends Error {
  public readonly actionable: ActionableError;
  public readonly status: number;

  constructor(actionable: ActionableError, status = 500) {
    super(actionable.message);
    this.name = "AidarActionableError";
    this.actionable = actionable;
    this.status = status;
  }
}

export function isTauriRuntime(): boolean {
  return typeof window !== "undefined" && "__TAURI_INTERNALS__" in window;
}

function normalizeActionableError(raw: unknown, fallbackStatus: number): ActionableError {
  if (
    raw &&
    typeof raw === "object" &&
    "code" in raw &&
    "title" in raw &&
    "message" in raw &&
    "action" in raw
  ) {
    return raw as ActionableError;
  }
  return {
    code: "INTERNAL_ENGINE_ERROR",
    title: "Local engine connection issue",
    message:
      fallbackStatus === 0
        ? "Could not reach the local AIDAR engine on this PC. Try restarting the app."
        : "AIDAR hit an unexpected local engine issue. Please export diagnostics if it persists.",
    recoverable: true,
    action: {
      type: "EXPORT_DIAGNOSTICS",
      label: "Copy diagnostics",
      payload: { http_status: fallbackStatus },
    },
  };
}

let cachedConnectionPromise: Promise<SidecarConnection> | null = null;

export function resetConnectionCache(): void {
  cachedConnectionPromise = null;
}

export async function getSidecarConnection(): Promise<SidecarConnection> {
  if (cachedConnectionPromise) {
    return cachedConnectionPromise;
  }

  cachedConnectionPromise = (async () => {
    if (isTauriRuntime()) {
      const conn = await invoke<SidecarConnection>("get_sidecar_connection");
      return {
        base_url: conn.base_url.replace(/\/+$/, ""),
        ws_url: conn.ws_url,
        token: conn.token,
      };
    }

    const baseUrl = (
      (import.meta.env.VITE_AIDAR_API_URL as string | undefined) || "http://127.0.0.1:8088"
    ).replace(/\/+$/, "");
    const wsBase = baseUrl.replace(/^http/i, "ws");
    const token = (import.meta.env.VITE_AIDAR_API_TOKEN as string | undefined) || "";
    return {
      base_url: baseUrl,
      ws_url: `${wsBase}/api/v1/ui/events`,
      token,
    };
  })();

  return cachedConnectionPromise;
}

async function apiRequest<T>(path: string, init: RequestInit = {}): Promise<T> {
  let conn: SidecarConnection;
  try {
    conn = await getSidecarConnection();
  } catch (err) {
    throw new AidarActionableError(
      normalizeActionableError(
        {
          code: "INTERNAL_ENGINE_ERROR",
          title: "AIDAR engine failed to start",
          message:
            err instanceof Error
              ? err.message
              : "Desktop shell could not connect to the local AIDAR engine.",
          recoverable: true,
          action: { type: "RESTART_APP", label: "Restart AIDAR", payload: {} },
        },
        0
      ),
      0
    );
  }

  const headers = new Headers(init.headers);
  if (conn.token) {
    headers.set("Authorization", `Bearer ${conn.token}`);
  }
  if (init.body && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }

  let resp: Response;
  try {
    resp = await fetch(`${conn.base_url}${path}`, {
      ...init,
      headers,
    });
  } catch {
    throw new AidarActionableError(normalizeActionableError(null, 0), 0);
  }

  const text = await resp.text();
  let parsed: unknown = null;
  if (text) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = null;
    }
  }

  if (!resp.ok) {
    throw new AidarActionableError(normalizeActionableError(parsed, resp.status), resp.status);
  }

  return parsed as T;
}

export const aidarApi = {
  getBootstrap: (): Promise<BootstrapResponse> => apiRequest("/api/v1/ui/bootstrap"),
  getCatalog: (): Promise<WorkloadSchema[]> => apiRequest("/api/v1/ui/workloads/catalog"),
  submitJob: (payload: UIJobSubmitRequest): Promise<UIJobSubmitResponse> =>
    apiRequest("/api/v1/ui/jobs", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  cancelJob: (jobId: string): Promise<UIJobCancelResponse> =>
    apiRequest(`/api/v1/ui/jobs/${encodeURIComponent(jobId)}/cancel`, {
      method: "POST",
    }),
  getJobArtifacts: (jobId: string): Promise<UIJobArtifactsResponse> =>
    apiRequest(`/api/v1/ui/jobs/${encodeURIComponent(jobId)}/artifacts`),
  pairNode: (payload: UIPairRequest): Promise<UIPairResponse> =>
    apiRequest("/api/v1/ui/nodes/pair", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  setToolPath: (payload: ToolSettingUpdateRequest): Promise<DetectedToolInfo> =>
    apiRequest("/api/v1/ui/settings/tools", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  getGuardrails: (): Promise<GuardrailsStateResponse> =>
    apiRequest("/api/v1/ui/settings/guardrails"),
  updateGuardrails: (payload: WorkerGuardrails): Promise<GuardrailsStateResponse> =>
    apiRequest("/api/v1/ui/settings/guardrails", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  getRelayUrl: (): Promise<RelaySettingResponse> =>
    apiRequest("/api/v1/ui/settings/relay"),
  setRelayUrl: (payload: RelaySettingUpdateRequest): Promise<RelaySettingResponse> =>
    apiRequest("/api/v1/ui/settings/relay", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  exportDiagnostics: (payload?: DiagnosticExportRequest): Promise<DiagnosticExportResponse> =>
    apiRequest("/api/v1/ui/diagnostics/export", {
      method: "POST",
      body: JSON.stringify(payload ?? {}),
    }),
  shutdown: (): Promise<UIShutdownResponse> =>
    apiRequest("/api/v1/ui/shutdown", {
      method: "POST",
    }),
};

export async function getMeshStatus(): Promise<MeshStatus> {
  if (!isTauriRuntime()) {
    return {
      enabled: false,
      node_id: null,
      relay_connected: false,
      relay_url: null,
      active_tunnels: 0,
      transport_mode: "lan",
    };
  }
  return invoke<MeshStatus>("get_mesh_status");
}

export async function createMeshInvite(
  pairingCode: string,
  targetPort: number,
  relayUrl?: string | null
): Promise<MeshInviteResponse | null> {
  if (!isTauriRuntime()) {
    return null;
  }
  return invoke<MeshInviteResponse>("create_mesh_invite", {
    pairingCode,
    targetPort,
    relayUrl: relayUrl ?? null,
  });
}

export async function checkForAppUpdates(): Promise<AppUpdateCheckResult> {
  if (!isTauriRuntime()) {
    return {
      configured: false,
      update_available: false,
      version: null,
      message: "Updates not configured in dev build",
    };
  }
  return invoke<AppUpdateCheckResult>("check_for_updates");
}

export async function connectMeshInvite(inviteTicket: string): Promise<MeshConnectResponse> {
  if (!isTauriRuntime()) {
    throw new AidarActionableError(
      {
        code: "HOST_UNREACHABLE",
        title: "Desktop app required for remote invite links",
        message: "Open the AIDAR Desktop app to connect via a remote aidar://pair/ invite link.",
        recoverable: true,
        action: { type: "RETRY_PAIRING", label: "Try Again", payload: {} },
      },
      400
    );
  }
  return invoke<MeshConnectResponse>("connect_mesh_invite", { inviteTicket });
}

export async function disconnectMeshTunnel(peerNodeId: string): Promise<MeshDisconnectResponse> {
  if (!isTauriRuntime()) {
    return { disconnected: false };
  }
  return invoke<MeshDisconnectResponse>("disconnect_mesh_tunnel", { peerNodeId });
}
