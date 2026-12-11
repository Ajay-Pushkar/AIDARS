import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { BootstrapResponse, DiagnosticExportResponse } from "../api/client";
import { ActionableErrorBanner } from "../components/ActionableErrorBanner";
import { ONBOARDING_DISMISSED_KEY, OnboardingWizard } from "../components/OnboardingWizard";
import { SettingsView } from "../views/SettingsView";

function makeBootstrap(overrides?: Partial<BootstrapResponse>): BootstrapResponse {
  return {
    app_version: "0.5.0",
    ui_mode: "desktop",
    coordinator_id: "coord-test",
    host_hardware: {
      hostname: "test-workstation",
      os_name: "Windows",
      os_release: "11",
      cpu_cores_logical: 8,
      cpu_cores_physical: 4,
      cpu_freq_mhz: 3200,
      cpu_utilization_percent: 10,
      ram_total_bytes: 16 * 1024 ** 3,
      ram_available_bytes: 12 * 1024 ** 3,
      disk_total_bytes: 512 * 1024 ** 3,
      disk_free_bytes: 256 * 1024 ** 3,
      gpu_available: false,
      gpu_device_name: null,
      vram_total_bytes: 0,
      vram_available_bytes: 0,
    },
    tools: {
      blender: { tool: "blender", available: true, executable_path: "blender.exe", version: "4.5.0", source: "path" },
      ffmpeg: { tool: "ffmpeg", available: false, executable_path: null, version: null, source: "missing" },
    },
    workers: [],
    active_jobs: [],
    latest_event_seq: 1,
    guardrails: {
      max_cpu_percent: 75,
      max_ram_percent: 70,
      pause_when_active: false,
      idle_threshold_seconds: 120,
      paused_manually: false,
    },
    worker_accepting_jobs: true,
    worker_status_reason: "ready",
    relay_url: null,
    ...overrides,
  };
}

describe("OnboardingWizard & Diagnostic Export", () => {
  beforeEach(() => {
    window.localStorage.clear();
  });

  it("renders 3-step onboarding checklist, triggers step actions, and persists dismiss", async () => {
    const user = userEvent.setup();
    const onOpenAddDevice = vi.fn();
    const onStartFirstJob = vi.fn();

    render(
      <OnboardingWizard
        bootstrap={makeBootstrap()}
        workersCount={0}
        jobsCount={0}
        onLocateTool={vi.fn()}
        onOpenAddDevice={onOpenAddDevice}
        onStartFirstJob={onStartFirstJob}
      />
    );

    expect(screen.getByTestId("onboarding-wizard")).toBeInTheDocument();
    expect(screen.getByText(/1\. Verify Local Tools/i)).toBeInTheDocument();
    expect(screen.getByText(/2\. Connect a Second PC/i)).toBeInTheDocument();
    expect(screen.getByText(/3\. Run Your First Job/i)).toBeInTheDocument();

    await user.click(screen.getByTestId("onboarding-add-device-btn"));
    expect(onOpenAddDevice).toHaveBeenCalledTimes(1);

    await user.click(screen.getByTestId("onboarding-run-job-btn"));
    expect(onStartFirstJob).toHaveBeenCalledTimes(1);

    await user.click(screen.getByTestId("dismiss-onboarding-btn"));
    expect(screen.queryByTestId("onboarding-wizard")).not.toBeInTheDocument();
    expect(window.localStorage.getItem(ONBOARDING_DISMISSED_KEY)).toBe("1");
  });

  it("exports diagnostic zip bundle, saves relay URL, and handles check-updates in SettingsView", async () => {
    const user = userEvent.setup();
    const exportDiagnosticsFn = vi.fn(
      async (): Promise<DiagnosticExportResponse> => ({
        zip_path: "C:/Temp/aidar_diagnostics_20261211.zip",
        filename: "aidar_diagnostics_20261211.zip",
        size_bytes: 4096,
        included_files: ["system_summary.json", "engine_logs.txt"],
      })
    );
    const setRelayUrlFn = vi.fn(async ({ relay_url }: { relay_url?: string | null }) => ({
      relay_url: relay_url ?? null,
    }));
    const checkUpdatesFn = vi.fn(async () => ({
      configured: false,
      update_available: false,
      version: null,
      message: "Updates not configured in dev build",
    }));

    render(
      <SettingsView
        bootstrap={makeBootstrap()}
        connection={{
          base_url: "http://127.0.0.1:8088",
          ws_url: "ws://127.0.0.1:8088/api/v1/ui/events",
          token: "tok",
        }}
        wsConnected={true}
        lastSeq={2}
        onRefresh={vi.fn()}
        exportDiagnosticsFn={exportDiagnosticsFn}
        setRelayUrlFn={setRelayUrlFn}
        checkUpdatesFn={checkUpdatesFn}
      />
    );

    await user.click(screen.getByTestId("export-diagnostics-btn"));
    await waitFor(() => {
      expect(exportDiagnosticsFn).toHaveBeenCalledTimes(1);
    });
    expect(await screen.findByText(/aidar_diagnostics_20261211\.zip/i)).toBeInTheDocument();

    await user.type(screen.getByLabelText(/Relay Server URL/i), "wss://relay.aidar.example");
    await user.click(screen.getByTestId("save-relay-url-btn"));
    await waitFor(() => {
      expect(setRelayUrlFn).toHaveBeenCalledWith({ relay_url: "wss://relay.aidar.example" });
    });

    await user.click(screen.getByTestId("check-updates-btn"));
    expect(await screen.findByText(/Updates not configured in dev build/i)).toBeInTheDocument();
  });

  it("triggers EXPORT_DIAGNOSTICS action from ActionableErrorBanner", async () => {
    const user = userEvent.setup();
    const onAction = vi.fn();

    render(
      <ActionableErrorBanner
        error={{
          code: "INTERNAL_ENGINE_ERROR",
          title: "Unexpected engine error",
          message: "Something failed.",
          recoverable: false,
          action: { type: "EXPORT_DIAGNOSTICS", label: "Export diagnostics", payload: {} },
        }}
        onAction={onAction}
      />
    );

    await user.click(screen.getByRole("button", { name: /Export diagnostics/i }));
    expect(onAction).toHaveBeenCalledWith(
      expect.objectContaining({ type: "EXPORT_DIAGNOSTICS" })
    );
  });
});
