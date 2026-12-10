import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { BootstrapResponse, GuardrailsStateResponse, WorkerGuardrails } from "../api/client";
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
      cpu_utilization_percent: 12.5,
      ram_total_bytes: 16 * 1024 ** 3,
      ram_available_bytes: 10 * 1024 ** 3,
      disk_total_bytes: 512 * 1024 ** 3,
      disk_free_bytes: 256 * 1024 ** 3,
      gpu_available: false,
      gpu_device_name: null,
      vram_total_bytes: 0,
      vram_available_bytes: 0,
    },
    tools: {
      blender: { tool: "blender", available: true, executable_path: "blender.exe", version: "4.5.0", source: "path" },
      ffmpeg: { tool: "ffmpeg", available: true, executable_path: "ffmpeg.exe", version: "7.0", source: "path" },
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
    ...overrides,
  };
}

describe("SettingsView Guardrails", () => {
  it("toggles manual pause and saves guardrails settings via API callback", async () => {
    const user = userEvent.setup();
    const updateGuardrailsFn = vi.fn(
      async (payload: WorkerGuardrails): Promise<GuardrailsStateResponse> => ({
        guardrails: payload,
        worker_accepting_jobs: !payload.paused_manually,
        worker_status_reason: payload.paused_manually ? "paused_manually" : "ready",
        idle_seconds: 5,
      })
    );
    const onRefresh = vi.fn();

    render(
      <SettingsView
        bootstrap={makeBootstrap()}
        connection={{
          base_url: "http://127.0.0.1:8088",
          ws_url: "ws://127.0.0.1:8088/api/v1/ui/events",
          token: "tok",
        }}
        wsConnected={true}
        lastSeq={1}
        onRefresh={onRefresh}
        updateGuardrailsFn={updateGuardrailsFn}
      />
    );

    expect(screen.getByTestId("guardrails-status-badge")).toHaveTextContent(/Accepting Jobs/i);

    // Toggle manual pause
    await user.click(screen.getByTestId("toggle-pause-worker-btn"));
    await waitFor(() => {
      expect(updateGuardrailsFn).toHaveBeenCalledWith(
        expect.objectContaining({ paused_manually: true })
      );
    });
    expect(screen.getByTestId("guardrails-status-badge")).toHaveTextContent(/Paused Manually/i);
    expect(screen.getByTestId("toggle-pause-worker-btn")).toHaveTextContent(/Resume Worker/i);

    // Enable idle auto-pause and save guardrails
    await user.click(screen.getByLabelText(/Pause automatically while I'm using this PC/i));
    await user.selectOptions(screen.getByLabelText(/Resume after idle for/i), "300");
    await user.click(screen.getByTestId("save-guardrails-btn"));

    await waitFor(() => {
      expect(updateGuardrailsFn).toHaveBeenLastCalledWith(
        expect.objectContaining({
          pause_when_active: true,
          idle_threshold_seconds: 300,
        })
      );
    });
  });
});
