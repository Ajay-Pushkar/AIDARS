import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { UIPairRequest, UIPairResponse } from "../api/client";
import { AddDeviceModal } from "../components/AddDeviceModal";

describe("AddDeviceModal", () => {
  it("displays generated 6-digit Host code and submits Join Cluster code", async () => {
    const user = userEvent.setup();
    const pairNodeFn = vi.fn(async (payload: UIPairRequest): Promise<UIPairResponse> => {
      if (payload.action === "create_code") {
        return {
          action: "create_code",
          session: {
            code: "042819",
            created_at: 1000,
            expires_at: Math.floor(Date.now() / 1000) + 300,
            used: false,
            transport_mode: "lan",
            host_endpoints: ["http://127.0.0.1:8000"],
            handshake_nonce: "nonce-123",
          },
          redeemed: null,
        };
      }
      return {
        action: "join_code",
        session: null,
        redeemed: {
          paired: true,
          transport_mode: "lan",
          coordinator_url: "http://127.0.0.1:8000",
          host_endpoints: ["http://127.0.0.1:8000"],
          handshake_nonce: "nonce-123",
          worker_join_credential: "worker-secret",
          expires_at: Math.floor(Date.now() / 1000) + 300,
          worker_info: {},
        },
      };
    });

    const onPaired = vi.fn();
    render(
      <AddDeviceModal open={true} onClose={vi.fn()} onPaired={onPaired} pairNodeFn={pairNodeFn} />
    );

    // Host tab fetches and renders 6-digit code
    const codeEl = await screen.findByTestId("pairing-code-display");
    expect(codeEl).toHaveTextContent("042819");
    expect(pairNodeFn).toHaveBeenCalledWith(
      expect.objectContaining({ action: "create_code", transport_mode: "lan" })
    );

    // Switch to Join a Cluster (Worker) tab and redeem code
    await user.click(screen.getByRole("button", { name: /Join a Cluster/i }));
    const codeInput = screen.getByLabelText(/6-Digit Pairing Code/i);
    await user.type(codeInput, "042819");
    await user.click(screen.getByRole("button", { name: /^Join Cluster$/i }));

    await waitFor(() => {
      expect(pairNodeFn).toHaveBeenCalledWith(
        expect.objectContaining({ action: "join_code", code: "042819" })
      );
    });
    expect(await screen.findByText(/Paired with http:\/\/127\.0\.0\.1:8000/i)).toBeInTheDocument();
    expect(onPaired).toHaveBeenCalledTimes(1);
  });
});
