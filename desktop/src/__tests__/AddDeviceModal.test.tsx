import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import {
  AidarActionableError,
  type MeshConnectResponse,
  type MeshInviteResponse,
  type UIPairRequest,
  type UIPairResponse,
} from "../api/client";
import { AddDeviceModal } from "../components/AddDeviceModal";

describe("AddDeviceModal", () => {
  it("displays generated 6-digit Host code + remote invite link and submits Join Cluster code", async () => {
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

    const createMeshInviteFn = vi.fn(
      async (code: string, targetPort: number): Promise<MeshInviteResponse> => ({
        invite_ticket: "aidar://pair/mockBase64InviteTicket",
        short_code: code,
        node_id: "node-ed25519-mock",
        relay_url: `https://relay.example:${targetPort}`,
      })
    );

    const onPaired = vi.fn();
    render(
      <AddDeviceModal
        open={true}
        onClose={vi.fn()}
        onPaired={onPaired}
        pairNodeFn={pairNodeFn}
        createMeshInviteFn={createMeshInviteFn}
      />
    );

    // Host tab fetches and renders 6-digit code + remote invite pill
    const codeEl = await screen.findByTestId("pairing-code-display");
    expect(codeEl).toHaveTextContent("042819");
    expect(await screen.findByTestId("host-transport-pill")).toHaveTextContent(/Remote Mesh Ready/i);
    expect(screen.getByTestId("copy-remote-invite-btn")).toBeInTheDocument();
    expect(screen.getByTestId("remote-invite-preview")).toHaveTextContent(
      "aidar://pair/mockBase64InviteTicket"
    );

    // Switch to Join a Cluster (Worker) tab and redeem hyphen/space-formatted 6-digit code
    await user.click(screen.getByRole("button", { name: /Join a Cluster/i }));
    const codeInput = screen.getByLabelText(/6-Digit Pairing Code/i);
    await user.type(codeInput, "042-819 ");
    await user.click(screen.getByRole("button", { name: /^Join Cluster$/i }));

    await waitFor(() => {
      expect(pairNodeFn).toHaveBeenCalledWith(
        expect.objectContaining({ action: "join_code", code: "042819" })
      );
    });
    expect(await screen.findByText(/Paired with http:\/\/127\.0\.0\.1:8000/i)).toBeInTheDocument();
    expect(onPaired).toHaveBeenCalledTimes(1);
  });

  it("pairs automatically via aidar://pair/ remote invite link with zero manual IP entry", async () => {
    const user = userEvent.setup();
    const pairNodeFn = vi.fn(async (payload: UIPairRequest): Promise<UIPairResponse> => {
      if (payload.action === "create_code") {
        return {
          action: "create_code",
          session: {
            code: "112233",
            created_at: 1000,
            expires_at: Math.floor(Date.now() / 1000) + 300,
            used: false,
            transport_mode: "lan",
            host_endpoints: ["http://127.0.0.1:8000"],
            handshake_nonce: "n1",
          },
          redeemed: null,
        };
      }
      return {
        action: "join_code",
        session: null,
        redeemed: {
          paired: true,
          transport_mode: "mesh",
          coordinator_url: "http://127.0.0.1:51099",
          host_endpoints: ["http://127.0.0.1:51099"],
          handshake_nonce: "n2",
          worker_join_credential: "sec",
          expires_at: Math.floor(Date.now() / 1000) + 300,
          worker_info: {},
        },
      };
    });

    const connectMeshInviteFn = vi.fn(
      async (): Promise<MeshConnectResponse> => ({
        local_proxy_url: "http://127.0.0.1:51099",
        peer_node_id: "remote-peer-id",
        pairing_code: "778899",
        transport_mode: "relay",
      })
    );

    render(
      <AddDeviceModal
        open={true}
        onClose={vi.fn()}
        pairNodeFn={pairNodeFn}
        createMeshInviteFn={async () => null}
        connectMeshInviteFn={connectMeshInviteFn}
      />
    );

    await user.click(screen.getByRole("button", { name: /Join a Cluster/i }));
    const smartInput = screen.getByLabelText(/6-Digit Pairing Code or Remote Invite Link/i);
    await user.type(smartInput, "aidar://pair/remoteTicketABC");

    // Host Address optional input hides cleanly when remote invite is detected
    expect(screen.queryByLabelText(/Host Address/i)).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: /^Join Cluster$/i }));

    await waitFor(() => {
      expect(connectMeshInviteFn).toHaveBeenCalledWith("aidar://pair/remoteTicketABC");
      expect(pairNodeFn).toHaveBeenCalledWith(
        expect.objectContaining({
          action: "join_code",
          code: "778899",
          host_url: "http://127.0.0.1:51099",
          transport_mode: "mesh",
        })
      );
    });
    expect(await screen.findByText(/relay/i)).toBeInTheDocument();
  });

  it("shows friendly HOST_UNREACHABLE banner when host cannot be reached", async () => {
    const user = userEvent.setup();
    const pairNodeFn = vi.fn(async (payload: UIPairRequest): Promise<UIPairResponse> => {
      if (payload.action === "create_code") {
        return { action: "create_code", session: null, redeemed: null };
      }
      throw new AidarActionableError(
        {
          code: "HOST_UNREACHABLE",
          title: "Couldn't reach host PC",
          message: "Make sure AIDAR is open on the host PC and double-check the invite or code.",
          recoverable: true,
          action: { type: "RETRY_PAIRING", label: "Try Again", payload: {} },
        },
        503
      );
    });

    render(
      <AddDeviceModal
        open={true}
        onClose={vi.fn()}
        pairNodeFn={pairNodeFn}
        createMeshInviteFn={async () => null}
      />
    );

    await user.click(screen.getByRole("button", { name: /Join a Cluster/i }));
    await user.type(screen.getByLabelText(/6-Digit Pairing Code/i), "123456");
    await user.type(screen.getByLabelText(/Host Address/i), "http://127.0.0.1:59999");
    await user.click(screen.getByRole("button", { name: /^Join Cluster$/i }));

    expect(await screen.findByText(/Couldn't reach host PC/i)).toBeInTheDocument();
  });

  it("surfaces exact Tauri string rejection message when connectMeshInvite fails", async () => {
    const user = userEvent.setup();
    const pairNodeFn = vi.fn(async (): Promise<UIPairResponse> => ({
      action: "create_code",
      session: null,
      redeemed: null,
    }));
    const connectMeshInviteFn = vi.fn(async () => {
      throw "192.168.1.42:55110: timed out after 2500ms waiting for QUIC handshake";
    });

    render(
      <AddDeviceModal
        open={true}
        onClose={vi.fn()}
        pairNodeFn={pairNodeFn}
        createMeshInviteFn={async () => null}
        connectMeshInviteFn={connectMeshInviteFn}
      />
    );

    await user.click(screen.getByRole("button", { name: /Join a Cluster/i }));
    await user.type(
      screen.getByLabelText(/6-Digit Pairing Code or Remote Invite Link/i),
      "aidar://pair/mockFailingTicket"
    );
    await user.click(screen.getByRole("button", { name: /^Join Cluster$/i }));

    expect(
      await screen.findByText(/192\.168\.1\.42:55110: timed out after 2500ms waiting for QUIC handshake/i)
    ).toBeInTheDocument();
  });
});
