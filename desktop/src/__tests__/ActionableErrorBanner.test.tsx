import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { ActionableError } from "../api/client";
import { ActionableErrorBanner } from "../components/ActionableErrorBanner";

describe("ActionableErrorBanner", () => {
  it("renders friendly title and message for BLENDER_NOT_FOUND and fires PICK_EXECUTABLE", async () => {
    const user = userEvent.setup();
    const onAction = vi.fn();

    const error: ActionableError = {
      code: "BLENDER_NOT_FOUND",
      title: "Blender not detected",
      message: "AIDAR couldn't find blender.exe on this PC.",
      recoverable: true,
      action: {
        type: "PICK_EXECUTABLE",
        label: "Locate blender.exe",
        payload: { tool: "blender" },
      },
    };

    render(<ActionableErrorBanner error={error} onAction={onAction} />);

    expect(screen.getByText("Blender not detected")).toBeInTheDocument();
    expect(screen.getByText("AIDAR couldn't find blender.exe on this PC.")).toBeInTheDocument();
    expect(screen.getByText("BLENDER_NOT_FOUND")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: /Locate blender\.exe/i }));
    expect(onAction).toHaveBeenCalledTimes(1);
    expect(onAction).toHaveBeenCalledWith(error.action);
  });
});
