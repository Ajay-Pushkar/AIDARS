import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { WorkloadSchema } from "../api/client";
import { DynamicJobForm } from "../components/DynamicJobForm";

const TEST_SCHEMA: WorkloadSchema = {
  id: "test_workload",
  label: "Universal Test Workload",
  description: "Exercises every field type.",
  category: "3D & VFX",
  requires_tools: ["blender"],
  output_preview_type: "image",
  fields: [
    {
      key: "input_path",
      label: "Scene File",
      type: "file",
      required: true,
      accept: [".blend"],
      advanced: false,
    },
    {
      key: "dataset_dir",
      label: "Asset Folder",
      type: "directory",
      required: false,
      default: "/assets",
      advanced: false,
    },
    {
      key: "mode",
      label: "Split Mode",
      type: "select",
      required: true,
      default: "buckets",
      options: [
        { value: "buckets", label: "Spatial Buckets" },
        { value: "passes", label: "Collection Passes" },
      ],
      advanced: false,
    },
    {
      key: "samples",
      label: "Samples",
      type: "number",
      required: true,
      default: 64,
      min: 1,
      max: 1024,
      step: 1,
      advanced: false,
    },
    {
      key: "export_aov_exr",
      label: "Export 16-bit EXR",
      type: "boolean",
      required: false,
      default: false,
      advanced: true,
    },
    {
      key: "notes",
      label: "Run Label",
      type: "string",
      required: false,
      default: "studio-run",
      advanced: true,
    },
  ],
};

describe("DynamicJobForm", () => {
  it("renders all field types, collapses advanced drawer, and submits schema payload", async () => {
    const user = userEvent.setup();
    const onSubmit = vi.fn();
    const pickPathFn = vi.fn().mockResolvedValue("D:/Projects/scene.blend");

    render(
      <DynamicJobForm
        schema={TEST_SCHEMA}
        onSubmit={onSubmit}
        pickPathFn={pickPathFn}
      />
    );

    // Primary fields visible; advanced fields hidden until expanded
    expect(screen.getByLabelText(/Scene File/i)).toBeInTheDocument();
    expect(screen.getByLabelText(/Asset Folder/i)).toBeInTheDocument();
    expect(screen.getByLabelText(/Split Mode/i)).toBeInTheDocument();
    expect(screen.getByLabelText(/Samples/i)).toBeInTheDocument();
    expect(screen.queryByLabelText(/Export 16-bit EXR/i)).not.toBeInTheDocument();

    // Expand Advanced Settings accordion
    await user.click(screen.getByRole("button", { name: /Advanced Settings/i }));
    const aovSwitch = screen.getByRole("switch", { name: /Export 16-bit EXR/i });
    expect(aovSwitch).toHaveAttribute("aria-checked", "false");
    await user.click(aovSwitch);
    expect(aovSwitch).toHaveAttribute("aria-checked", "true");

    const notesInput = screen.getByLabelText(/Run Label/i);
    await user.clear(notesInput);
    await user.type(notesInput, "custom-tag");

    // Pick file via Browse button and change select & number inputs
    const browseButtons = screen.getAllByRole("button", { name: /Browse/i });
    await user.click(browseButtons[0]);
    expect(pickPathFn).toHaveBeenCalledWith({
      title: "Scene File",
      directory: false,
      acceptExtensions: [".blend"],
    });

    await user.selectOptions(screen.getByLabelText(/Split Mode/i), "passes");
    const samplesInput = screen.getByLabelText(/Samples/i);
    await user.clear(samplesInput);
    await user.type(samplesInput, "256");

    await user.click(screen.getByRole("button", { name: /Start Job/i }));

    expect(onSubmit).toHaveBeenCalledTimes(1);
    expect(onSubmit).toHaveBeenCalledWith({
      input_path: "D:/Projects/scene.blend",
      dataset_dir: "/assets",
      mode: "passes",
      samples: 256,
      export_aov_exr: true,
      notes: "custom-tag",
    });
  });
});
