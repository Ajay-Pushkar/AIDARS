import { open as tauriOpenDialog } from "@tauri-apps/plugin-dialog";
import { openPath as tauriOpenPath, revealItemInDir } from "@tauri-apps/plugin-opener";
import { isTauriRuntime } from "../api/client";

export interface PickPathOptions {
  title?: string;
  directory?: boolean;
  acceptExtensions?: string[] | null;
}

export async function pickLocalPath(options: PickPathOptions): Promise<string | null> {
  if (!isTauriRuntime()) {
    return null;
  }

  const normalizedExts = (options.acceptExtensions ?? [])
    .map((ext) => ext.replace(/^\./, "").trim())
    .filter(Boolean);

  const selected = await tauriOpenDialog({
    title: options.title,
    directory: Boolean(options.directory),
    multiple: false,
    filters:
      !options.directory && normalizedExts.length > 0
        ? [{ name: "Supported Files", extensions: normalizedExts }]
        : undefined,
  });

  if (!selected) return null;
  return Array.isArray(selected) ? selected[0] ?? null : selected;
}

export async function openFolderForPath(targetPath: string): Promise<boolean> {
  if (!targetPath) return false;
  if (!isTauriRuntime()) {
    return false;
  }

  try {
    await revealItemInDir(targetPath);
    return true;
  } catch {
    try {
      const idx = Math.max(targetPath.lastIndexOf("\\"), targetPath.lastIndexOf("/"));
      const folder = idx > 0 ? targetPath.slice(0, idx) : targetPath;
      await tauriOpenPath(folder);
      return true;
    } catch {
      return false;
    }
  }
}
