mod mesh;
mod sidecar;

use serde::Serialize;
use tauri::menu::{Menu, MenuItem};
use tauri::tray::TrayIconBuilder;
use tauri::{Manager, RunEvent, WindowEvent};
use tauri_plugin_updater::UpdaterExt;

use crate::mesh::{
    connect_mesh_invite, create_mesh_invite, disconnect_mesh_tunnel, get_mesh_status,
    shutdown_mesh, MeshState,
};
use crate::sidecar::{
    get_sidecar_connection, shutdown_sidecar, spawn_sidecar, toggle_worker_pause_http,
    SidecarState,
};

#[derive(Debug, Clone, Serialize)]
pub struct AppUpdateCheckResult {
    pub configured: bool,
    pub update_available: bool,
    pub version: Option<String>,
    pub message: String,
}

#[tauri::command]
async fn check_for_updates(app: tauri::AppHandle) -> Result<AppUpdateCheckResult, String> {
    if !app.config().plugins.0.contains_key("updater") {
        return Ok(AppUpdateCheckResult {
            configured: false,
            update_available: false,
            version: None,
            message: "Updates not configured in dev build".to_string(),
        });
    }

    match app.updater() {
        Ok(updater) => match updater.check().await {
            Ok(Some(update)) => Ok(AppUpdateCheckResult {
                configured: true,
                update_available: true,
                version: Some(update.version),
                message: "A signed update is available.".to_string(),
            }),
            Ok(None) => Ok(AppUpdateCheckResult {
                configured: true,
                update_available: false,
                version: None,
                message: "You are on the latest version.".to_string(),
            }),
            Err(_) => Ok(AppUpdateCheckResult {
                configured: true,
                update_available: false,
                version: None,
                message: "Unable to reach update server right now.".to_string(),
            }),
        },
        Err(_) => Ok(AppUpdateCheckResult {
            configured: false,
            update_available: false,
            version: None,
            message: "Updates not configured in dev build".to_string(),
        }),
    }
}

fn show_main_window(app: &tauri::AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
    }
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    let builder = tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_shell::init())
        .manage(SidecarState::default())
        .manage(MeshState::default())
        .invoke_handler(tauri::generate_handler![
            get_sidecar_connection,
            get_mesh_status,
            create_mesh_invite,
            connect_mesh_invite,
            disconnect_mesh_tunnel,
            check_for_updates
        ]);

    let app = builder
        .setup(|app| {
            if app.config().plugins.0.contains_key("updater") {
                app.handle().plugin(tauri_plugin_updater::Builder::new().build())?;
            }

            let handle = app.handle().clone();
            let proc = spawn_sidecar(&handle).map_err(|err| {
                std::io::Error::other(format!("AIDAR sidecar startup error: {err}"))
            })?;

            {
                let state = app.state::<SidecarState>();
                let mut guard = state.inner.lock().map_err(|_| {
                    std::io::Error::other("Sidecar state lock poisoned during setup")
                })?;
                *guard = Some(proc);
            }

            let open_item = MenuItem::with_id(app, "open_aidar", "Open AIDAR", true, None::<&str>)?;
            let pause_item = MenuItem::with_id(
                app,
                "toggle_pause_worker",
                "Pause Worker",
                true,
                None::<&str>,
            )?;
            let quit_item = MenuItem::with_id(app, "quit_aidar", "Quit AIDAR", true, None::<&str>)?;
            let menu = Menu::with_items(app, &[&open_item, &pause_item, &quit_item])?;

            let pause_item_handle = pause_item.clone();
            let mut tray_builder = TrayIconBuilder::new()
                .menu(&menu)
                .tooltip("AIDAR Studio")
                .on_menu_event(move |app_handle, event| match event.id.as_ref() {
                    "open_aidar" => show_main_window(app_handle),
                    "toggle_pause_worker" => {
                        let sidecar_state = app_handle.state::<SidecarState>();
                        if let Ok(paused) = toggle_worker_pause_http(&sidecar_state) {
                            let label = if paused {
                                "Resume Worker"
                            } else {
                                "Pause Worker"
                            };
                            let _ = pause_item_handle.set_text(label);
                        }
                    }
                    "quit_aidar" => {
                        let mesh_state = app_handle.state::<MeshState>();
                        shutdown_mesh(&mesh_state);
                        let sidecar_state = app_handle.state::<SidecarState>();
                        shutdown_sidecar(&sidecar_state);
                        app_handle.exit(0);
                    }
                    _ => {}
                });

            if let Some(icon) = app.default_window_icon() {
                tray_builder = tray_builder.icon(icon.clone());
            }
            tray_builder.build(app)?;

            Ok(())
        })
        .on_window_event(|window, event| {
            if let WindowEvent::CloseRequested { api, .. } = event {
                api.prevent_close();
                let _ = window.hide();
            }
        })
        .build(tauri::generate_context!())
        .expect("error while building AIDAR Desktop Tauri application");

    app.run(|app_handle, event| {
        if matches!(event, RunEvent::Exit) {
            let mesh_state = app_handle.state::<MeshState>();
            shutdown_mesh(&mesh_state);
            let state = app_handle.state::<SidecarState>();
            shutdown_sidecar(&state);
        }
    });
}
