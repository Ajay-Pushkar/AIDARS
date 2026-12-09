mod sidecar;

use tauri::menu::{Menu, MenuItem};
use tauri::tray::TrayIconBuilder;
use tauri::{Manager, RunEvent, WindowEvent};

use crate::sidecar::{get_sidecar_connection, shutdown_sidecar, spawn_sidecar, SidecarState};

fn show_main_window(app: &tauri::AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
    }
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    let app = tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_shell::init())
        .manage(SidecarState::default())
        .invoke_handler(tauri::generate_handler![get_sidecar_connection])
        .setup(|app| {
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
            let quit_item = MenuItem::with_id(app, "quit_aidar", "Quit AIDAR", true, None::<&str>)?;
            let menu = Menu::with_items(app, &[&open_item, &quit_item])?;

            let mut tray_builder = TrayIconBuilder::new()
                .menu(&menu)
                .tooltip("AIDAR Studio")
                .on_menu_event(|app_handle, event| match event.id.as_ref() {
                    "open_aidar" => show_main_window(app_handle),
                    "quit_aidar" => {
                        let state = app_handle.state::<SidecarState>();
                        shutdown_sidecar(&state);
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
            let state = app_handle.state::<SidecarState>();
            shutdown_sidecar(&state);
        }
    });
}
