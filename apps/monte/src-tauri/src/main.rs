//! monte as a desktop app. The window shows the same console as the browser;
//! this process adds what the browser setup needed a terminal for (the SSH
//! tunnel and the proxy that puts the console and the API on one origin) and
//! what a tab cannot do: system notifications, a menu bar item, the Dock
//! badge, more windows and a shortcut that works from any app.

#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod drawer;
mod native;
mod server;
mod probe;
mod settings;
mod ssh_config;
mod tunnel;

use std::net::{SocketAddr, TcpListener, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;

use tauri::menu::{Menu, MenuItem, Submenu};
use tauri::utils::config::BackgroundThrottlingPolicy;
use tauri::{Manager, RunEvent, WebviewUrl, WebviewWindowBuilder, WindowEvent};
use tauri_plugin_global_shortcut::{Code, GlobalShortcutExt, Modifiers, Shortcut, ShortcutState};

use native::{CONNECTION_ID, MAIN, OPEN_ID, Origin, STRATEGY_PREFIX, WATCH_ID};
use server::{Assets, ControlToken, INTRO_EVENT, Native, Server, control_token_from_env};
use settings::Settings;
use tunnel::Tunnel;

/// A fixed port keeps the page's origin, and so its saved preferences, the
/// same from one launch to the next. Another free port is used if it is taken.
const PREFERRED_PORT: u16 = 18790;

fn main() {
    if let Some(dist) = headless_dist() {
        return headless(dist);
    }
    let toggle = Shortcut::new(Some(Modifiers::CONTROL | Modifiers::ALT), Code::KeyM);
    let app = tauri::Builder::default()
        .plugin(tauri_plugin_notification::init())
        .plugin(
            tauri_plugin_global_shortcut::Builder::new()
                .with_handler(move |app, shortcut, event| {
                    if *shortcut == toggle && event.state() == ShortcutState::Pressed {
                        native::toggle_main(app);
                    }
                })
                .build(),
        )
        .setup(move |app| {
            let handle = app.handle().clone();
            let settings_path = app.path().app_config_dir()?.join("settings.json");
            let tunnel = Tunnel::start(Settings::load(&settings_path), direct_backend());
            app.manage(tunnel.clone());

            let listener = TcpListener::bind(("127.0.0.1", PREFERRED_PORT))
                .or_else(|_| TcpListener::bind("127.0.0.1:0"))?;
            let port = listener.local_addr()?.port();
            let origin = format!("http://127.0.0.1:{port}");
            eprintln!("monte: console on {origin}");
            app.manage(Origin(origin.clone()));

            let resolver = handle.asset_resolver();
            let assets: Assets = Arc::new(move |name: &str| {
                resolver
                    .get(name.to_string())
                    .map(|asset| (asset.bytes, asset.mime_type))
            });
            let native_handle = handle.clone();
            let native: Native = Arc::new(move |call| native::handle(&native_handle, call));
            let server = Server {
                port,
                tunnel,
                assets,
                settings_path,
                native,
                control_token: Arc::new(ControlToken::new(control_token_from_env())),
            };
            thread::spawn(move || server.run(listener));

            let menu = Menu::default(&handle)?;
            let connection = MenuItem::with_id(
                &handle,
                CONNECTION_ID,
                "Connection…",
                true,
                Some("CmdOrCtrl+Shift+,"),
            )?;
            // No key on the menu item: ⇧⌘M is in the console's own shortcut
            // table, so the sheet lists it and every window answers it.
            let watch = MenuItem::with_id(&handle, WATCH_ID, "Watch window", true, None::<&str>)?;
            let drawer =
                MenuItem::with_id(&handle, drawer::DRAWER_ID, "Drawer", true, None::<&str>)?;
            menu.append(&Submenu::with_items(
                &handle,
                "Monitor",
                true,
                &[&drawer, &watch, &connection],
            )?)?;
            app.set_menu(menu)?;
            native::build_tray(&handle)?;
            // Another app may hold the shortcut; monte works without it.
            if let Err(error) = app.global_shortcut().register(toggle) {
                eprintln!("monte: Ctrl+Alt+M is taken: {error}");
            }

            WebviewWindowBuilder::new(app, MAIN, WebviewUrl::External(origin.parse()?))
                .title("monte")
                .inner_size(1440.0, 900.0)
                .min_inner_size(720.0, 480.0)
                // No title bar of its own: the page's top bar takes its place
                // and moves the window (capabilities/console.json).
                .title_bar_style(tauri::TitleBarStyle::Overlay)
                .hidden_title(true)
                .traffic_light_position(native::TRAFFIC_LIGHTS)
                // Alerts, notifications and the menu bar item come from the page:
                // it must keep running at full speed while hidden.
                .background_throttling(BackgroundThrottlingPolicy::Disabled)
                .build()?;
            Ok(())
        })
        .on_window_event(|window, event| {
            // Closing the main window hides it: monte keeps watching from the
            // menu bar until it is quit.
            if window.label() == MAIN
                && let WindowEvent::CloseRequested { api, .. } = event
            {
                api.prevent_close();
                let _ = window.hide();
            }
        })
        .on_menu_event(|app, event| {
            let id = event.id().as_ref();
            if id == CONNECTION_ID {
                native::show_main(app, None);
                if let Some(window) = app.get_webview_window(MAIN) {
                    // The introduction, at its connection step.
                    let _ = window.eval(format!("window.dispatchEvent(new CustomEvent({INTRO_EVENT:?}, {{ detail: 1 }}))"));
                }
            } else if id == OPEN_ID {
                native::show_main(app, None);
            } else if id == WATCH_ID {
                native::toggle_watch(app);
            } else if id == drawer::DRAWER_ID {
                drawer::toggle(app);
            } else if let Some(strategy) = id.strip_prefix(STRATEGY_PREFIX) {
                native::show_main(app, Some(&native::strategy_hash(strategy)));
            }
        })
        .build(tauri::generate_context!())
        .expect("monte could not start");

    app.run(|handle, event| match event {
        // The Dock icon (or a notification) clicked while the window is hidden.
        RunEvent::Reopen { .. } => native::show_main(handle, None),
        RunEvent::Exit => handle.state::<Tunnel>().stop(),
        _ => {}
    });
}

/// `--headless <dist>` runs the proxy and the tunnel without a window, serving
/// the built console from disk. It is how the shell is tested where no window
/// can be opened; the app itself never uses it.
fn headless_dist() -> Option<PathBuf> {
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--headless" {
            return Some(PathBuf::from(
                args.next().unwrap_or_else(|| "../dist".into()),
            ));
        }
    }
    None
}

fn headless(dist: PathBuf) {
    let settings_path = std::env::var("MONTE_SETTINGS")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir().join("monte-headless-settings.json"));
    let tunnel = Tunnel::start(Settings::load(&settings_path), direct_backend());
    let listener = TcpListener::bind(("127.0.0.1", PREFERRED_PORT))
        .or_else(|_| TcpListener::bind("127.0.0.1:0"))
        .expect("no local port");
    let port = listener.local_addr().expect("no local address").port();
    eprintln!("monte: console on http://127.0.0.1:{port} (headless)");
    let assets: Assets = Arc::new(move |name: &str| {
        let bytes = std::fs::read(dist.join(name)).ok()?;
        Some((bytes, mime_for(name).to_string()))
    });
    // No system to ask: what the page asks for is logged, for tests to read.
    let native: Native = Arc::new(|call| {
        eprintln!("monte: native {call:?}");
        // One screen, so the drawer can be driven without a window.
        matches!(call, server::NativeCall::DrawerGeometry).then(|| {
            serde_json::json!({ "screens": [{ "x": 0, "y": 25, "w": 1440, "h": 850 }], "notches": [null], "frame": { "x": 1410, "y": 384, "w": 30, "h": 132 } })
        })
    });
    Server {
        port,
        tunnel,
        assets,
        settings_path,
        native,
        control_token: Arc::new(ControlToken::new(control_token_from_env())),
    }
    .run(listener);
}

fn mime_for(name: &str) -> &'static str {
    match name.rsplit('.').next().unwrap_or_default() {
        "html" => "text/html; charset=utf-8",
        "js" => "text/javascript",
        "css" => "text/css",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "woff2" => "font/woff2",
        "woff" => "font/woff",
        "json" => "application/json",
        _ => "application/octet-stream",
    }
}

/// `MONTE_BACKEND=http://127.0.0.1:8787` skips the tunnel and talks to that
/// backend straight away, as the browser setup does with a mock or a tunnel
/// opened by hand.
fn direct_backend() -> Option<SocketAddr> {
    let value = std::env::var("MONTE_BACKEND").ok()?;
    let authority = value
        .trim()
        .trim_start_matches("http://")
        .trim_end_matches('/');
    authority.to_socket_addrs().ok()?.next()
}
