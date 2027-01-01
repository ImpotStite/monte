//! What the app does for the console that a browser tab cannot: system
//! notifications, a menu bar item with the fleet's state, the Dock badge,
//! more windows, and bringing the main window back from anywhere.

use std::sync::atomic::{AtomicU32, Ordering};

use tauri::menu::{Menu, MenuItem, PredefinedMenuItem};
use tauri::tray::TrayIconBuilder;
use tauri::utils::config::BackgroundThrottlingPolicy;
use tauri::{AppHandle, Manager, TitleBarStyle, WebviewUrl, WebviewWindowBuilder, Wry};
use tauri_plugin_notification::NotificationExt;

use crate::drawer;
use crate::server::{NativeCall, Signal};
use crate::tunnel::{Phase, Tunnel};

pub const MAIN: &str = "main";
pub const TRAY: &str = "status";
pub const OPEN_ID: &str = "open";
pub const WATCH: &str = "watch";
pub const WATCH_ID: &str = "watch";
pub const CONNECTION_ID: &str = "connection";
pub const STRATEGY_PREFIX: &str = "strategy:";
/// Shown next to "Open monte"; registered as a global shortcut in `main.rs`.
pub const TOGGLE_ACCELERATOR: &str = "Ctrl+Alt+M";

static WINDOWS: AtomicU32 = AtomicU32::new(1);

/// The address every window loads the console from.
pub struct Origin(pub String);

pub fn handle(app: &AppHandle, call: NativeCall) -> Option<serde_json::Value> {
    match call {
        NativeCall::DrawerGeometry => return drawer::geometry(app),
        NativeCall::DrawerPlace(place) => drawer::place(app, place),
        NativeCall::Drawer => drawer::toggle(app),
        NativeCall::Notify { title, body } => {
            let result = app.notification().builder().title(title).body(body).show();
            return Some(serde_json::json!({ "submitted": result.is_ok() }));
        }
        NativeCall::Signal(signal) => show_signal(app, &signal),
        NativeCall::Window { hash, title } => {
            if let Err(error) = open_window(app, &hash, &title) {
                eprintln!("monte: window not opened: {error}");
            }
        }
        NativeCall::Focus { hash } => show_main(app, Some(&hash)),
        NativeCall::Watch => toggle_watch(app),
    }
    None
}

/// Opens the watch window above every other app and on every desktop, in
/// the screen's top right corner; closes it if it is open.
pub fn toggle_watch(app: &AppHandle) {
    if let Some(window) = app.get_webview_window(WATCH) {
        let _ = window.close();
        return;
    }
    if let Err(error) = open_watch(app) {
        eprintln!("monte: watch window not opened: {error}");
    }
}

fn open_watch(app: &AppHandle) -> tauri::Result<()> {
    let origin = &app.state::<Origin>().0;
    let url = format!("{origin}/?window=watch#/watch");
    let url = url
        .parse()
        .map_err(|_| tauri::Error::InvalidWebviewUrl("watch"))?;
    let (width, height) = (380.0, 220.0);
    // A transparent title bar with no title: the page reaches the top edge,
    // keeps the system's rounded corners and shadow, and its status line is
    // where the window is dragged from (capabilities/watch.json).
    let mut builder = WebviewWindowBuilder::new(app, WATCH, WebviewUrl::External(url))
        .title("monte · watch")
        .title_bar_style(TitleBarStyle::Overlay)
        .hidden_title(true)
        .inner_size(width, height)
        .min_inner_size(240.0, 72.0)
        .always_on_top(true)
        .visible_on_all_workspaces(true)
        .minimizable(false)
        // The first click on a window of an app in the background is a click, not just a focus.
        .accept_first_mouse(true)
        .maximizable(false)
        .background_throttling(BackgroundThrottlingPolicy::Disabled);
    if let Ok(Some(monitor)) = app.primary_monitor() {
        let scale = monitor.scale_factor();
        let area = monitor.work_area();
        let right = (f64::from(area.position.x) + f64::from(area.size.width)) / scale;
        let top = f64::from(area.position.y) / scale;
        builder = builder.position(right - width - 16.0, top + 16.0);
    }
    let window = builder.build()?;
    hide_window_buttons(&window);
    Ok(())
}

/// Hides close, minimise and zoom: the window is closed with ⇧⌘M, ⌘W or
/// the menu bar item, and the buttons would sit on top of the status line.
#[cfg(target_os = "macos")]
fn hide_window_buttons(window: &tauri::WebviewWindow) {
    let Ok(pointer) = window.ns_window() else {
        return;
    };
    let pointer = pointer as usize;
    let _ = window.run_on_main_thread(move || {
        use objc2_app_kit::{NSWindow, NSWindowButton};
        // SAFETY: Tauri hands out the window's own NSWindow, alive while the
        // window is, and this runs on the main thread as AppKit requires.
        let ns_window = unsafe { &*(pointer as *const NSWindow) };
        for kind in [
            NSWindowButton::CloseButton,
            NSWindowButton::MiniaturizeButton,
            NSWindowButton::ZoomButton,
        ] {
            if let Some(button) = ns_window.standardWindowButton(kind) {
                button.setHidden(true);
            }
        }
    });
}

#[cfg(not(target_os = "macos"))]
fn hide_window_buttons(_window: &tauri::WebviewWindow) {}

/// A window of the main window's view choices and none of its preferences:
/// `?window` tells the console not to save them.
fn open_window(app: &AppHandle, hash: &str, title: &str) -> tauri::Result<()> {
    let n = WINDOWS.fetch_add(1, Ordering::Relaxed);
    let origin = &app.state::<Origin>().0;
    let url = format!("{origin}/?window={n}{hash}");
    let url = url
        .parse()
        .map_err(|_| tauri::Error::InvalidWebviewUrl("window"))?;
    WebviewWindowBuilder::new(app, format!("view-{n}"), WebviewUrl::External(url))
        .title(format!("{title} · monte"))
        .inner_size(1100.0, 760.0)
        .min_inner_size(480.0, 360.0)
        .background_throttling(BackgroundThrottlingPolicy::Disabled)
        .title_bar_style(TitleBarStyle::Overlay)
        .hidden_title(true)
        .traffic_light_position(TRAFFIC_LIGHTS)
        .build()?;
    Ok(())
}

/// The console's own bar is the title bar: the window buttons sit over the
/// top of its navigation, on the centre line of the bar's 46 points
/// (`.shell--titlebar` in shell.css), with the back and forward arrows and search.
pub const TRAFFIC_LIGHTS: tauri::LogicalPosition<f64> = tauri::LogicalPosition { x: 18.0, y: 25.5 };

fn severity_dot(severity: Option<&str>) -> &'static str {
    match severity {
        Some("critical") => "🔴",
        Some("warning") => "🟡",
        Some("frozen") => "⚪",
        _ => "🟢",
    }
}

fn show_signal(app: &AppHandle, signal: &Signal) {
    if let Some(window) = app.get_webview_window(MAIN) {
        let _ = window.set_badge_count((signal.open > 0).then_some(i64::from(signal.open)));
    }
    let Some(tray) = app.tray_by_id(TRAY) else {
        return;
    };
    // Quiet while all is well: the item only speaks up when something is wrong.
    let title = match signal.dot.as_deref() {
        Some("frozen") => Some(severity_dot(Some("frozen")).to_string()),
        Some(dot) if signal.open > 0 => {
            Some(format!("{} {}", severity_dot(Some(dot)), signal.open))
        }
        _ => None,
    };
    let _ = tray.set_title(title);
    let _ = tray.set_tooltip(Some(format!("monte · {}", signal.headline)));
    match tray_menu(app, signal) {
        Ok(menu) => {
            let _ = tray.set_menu(Some(menu));
        }
        Err(error) => eprintln!("monte: menu bar item not updated: {error}"),
    }
}

fn tunnel_line(app: &AppHandle) -> String {
    let status = app.state::<Tunnel>().status();
    match status.phase {
        Phase::Up => format!("Tunnel open · {}", status.host),
        Phase::Connecting => format!("Opening the tunnel to {}…", status.host),
        Phase::Down => format!("Tunnel down · {}", status.host),
        Phase::Unset => "No connection set".into(),
        Phase::Direct => format!("Backend {}", status.detail),
    }
}

pub fn tray_menu(app: &AppHandle, signal: &Signal) -> tauri::Result<Menu<Wry>> {
    let menu = Menu::new(app)?;
    menu.append(&MenuItem::with_id(
        app,
        "headline",
        &signal.headline,
        false,
        None::<&str>,
    )?)?;
    if !signal.strategies.is_empty() {
        menu.append(&PredefinedMenuItem::separator(app)?)?;
        for line in &signal.strategies {
            let label = format!(
                "{}  {}   {}",
                severity_dot(Some(&line.severity)),
                line.name,
                line.pnl
            );
            menu.append(&MenuItem::with_id(
                app,
                format!("{STRATEGY_PREFIX}{}", line.id),
                label,
                true,
                None::<&str>,
            )?)?;
        }
    }
    menu.append(&PredefinedMenuItem::separator(app)?)?;
    menu.append(&MenuItem::with_id(
        app,
        "tunnel",
        tunnel_line(app),
        false,
        None::<&str>,
    )?)?;
    menu.append(&MenuItem::with_id(
        app,
        CONNECTION_ID,
        "Connection…",
        true,
        None::<&str>,
    )?)?;
    menu.append(&PredefinedMenuItem::separator(app)?)?;
    // Toggles: the menu is rebuilt only when the fleet changes, so they cannot say which way.
    menu.append(&MenuItem::with_id(
        app,
        drawer::DRAWER_ID,
        "Drawer",
        true,
        None::<&str>,
    )?)?;
    menu.append(&MenuItem::with_id(
        app,
        WATCH_ID,
        "Watch window",
        true,
        None::<&str>,
    )?)?;
    menu.append(&MenuItem::with_id(
        app,
        OPEN_ID,
        "Open monte",
        true,
        Some(TOGGLE_ACCELERATOR),
    )?)?;
    menu.append(&PredefinedMenuItem::quit(app, Some("Quit monte"))?)?;
    Ok(menu)
}

/// The menu bar item, before the console has said anything.
pub fn build_tray(app: &AppHandle) -> tauri::Result<()> {
    let icon = tauri::image::Image::from_bytes(include_bytes!("../icons/tray.png"))?;
    let waiting = Signal {
        headline: "Connecting…".into(),
        dot: None,
        open: 0,
        strategies: Vec::new(),
    };
    TrayIconBuilder::with_id(TRAY)
        .icon_templated(icon)
        .tooltip("monte")
        .menu(&tray_menu(app, &waiting)?)
        .show_menu_on_left_click(true)
        .build(app)?;
    Ok(())
}

/// Brings the main window forward, on `hash` if given (a console route).
pub fn show_main(app: &AppHandle, hash: Option<&str>) {
    let Some(window) = app.get_webview_window(MAIN) else {
        return;
    };
    let _ = window.unminimize();
    let _ = window.show();
    let _ = window.set_focus();
    if let Some(hash) = hash
        && let Ok(quoted) = serde_json::to_string(hash)
    {
        let _ = window.eval(format!("window.location.hash = {quoted}"));
    }
}

/// The global shortcut: hides monte if it is in front, brings it back otherwise.
pub fn toggle_main(app: &AppHandle) {
    let Some(window) = app.get_webview_window(MAIN) else {
        return;
    };
    let in_front = window.is_visible().unwrap_or(false) && window.is_focused().unwrap_or(false);
    if in_front {
        let _ = window.hide();
    } else {
        show_main(app, None);
    }
}

/// A strategy id as the console's router writes it in a route.
pub fn strategy_hash(id: &str) -> String {
    let mut out = String::from("#/strategy/");
    for byte in id.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strategy_routes_match_the_console_router() {
        // encodeURIComponent("Strategy:kuru2_wethusdc_00003")
        assert_eq!(
            strategy_hash("Strategy:kuru2_wethusdc_00003"),
            "#/strategy/Strategy%3Akuru2_wethusdc_00003"
        );
        assert!(crate::server::valid_hash(&strategy_hash("a b\"c")));
    }
}
