//! The drawer: a small monte that lives on an edge of the screen, folded to
//! a tab or opened into a panel. Its page decides where it goes (dragging,
//! sticking to edges, the spring that settles it: `src/lib/drawerMotion.ts`);
//! this side measures the screens and moves the window, in screen points from
//! the top left of the main screen, the same space as a pointer's screenX/Y.
//!
//! The window is moved with one native call per frame, size and position
//! together, so a tab turning a corner never shows half a move. It is
//! borderless and transparent: the page draws the tab, the panel and, on a
//! screen with a camera notch, the island around it. It floats at the menu
//! bar's level so it can sit over the menu bar, in the notch.

use std::sync::mpsc;
use std::time::Duration;

use serde_json::{Value, json};
use tauri::utils::config::BackgroundThrottlingPolicy;
use tauri::{AppHandle, Manager, WebviewUrl, WebviewWindowBuilder};

use crate::native::Origin;
use crate::server::Place;

pub const DRAWER: &str = "drawer";
pub const DRAWER_ID: &str = "drawer";

/// Opens the drawer, or closes it if it is open.
pub fn toggle(app: &AppHandle) {
    if let Some(window) = app.get_webview_window(DRAWER) {
        let _ = window.close();
        return;
    }
    if let Err(error) = open(app) {
        eprintln!("monte: drawer not opened: {error}");
    }
}

/// Created hidden: the page measures the screens, puts itself where it was
/// left, then asks to be shown, so it never appears in the wrong place.
fn open(app: &AppHandle) -> tauri::Result<()> {
    let origin = &app.state::<Origin>().0;
    let url = format!("{origin}/?window=drawer#/drawer");
    let url = url
        .parse()
        .map_err(|_| tauri::Error::InvalidWebviewUrl("drawer"))?;
    let window = WebviewWindowBuilder::new(app, DRAWER, WebviewUrl::External(url))
        .title("monte · drawer")
        .decorations(false)
        .transparent(true)
        .shadow(true)
        .inner_size(30.0, 132.0)
        .resizable(false)
        .minimizable(false)
        .maximizable(false)
        .always_on_top(true)
        .visible_on_all_workspaces(true)
        .skip_taskbar(true)
        // The first click on a window of an app in the background is a click, not just a focus.
        .accept_first_mouse(true)
        .visible(false)
        .background_throttling(BackgroundThrottlingPolicy::Disabled)
        .build()?;
    if let Ok(pointer) = window.ns_window() {
        let pointer = pointer as usize;
        let _ = window.run_on_main_thread(move || mac::float(pointer));
    }
    Ok(())
}

/// Runs `work` on the main thread, as AppKit requires, and waits for it.
fn on_main<T: Send + 'static>(
    app: &AppHandle,
    work: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let (tx, rx) = mpsc::channel();
    app.run_on_main_thread(move || {
        let _ = tx.send(work());
    })
    .ok()?;
    rx.recv_timeout(Duration::from_millis(500)).ok()
}

/// The usable area of every screen (without the menu bar and the Dock),
/// the camera notch of each (null where there is none) and the drawer's frame.
pub fn geometry(app: &AppHandle) -> Option<Value> {
    let window = app.get_webview_window(DRAWER)?;
    let pointer = window.ns_window().ok()? as usize;
    let (screens, notches, frame) = on_main(app, move || mac::geometry(pointer))??;
    Some(json!({ "screens": screens, "notches": notches, "frame": frame }))
}

pub fn place(app: &AppHandle, place: Place) {
    let Some(window) = app.get_webview_window(DRAWER) else {
        return;
    };
    let Ok(pointer) = window.ns_window() else {
        return;
    };
    let pointer = pointer as usize;
    let Place {
        frame,
        animate,
        show,
        shadow,
    } = place;
    // Waiting for the move to be done is what paces the page: it sends the
    // next frame when this one has been drawn, never a queue of stale ones.
    let _ = on_main(app, move || mac::set_frame(pointer, frame, animate, shadow));
    if show {
        let _ = window.show();
    }
}

#[cfg(target_os = "macos")]
mod mac {
    use objc2::MainThreadMarker;
    use objc2_app_kit::{NSScreen, NSStatusWindowLevel, NSWindow, NSWindowCollectionBehavior};
    use objc2_foundation::{NSPoint, NSRect, NSSize};

    use crate::server::Frame;

    /// AppKit measures up from the bottom of the main screen; the page measures down from its top.
    fn main_height(mtm: MainThreadMarker) -> f64 {
        NSScreen::screens(mtm)
            .iter()
            .next()
            .map(|screen| screen.frame().size.height)
            .unwrap_or(0.0)
    }

    fn to_page(rect: NSRect, main_height: f64) -> Frame {
        Frame {
            x: rect.origin.x,
            y: main_height - rect.origin.y - rect.size.height,
            w: rect.size.width,
            h: rect.size.height,
        }
    }

    /// At the menu bar's level, so it can sit over it in the notch; on every
    /// Space and beside full-screen apps; left out of Mission Control.
    pub fn float(pointer: usize) {
        // SAFETY: the drawer's own NSWindow, alive while its Tauri window is, used on the main thread.
        let window = unsafe { &*(pointer as *const NSWindow) };
        window.setLevel(NSStatusWindowLevel);
        window.setCollectionBehavior(
            window.collectionBehavior()
                | NSWindowCollectionBehavior::CanJoinAllSpaces
                | NSWindowCollectionBehavior::FullScreenAuxiliary
                | NSWindowCollectionBehavior::Stationary,
        );
    }

    /// The camera notch: the strip of the top edge between the two areas
    /// left free beside it, as tall as the inset it makes. None without one.
    fn notch(screen: &NSScreen, main_height: f64) -> Option<Frame> {
        let inset = screen.safeAreaInsets().top;
        if inset <= 0.0 {
            return None;
        }
        let frame = screen.frame();
        let left = screen.auxiliaryTopLeftArea().size.width;
        let right = screen.auxiliaryTopRightArea().size.width;
        let width = frame.size.width - left - right;
        if left <= 0.0 || right <= 0.0 || width <= 0.0 {
            return None;
        }
        Some(Frame {
            x: frame.origin.x + left,
            y: main_height - frame.origin.y - frame.size.height,
            w: width,
            h: inset,
        })
    }

    pub fn geometry(pointer: usize) -> Option<(Vec<Frame>, Vec<Option<Frame>>, Frame)> {
        let mtm = MainThreadMarker::new()?;
        let height = main_height(mtm);
        let all = NSScreen::screens(mtm);
        let screens = all.iter().map(|screen| to_page(screen.visibleFrame(), height)).collect();
        let notches = all.iter().map(|screen| notch(&screen, height)).collect();
        // SAFETY: as in `float`.
        let window = unsafe { &*(pointer as *const NSWindow) };
        Some((screens, notches, to_page(window.frame(), height)))
    }

    pub fn set_frame(pointer: usize, frame: Frame, animate: bool, shadow: Option<bool>) {
        let Some(mtm) = MainThreadMarker::new() else {
            return;
        };
        let height = main_height(mtm);
        let rect = NSRect::new(
            NSPoint::new(frame.x, height - frame.y - frame.h),
            NSSize::new(frame.w, frame.h),
        );
        // SAFETY: as above.
        let window = unsafe { &*(pointer as *const NSWindow) };
        window.setFrame_display_animate(rect, true, animate);
        if let Some(shadow) = shadow {
            window.setHasShadow(shadow);
        }
        // The shadow follows the page's shapes, which change with the frame.
        if window.hasShadow() {
            window.invalidateShadow();
        }
    }
}

#[cfg(not(target_os = "macos"))]
mod mac {
    use crate::server::Frame;
    pub fn float(_pointer: usize) {}
    pub fn geometry(_pointer: usize) -> Option<(Vec<Frame>, Vec<Option<Frame>>, Frame)> {
        None
    }
    pub fn set_frame(_pointer: usize, _frame: Frame, _animate: bool, _shadow: Option<bool>) {}
}
