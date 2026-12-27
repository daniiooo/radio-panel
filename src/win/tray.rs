//! The tray icon on Windows, with the interface of `tray.rs`. The icon belongs to the
//! thread that made it, which has to run a message loop; changes reach it over a channel.

use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Duration;

use iced::futures::channel::{mpsc, oneshot};
use tray_icon::menu::{Menu, MenuEvent, MenuItem};
use tray_icon::{Icon, MouseButton, MouseButtonState, TrayIcon, TrayIconBuilder, TrayIconEvent};
use windows::Win32::UI::WindowsAndMessaging::{DispatchMessageW, GetMessageW, MSG, SetTimer, TranslateMessage};

use crate::ui::{Message, tray_pixels};

pub struct PanelTray {
    pub tx: mpsc::Sender<Message>,
    pub live: bool,
    pub wanted: bool,
    pub status: String,
}

enum Request {
    Update(Box<dyn FnOnce(&mut PanelTray) + Send>),
    /// Remove the icon, then answer.
    Shutdown(Sender<()>),
}

#[derive(Clone)]
pub struct Handle(Sender<Request>);

impl Handle {
    pub async fn update(&self, change: impl FnOnce(&mut PanelTray) + Send + 'static) {
        let _ = self.0.send(Request::Update(Box::new(change)));
    }

    /// Waits here, not in the future: an icon whose process has ended stays in the
    /// tray until the mouse passes over it.
    pub fn shutdown(&self) -> impl Future<Output = ()> + use<> {
        let (tx, rx) = channel();
        if self.0.send(Request::Shutdown(tx)).is_ok() {
            let _ = rx.recv_timeout(Duration::from_secs(1));
        }
        std::future::ready(())
    }
}

/// How often the thread looks for requests, in ms. A timer, because a message posted
/// to the thread is lost while the menu is open.
const POLL: u32 = 100;

impl PanelTray {
    pub async fn spawn(self) -> Result<Handle, String> {
        let (tx, rx) = channel();
        let (ready, started) = oneshot::channel();
        std::thread::spawn(move || self.run(rx, ready));
        started.await.map_err(|error| error.to_string())??;
        Ok(Handle(tx))
    }

    fn icon(&self) -> Option<Icon> {
        Icon::from_rgba(tray_pixels(self.live).concat(), 64, 64).ok()
    }

    fn build(&self, toggle: &MenuItem) -> Result<TrayIcon, String> {
        let menu = Menu::new();
        let show = MenuItem::with_id("show", "Show / Hide", true, None);
        let quit = MenuItem::with_id("quit", "Quit", true, None);
        menu.append_items(&[toggle, &show, &quit]).map_err(|error| error.to_string())?;
        let tx = self.tx.clone();
        MenuEvent::set_event_handler(Some(Arc::new(move |event: MenuEvent| {
            let message = match event.id.as_ref() {
                "live" => Message::ToggleLive,
                "show" => Message::ToggleMain,
                _ => Message::Quit,
            };
            let _ = tx.clone().try_send(message);
        })));
        let tx = self.tx.clone();
        TrayIconEvent::set_event_handler(Some(move |event| {
            if let TrayIconEvent::Click { button: MouseButton::Left, button_state: MouseButtonState::Up, .. } = event {
                let _ = tx.clone().try_send(Message::ToggleMain);
            }
        }));
        let mut builder = TrayIconBuilder::new().with_menu(Box::new(menu)).with_menu_on_left_click(false);
        if let Some(icon) = self.icon() {
            builder = builder.with_icon(icon);
        }
        builder.build().map_err(|error| error.to_string())
    }

    fn run(mut self, rx: Receiver<Request>, ready: oneshot::Sender<Result<(), String>>) {
        let toggle = MenuItem::with_id("live", "Go Live", true, None);
        let tray = match self.build(&toggle) {
            Ok(tray) => tray,
            Err(error) => return drop(ready.send(Err(error))),
        };
        let _ = ready.send(Ok(()));
        // SAFETY: plain calls for this thread's own message queue.
        unsafe { SetTimer(None, 0, POLL, None) };
        let mut message = MSG::default();
        while unsafe { GetMessageW(&mut message, None, 0, 0) }.0 > 0 {
            for request in rx.try_iter() {
                match request {
                    Request::Update(change) => change(&mut self),
                    Request::Shutdown(done) => {
                        drop(tray);
                        let _ = done.send(());
                        return;
                    }
                }
                toggle.set_text(if self.wanted { "Stop streaming" } else { "Go Live" });
                let _ = tray.set_icon(self.icon());
                // Windows takes 127 characters and an end mark, which `tray_icon` leaves out
                // of a longer text.
                let tooltip: String = format!("Radio Panel - {}", self.status).chars().take(120).collect();
                let _ = tray.set_tooltip(Some(tooltip));
            }
            unsafe {
                let _ = TranslateMessage(&message);
                DispatchMessageW(&message);
            }
        }
    }
}
