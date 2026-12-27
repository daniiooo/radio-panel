//! The tray icon on Linux (StatusNotifierItem). `win/tray.rs` has the same interface.

use iced::futures::channel::mpsc;
use ksni::TrayMethods;

use crate::ui::{Message, tray_pixels};

pub type Handle = ksni::Handle<PanelTray>;

pub struct PanelTray {
    pub tx: mpsc::Sender<Message>,
    pub live: bool,
    pub wanted: bool,
    pub status: String,
}

impl PanelTray {
    pub async fn spawn(self) -> Result<Handle, ksni::Error> {
        TrayMethods::spawn(self).await
    }

    fn item(label: &str, message: Message) -> ksni::MenuItem<Self> {
        ksni::menu::StandardItem {
            label: label.into(),
            activate: Box::new(move |tray: &mut Self, _| drop(tray.tx.try_send(message.clone()))),
            ..Default::default()
        }
        .into()
    }
}

impl ksni::Tray for PanelTray {
    fn id(&self) -> String {
        "radio-panel".into()
    }

    fn title(&self) -> String {
        "Radio Panel".into()
    }

    fn icon_pixmap(&self) -> Vec<ksni::Icon> {
        let data = tray_pixels(self.live).into_iter().flat_map(|[red, green, blue, alpha]| [alpha, red, green, blue]).collect();
        vec![ksni::Icon { width: 64, height: 64, data }]
    }

    fn tool_tip(&self) -> ksni::ToolTip {
        ksni::ToolTip { title: format!("Radio Panel - {}", self.status), ..Default::default() }
    }

    fn activate(&mut self, _x: i32, _y: i32, _xdg_token: Option<String>) {
        let _ = self.tx.try_send(Message::ToggleMain);
    }

    fn menu(&self) -> Vec<ksni::MenuItem<Self>> {
        vec![
            Self::item(if self.wanted { "Stop streaming" } else { "Go Live" }, Message::ToggleLive),
            Self::item("Show / Hide", Message::ToggleMain),
            Self::item("Quit", Message::Quit),
        ]
    }
}
