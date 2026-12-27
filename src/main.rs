// No console window beside the panel. Tests print to one.
#![cfg_attr(all(windows, not(test)), windows_subsystem = "windows")]

mod config;
mod ffmpeg;
mod meta;
mod recorder;
mod spectrum;
mod streamer;
mod ui;

// The parts that depend on the system, with the same names and interface on each.
#[cfg(unix)]
mod mpris;
#[cfg(unix)]
mod pw;
#[cfg(unix)]
mod tray;
#[cfg(windows)]
#[path = "win/media.rs"]
mod mpris;
#[cfg(windows)]
#[path = "win/audio.rs"]
mod pw;
#[cfg(windows)]
#[path = "win/tray.rs"]
mod tray;

fn main() -> iced::Result {
    // Mesa's Vulkan for the CPU (lavapipe) would be taken for a GPU; see wgpu in Cargo.toml.
    #[cfg(target_os = "linux")]
    if std::env::var_os("VK_LOADER_DRIVERS_DISABLE").is_none() {
        // SAFETY: no other thread runs yet.
        unsafe { std::env::set_var("VK_LOADER_DRIVERS_DISABLE", "*lvp*") };
    }
    ui::run()
}
