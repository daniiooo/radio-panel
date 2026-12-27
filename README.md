# radio-panel

A small tray panel for live radio streaming on Linux with PipeWire and on Windows.
On Linux it provides an output named "Radio Stream" while it runs; on Windows it uses
an output you choose. Whatever plays into that output is sent to an Icecast-compatible
server through ffmpeg.

![The main window, live](docs/screenshot.png)

- Go live with MP3, Opus or Vorbis. A lost connection is retried; after 20 seconds without a way through, or when it keeps dropping, streaming stops.
- Track titles come from a UTF-8 text file or from a media player (MPRIS, on Windows its
  media session), and are sent to the server as stream metadata. Titles can also be typed by hand.
- Local monitor of the stream on any output device, with separate stream and monitor
  volumes.
- Spectrum display, silence warning and an upload-rate graph.
- Optional local recording, with a cue file and a tracklist.
- Starts hidden in the tray with `--hidden`, and can connect on start.

## Requirements

Linux:

- PipeWire with WirePlumber, and `ffmpeg` with the PulseAudio input and LAME
  (MP3), Opus and Vorbis encoders.
- A desktop with a StatusNotifierItem tray (KDE Plasma, or a tray extension).
- To build: a Rust toolchain (edition 2024), the PipeWire development files,
  `clang` and `pkg-config`.

Windows 10 (1809) or later. The Windows version is untested on a real Windows machine:
it has only been run under Wine.

- `ffmpeg.exe` with the LAME, Opus and Vorbis encoders, in `PATH` or in the folder of
  `radio-panel.exe`.
- To build: a Rust toolchain. From Linux, with `mingw-w64-gcc` and the Rust target
  `x86_64-pc-windows-gnu`: `cargo build --release --target x86_64-pc-windows-gnu`.

## Install

Builds for Linux and Windows (x86_64) are on the
[releases page](https://github.com/daniiooo/radio-panel/releases). To build it yourself:

```
cargo install --locked --git https://github.com/daniiooo/radio-panel
```

This puts the binary in `~/.cargo/bin/radio-panel`. For an application menu entry:

```
cat > ~/.local/share/applications/radio-panel.desktop <<EOF
[Desktop Entry]
Type=Application
Name=Radio Panel
Exec=$HOME/.cargo/bin/radio-panel
Icon=multimedia-volume-control
Categories=AudioVideo;Audio;
StartupNotify=false
EOF
```

## Usage

Route a player to "Radio Stream" once, for example in pavucontrol. WirePlumber
remembers that route and restores it each time the panel starts. Enter the server
under Settings and press Go Live.

On Windows, choose the output to stream from under Settings, "Stream from".
Everything that plays on it goes on stream, so take one that nothing else uses: a spare
line or HDMI output, or a virtual cable. Set the player to that output, and the monitor
to your headphones. A player that opens the output in exclusive mode cannot be
captured. Leave the volume of that output up in Windows: with some audio drivers it
also changes what is captured. Use the Stream slider instead.

Settings are stored in `~/.config/radio-panel.conf`, on Windows in
`%APPDATA%\radio-panel.conf`. The file holds the source password; on Linux it is
written with mode 0600.

The connection to the server is not encrypted, and while streaming the password is in
the command line of ffmpeg, where other users of the computer may see it.

Environment variables:

- `RADIO_PANEL_CONFIG`: use another config file.
- `RADIO_PANEL_SINK`: use another sink name instead of `radio`, for test runs.
- `RADIO_PANEL_TRACE=1`: print window and tray events.
- `ICED_BACKEND=tiny-skia`: draw with the CPU, as the panel does without a GPU. It takes much
  less memory.

## Tests

`cargo test` also runs live tests. They need `icecast`, `ffmpeg`, `python3` and
the PipeWire tools (`pactl`, `pw-cli`, `pw-link`, `pw-cat`, `pw-metadata`). They
use only `127.0.0.1` and their own null sinks, and play no audio to a real device.
On Windows the tests need only `ffmpeg`.

Notes on the PipeWire behavior the panel relies on are in
`docs/pipewire-notes.md`.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT), at your option.
