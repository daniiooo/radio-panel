//! The audio layer on Windows, with the interface of `pw.rs`. An application cannot
//! add an output there, so the stream is what plays on one chosen output (WASAPI
//! loopback). One thread captures it, hands it to each running ffmpeg and plays it on
//! the monitor output.

use std::collections::VecDeque;
use std::io::Write;
use std::process::{Child, Command as Process, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, SyncSender, channel, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use wasapi::{AudioCaptureClient, AudioClient, AudioRenderClient, DeviceEnumerator, Direction, SampleType, StreamMode, WasapiError, WaveFormat};

pub enum Command {
    /// Id of the output to stream from; empty for none.
    Source(String),
    /// Volume of the stream in percent; the monitor follows it.
    StreamVolume(u32),
    /// Volume of the monitor in percent.
    LocalVolume(u32),
    Monitor(bool),
    /// Id of the output for the monitor; empty for the default output.
    Output(String),
    Quit,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// The source is being captured.
    Ready,
    StreamVolume(u32),
    LocalVolume(u32),
    /// All outputs as (id, name), and the one the monitor plays to now.
    Outputs { sinks: Vec<(String, String)>, current: Option<String> },
    /// Stream audio for the spectrum: mono, `CAPTURE_RATE`, -1.0..=1.0.
    Samples(Vec<f32>),
    /// The source cannot be captured. It is tried again every `REFRESH`; `Ready`
    /// follows once it works.
    Failed(String),
}

pub struct Handle {
    tx: Sender<Command>,
    thread: Option<JoinHandle<()>>,
}

impl Handle {
    pub fn send(&self, command: Command) {
        let _ = self.tx.send(command);
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.send(Command::Quit);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Sample rate of the captured audio; Windows converts from the device's own.
pub const CAPTURE_RATE: u32 = 48000;
/// Stereo, 32-bit float.
const FRAME: usize = 8;
/// How often the devices are polled; their buffers hold much more.
const POLL: Duration = Duration::from_millis(10);
const BUFFER: Duration = Duration::from_millis(500);
/// How often the list of outputs is read and a missing one is tried again.
const REFRESH: Duration = Duration::from_secs(2);
/// Audio the monitor starts with, and the most it may hold. The two devices run on
/// different clocks: past the limit a packet is left out, at zero it starts afresh.
const CUSHION: usize = CAPTURE_RATE as usize * 60 / 1000;
const MAX_LAG: usize = CAPTURE_RATE as usize * 150 / 1000;
/// Packets (of about 10 ms) kept for an ffmpeg that does not read, as while the
/// upload hangs. Later ones are dropped.
const BACKLOG: usize = 500;

/// Name of this panel for the single-instance lock.
pub fn sink_name() -> String {
    std::env::var("RADIO_PANEL_SINK").ok().filter(|s| !s.is_empty()).unwrap_or_else(|| "radio".into())
}

/// The same scale as on Linux: 79% is linear 0.5.
fn percent_to_linear(percent: u32) -> f32 {
    (percent as f32 / 100.0).powi(3)
}

/// The pid of a running ffmpeg and the way to it.
type Input = (u32, SyncSender<Arc<[u8]>>);
/// `None` while nothing is captured.
static INPUTS: Mutex<Option<Vec<Input>>> = Mutex::new(None);

/// Start `ffmpeg` with the stream audio on its standard input. The input ends with
/// the capture, with `end_input` and with the panel, and ffmpeg ends with it.
pub fn feed(ffmpeg: &mut Process) -> std::io::Result<Child> {
    if INPUTS.lock().unwrap().is_none() {
        return Err(std::io::Error::other("no stream output"));
    }
    let mut child = ffmpeg.stdin(Stdio::piped()).spawn()?;
    let (tx, rx) = sync_channel::<Arc<[u8]>>(BACKLOG);
    if let Some(mut stdin) = child.stdin.take() {
        std::thread::spawn(move || {
            for packet in rx {
                if stdin.write_all(&packet).is_err() {
                    break;
                }
            }
        });
    }
    if let Some(inputs) = &mut *INPUTS.lock().unwrap() {
        inputs.push((child.id(), tx));
    }
    Ok(child)
}

/// End the input of the ffmpeg `pid`: it finishes its output and exits.
pub fn end_input(pid: u32) {
    if let Some(inputs) = &mut *INPUTS.lock().unwrap() {
        inputs.retain(|(id, _)| *id != pid);
    }
}

fn broadcast(packet: Arc<[u8]>) {
    if let Some(inputs) = &mut *INPUTS.lock().unwrap() {
        inputs.retain(|(_, tx)| !matches!(tx.try_send(packet.clone()), Err(std::sync::mpsc::TrySendError::Disconnected(_))));
    }
}

/// `bytes` (32-bit float samples) at `gain`.
fn scaled(bytes: &[u8], gain: f32) -> Vec<u8> {
    bytes.as_chunks::<4>().0.iter().flat_map(|sample| (f32::from_le_bytes(*sample) * gain).to_le_bytes()).collect()
}

fn mono(bytes: &[u8]) -> Vec<f32> {
    let sample = |bytes: &[u8]| f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    bytes.as_chunks::<FRAME>().0.iter().map(|frame| (sample(&frame[..4]) + sample(&frame[4..])) / 2.0).collect()
}

fn open(enumerator: &DeviceEnumerator, id: &str, direction: Direction) -> Result<AudioClient, WasapiError> {
    let mut client = enumerator.get_device(id)?.get_iaudioclient()?;
    let format = WaveFormat::new(32, 32, SampleType::Float, CAPTURE_RATE as usize, 2, None);
    let mode = StreamMode::PollingShared { autoconvert: true, buffer_duration_hns: BUFFER.as_nanos() as i64 / 100 };
    client.initialize_client(&format, direction, mode, None)?;
    Ok(client)
}

/// An output that is being played to.
struct Player {
    id: String,
    client: AudioClient,
    render: AudioRenderClient,
}

impl Player {
    fn open(enumerator: &DeviceEnumerator, id: &str) -> Result<Player, WasapiError> {
        let client = open(enumerator, id, Direction::Render)?;
        let render = client.get_audiorenderclient()?;
        client.start_stream()?;
        Ok(Player { id: id.to_string(), client, render })
    }

    /// Fill the buffer with silence.
    fn silence(&self) -> Result<(), WasapiError> {
        let frames = self.client.get_available_space_in_frames()? as usize;
        self.render.write_to_device(&vec![0; frames * FRAME], None)
    }

    fn play(&self, bytes: &[u8]) -> Result<(), WasapiError> {
        let waiting = self.client.get_current_padding()? as usize;
        if waiting > MAX_LAG {
            return Ok(());
        }
        if waiting == 0 {
            self.render.write_to_device(&[0; CUSHION * FRAME], None)?;
        }
        let space = self.client.get_available_space_in_frames()? as usize * FRAME;
        self.render.write_to_device(&bytes[..bytes.len().min(space)], None)
    }
}

/// The source. A loopback capture delivers nothing while nothing plays, and ffmpeg
/// would stop sending; so silence is played on the source all the time.
struct Capture {
    client: AudioClient,
    capture: AudioCaptureClient,
    keep_awake: Player,
}

impl Capture {
    fn open(enumerator: &DeviceEnumerator, id: &str) -> Result<Capture, WasapiError> {
        let keep_awake = Player::open(enumerator, id)?;
        // Capturing from an output is what makes it a loopback.
        let client = open(enumerator, id, Direction::Capture)?;
        let capture = client.get_audiocaptureclient()?;
        client.start_stream()?;
        Ok(Capture { client, capture, keep_awake })
    }

    /// What was played since the last call.
    fn read(&self) -> Result<Vec<u8>, WasapiError> {
        self.keep_awake.silence()?;
        let mut bytes = VecDeque::new();
        while self.capture.get_next_packet_size()?.is_some_and(|frames| frames > 0) {
            self.capture.read_from_device_to_deque(&mut bytes)?;
        }
        Ok(bytes.into())
    }
}

impl Drop for Capture {
    fn drop(&mut self) {
        let _ = self.client.stop_stream();
    }
}

struct Engine<F> {
    on_event: F,
    source: String,
    output: String,
    monitor: bool,
    stream_volume: u32,
    local_volume: u32,
    capture: Option<Capture>,
    player: Option<Player>,
    refresh_at: Instant,
    /// The outage was reported: one `Failed` each.
    failed: bool,
    outputs: Option<Event>,
}

impl<F: Fn(Event)> Engine<F> {
    fn run(mut self, rx: Receiver<Command>) {
        let _ = wasapi::initialize_mta();
        loop {
            match rx.recv_timeout(POLL) {
                Ok(Command::Quit) | Err(RecvTimeoutError::Disconnected) => break,
                Ok(command) => self.command(command),
                Err(RecvTimeoutError::Timeout) => {}
            }
            if Instant::now() >= self.refresh_at {
                self.refresh_at = Instant::now() + REFRESH;
                // A capture that runs is not stopped because the list could not be read.
                if let Err(error) = self.refresh()
                    && self.capture.is_none()
                {
                    self.fail(&error);
                }
            }
            self.pass_on();
        }
        *INPUTS.lock().unwrap() = None;
    }

    fn command(&mut self, command: Command) {
        match command {
            Command::Source(id) if id != self.source => {
                self.source = id;
                self.stop_capture();
                self.failed = false;
            }
            Command::Source(_) | Command::Quit => return,
            Command::StreamVolume(percent) => return self.stream_volume = percent,
            Command::LocalVolume(percent) => return self.local_volume = percent,
            Command::Monitor(on) => self.monitor = on,
            Command::Output(id) => self.output = id,
        }
        self.refresh_at = Instant::now();
    }

    fn stop_capture(&mut self) {
        self.capture = None;
        *INPUTS.lock().unwrap() = None;
    }

    fn fail(&mut self, error: &WasapiError) {
        self.stop_capture();
        if !self.failed {
            self.failed = true;
            (self.on_event)(Event::Failed(error.to_string()));
        }
    }

    /// Open what should be open and is not, and report the outputs.
    fn refresh(&mut self) -> Result<(), WasapiError> {
        let enumerator = DeviceEnumerator::new()?;
        let devices = enumerator.get_device_collection(Direction::Render)?;
        // One that goes away meanwhile is left out.
        let mut sinks: Vec<_> = devices.into_iter().flatten().filter_map(|device| Some((device.get_id().ok()?, device.get_friendlyname().ok()?))).collect();
        sinks.sort_by(|a, b| a.1.cmp(&b.1));

        let default = || enumerator.get_default_device(Direction::Render).and_then(|device| device.get_id()).unwrap_or_default();
        let target = if self.output.is_empty() { default() } else { self.output.clone() };
        // Playing the stream on its own source would feed back.
        let target = Some(target).filter(|id| self.monitor && !self.source.is_empty() && !id.is_empty() && *id != self.source);
        if self.player.as_ref().map(|player| &player.id) != target.as_ref() {
            // An output that is unplugged or in use is tried again at the next refresh.
            self.player = target.and_then(|id| Player::open(&enumerator, &id).ok());
            if self.player.is_some() {
                (self.on_event)(Event::LocalVolume(self.local_volume));
            }
        }
        let outputs = Event::Outputs { sinks, current: self.player.as_ref().map(|player| player.id.clone()) };
        if self.outputs.as_ref() != Some(&outputs) {
            self.outputs = Some(outputs.clone());
            (self.on_event)(outputs);
        }

        if self.capture.is_none() && !self.source.is_empty() {
            self.capture = Some(Capture::open(&enumerator, &self.source)?);
            *INPUTS.lock().unwrap() = Some(Vec::new());
            self.failed = false;
            (self.on_event)(Event::Ready);
            (self.on_event)(Event::StreamVolume(self.stream_volume));
        }
        Ok(())
    }

    fn pass_on(&mut self) {
        let Some(capture) = &self.capture else { return };
        let bytes = match capture.read() {
            Ok(bytes) if bytes.is_empty() => return,
            Ok(bytes) => scaled(&bytes, percent_to_linear(self.stream_volume)),
            Err(error) => return self.fail(&error),
        };
        if let Some(player) = &self.player
            && player.play(&scaled(&bytes, percent_to_linear(self.local_volume))).is_err()
        {
            self.player = None;
        }
        (self.on_event)(Event::Samples(mono(&bytes)));
        broadcast(bytes.into());
    }
}

/// The source, the monitor output and the volumes come as commands: Windows does not
/// remember them. `_sink` is only used on Linux.
pub fn spawn(_sink: &str, on_event: impl Fn(Event) + Send + 'static) -> Handle {
    let (tx, rx) = channel();
    let thread = std::thread::spawn(move || {
        let engine = Engine {
            on_event,
            source: String::new(),
            output: String::new(),
            monitor: false,
            stream_volume: 100,
            local_volume: 100,
            capture: None,
            player: None,
            refresh_at: Instant::now(),
            failed: false,
            outputs: None,
        };
        engine.run(rx);
    });
    Handle { tx, thread: Some(thread) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn samples_scaled_and_mixed() {
        let bytes: Vec<u8> = [0.5f32, -0.25, 1.0, 0.0].iter().flat_map(|sample| sample.to_le_bytes()).collect();
        assert_eq!(mono(&bytes), [0.125, 0.5]);
        assert_eq!(mono(&scaled(&bytes, 0.5)), [0.0625, 0.25]);
        assert_eq!((percent_to_linear(100), percent_to_linear(50), percent_to_linear(0)), (1.0, 0.125, 0.0));
    }

    /// The panel's own recording command, fed by hand: without a source it does not
    /// start; `terminate` ends the input and ffmpeg finishes the file with all of it.
    #[test]
    fn ffmpeg_gets_the_audio_and_finishes_its_file() {
        let file = std::env::temp_dir().join(format!("radio-panel-test-feed-{}.mp3", std::process::id()));
        let config = crate::config::Config::load(std::path::Path::new("Z:/nonexistent/radio-panel-test.conf")).unwrap();
        let args = crate::recorder::command(&config, "unused", &file);
        let start = || crate::ffmpeg::start(Process::new(&args[0]).args(&args[1..]));
        let refused = start().unwrap_err().to_string();
        assert_eq!(crate::ffmpeg::classify_diagnostic(&format!("ffmpeg error: could not start: {refused}"), ""), ("no stream output; choose one under Settings", false));

        // Nor does a recording, which leaves no files behind.
        let folder = file.with_extension("d");
        let _ = std::fs::remove_dir_all(&folder);
        let mut recording = config.clone();
        recording.set("recording", "enabled", "true");
        recording.set("recording", "folder", folder.to_str().unwrap());
        let (tx, statuses) = channel();
        let recorder = crate::recorder::spawn("unused", move |status| drop(tx.send(status)));
        recorder.send(crate::recorder::Command::Start(Box::new(recording)));
        assert_eq!(statuses.recv_timeout(Duration::from_secs(5)).unwrap(), "Recording failed");
        drop(recorder);
        assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 0);
        let _ = std::fs::remove_dir_all(&folder);

        *INPUTS.lock().unwrap() = Some(Vec::new());
        let mut child = start().unwrap();
        // Two seconds in packets of 10 ms.
        for _ in 0..200 {
            broadcast(vec![0; 480 * FRAME].into());
        }
        crate::ffmpeg::terminate(&mut child, Duration::from_secs(20));
        assert!(child.wait().unwrap().success());
        // 192 kbit/s is 24000 bytes a second.
        let size = std::fs::metadata(&file).unwrap().len();
        assert!((47_000..52_000).contains(&size), "{size}");
        *INPUTS.lock().unwrap() = None;
        let _ = std::fs::remove_file(&file);
    }
}
