//! The stream to Icecast: one thread supervises ffmpeg. Commands go in over a channel,
//! events come out through a callback that runs on that thread.

use std::io::Read;
use std::process::{Child, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::config::Config;
use crate::ffmpeg;

#[derive(Default)]
pub struct Progress {
    linebuf: String,
    /// Log lines as ffmpeg wrote them, the last ones that fit in 2000 chars. They can hold credentials:
    /// classified as they are, scrubbed before they are shown.
    pub last_output: String,
    bytes: Option<u64>,
    time: f64,
}

#[derive(Debug, PartialEq)]
pub enum ProgressEvent {
    /// Upload rate in kbit/s.
    Rate(f64),
    /// ffmpeg completed a telemetry record: output is flowing.
    Record,
}

impl Progress {
    pub fn feed(&mut self, chunk: &str, now: f64) -> Vec<ProgressEvent> {
        self.linebuf.push_str(chunk);
        let mut events = Vec::new();
        while let Some(pos) = self.linebuf.find('\n') {
            let tail = self.linebuf.split_off(pos + 1);
            let line = std::mem::take(&mut self.linebuf);
            self.linebuf = tail;
            let line = line[..pos].trim();
            if line.is_empty() {
                continue;
            }
            let (key, value) = match line.find('=') {
                Some(eq) => (&line[..eq], &line[eq + 1..]),
                None => ("", ""),
            };
            let is_telemetry = line.contains('=') && !key.contains(' ');
            if is_telemetry {
                if key == "total_size" {
                    if !value.is_empty()
                        && value.chars().all(|c| c.is_ascii_digit())
                        && let Ok(size) = value.parse::<u64>()
                    {
                        if let Some(prev) = self.bytes
                            && now > self.time
                        {
                            let kbps = (size as f64 - prev as f64) * 8.0 / (now - self.time) / 1000.0;
                            events.push(ProgressEvent::Rate(kbps.max(0.0)));
                        }
                        self.bytes = Some(size);
                        self.time = now;
                    }
                } else if key == "progress" && (value == "continue" || value == "end") {
                    events.push(ProgressEvent::Record);
                }
            } else {
                self.last_output.push_str(line);
                self.last_output.push('\n');
                let count = self.last_output.chars().count();
                if count > 2000 {
                    let excess = count - 2000;
                    let last_cut = self.last_output.char_indices().nth(excess - 1).unwrap().0;
                    // Whole lines: half a URL would no longer be recognized and scrubbed.
                    let end = self.last_output[last_cut..].find('\n').map_or(0, |at| last_cut + at + 1);
                    self.last_output.drain(..end);
                }
            }
        }
        events
    }

    pub fn stalled(&self, now: f64) -> bool {
        self.bytes.is_some() && now - self.time > 1.5
    }
}

pub enum Command {
    /// Start streaming with this configuration. A running ffmpeg is kept: send `Stop`
    /// first to apply changed settings.
    GoLive(Box<Config>),
    Stop,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// The status line. `wanted` is false while off air and after giving up.
    State { text: String, live: bool, error: bool, wanted: bool },
    /// Upload rate in kbit/s; 0.0 while the upload is stalled.
    Rate(f64),
    /// Icecast is receiving the stream, or no longer is. A started ffmpeg is not proof;
    /// its first complete progress record is.
    Connected(bool),
    /// Scrubbed detail of the last failure; empty after a new go-live.
    Diagnostic(String),
}

enum Msg {
    Command(Command),
    Quit,
    /// Output of the ffmpeg run with this number.
    Output(u64, String),
    Exited(u64),
}

pub struct Handle {
    tx: Sender<Msg>,
    thread: Option<JoinHandle<()>>,
}

impl Handle {
    pub fn send(&self, command: Command) {
        let _ = self.tx.send(Msg::Command(command));
    }
}

impl Drop for Handle {
    /// Ends ffmpeg and the thread.
    fn drop(&mut self) {
        let _ = self.tx.send(Msg::Quit);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// `sink` is the sink whose monitor ffmpeg encodes.
pub fn spawn(sink: &str, on_event: impl Fn(Event) + Send + 'static) -> Handle {
    let (tx, rx) = channel();
    let supervisor = Supervisor {
        sink: sink.to_string(),
        on_event,
        tx: tx.clone(),
        clock: Instant::now(),
        config: None,
        want_live: false,
        connected: false,
        connected_at: Instant::now(),
        on_air: false,
        flowing_at: Instant::now(),
        drops: 0,
        retry_at: None,
        child: None,
        run: 0,
        started: Instant::now(),
        progress: Progress::default(),
    };
    Handle { tx, thread: Some(std::thread::spawn(move || supervisor.run(rx))) }
}

const RETRY: Duration = Duration::from_secs(3);
/// Streaming stops once nothing has reached the server for this long. Longer than the
/// 11 s Icecast holds the mount of a source it lost, so a short drop recovers.
const GIVE_UP: Duration = Duration::from_secs(20);
/// An upload that hangs this long is dropped for a new connection. Not sooner: until
/// the server lets go of the mount the old connection can resume, a new one is refused.
const STUCK: Duration = Duration::from_secs(5);
/// Streaming stops at this many drops in a row with less than `SETTLED` on air before
/// each, so a bad network does not keep taking the mount from whoever fills in.
const MAX_DROPS: u32 = 3;
const SETTLED: Duration = Duration::from_secs(5 * 60);
/// ffmpeg sends audio without waiting for the server's answer, so a run counts as
/// connected only after this long: a refused one ends sooner (measured: under 0.5 s
/// against a local Icecast and a proxying ingest server). A later refusal counts as a
/// drop, see `MAX_DROPS`.
const REFUSED_WITHIN: Duration = Duration::from_secs(1);
const STALL_PERIOD: Duration = Duration::from_secs(1);
/// A run that was connected this long had a working encoder, password and mount, so
/// its end is a lost connection and is retried whatever ffmpeg printed. Raise this if
/// a server takes longer to refuse.
const STABLE_RUN: Duration = Duration::from_secs(10);

struct Supervisor<F> {
    sink: String,
    on_event: F,
    tx: Sender<Msg>,
    /// Zero of the time `progress` is fed.
    clock: Instant,
    config: Option<Box<Config>>,
    want_live: bool,
    connected: bool,
    /// When `connected` last became true.
    connected_at: Instant,
    /// A run since the last go-live lasted `STABLE_RUN`: the settings work.
    on_air: bool,
    /// When audio last reached the server; the go-live before that.
    flowing_at: Instant,
    /// Lost connections since one last held for `SETTLED`, or since the go-live.
    drops: u32,
    retry_at: Option<Instant>,
    child: Option<Child>,
    /// Number of the current ffmpeg run; output of earlier runs is dropped.
    run: u64,
    started: Instant,
    progress: Progress,
}

impl<F: Fn(Event)> Supervisor<F> {
    fn run(mut self, rx: Receiver<Msg>) {
        let mut stall_check = Instant::now() + STALL_PERIOD;
        loop {
            let deadline = self.retry_at.map_or(stall_check, |retry| retry.min(stall_check));
            match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(Msg::Command(Command::GoLive(config))) => self.go_live(config),
                Ok(Msg::Command(Command::Stop)) => self.stop(),
                Ok(Msg::Output(run, chunk)) if run == self.run => self.output(&chunk),
                Ok(Msg::Exited(run)) if run == self.run => self.exited(),
                Ok(Msg::Output(..) | Msg::Exited(..)) | Err(RecvTimeoutError::Timeout) => {}
                Ok(Msg::Quit) | Err(RecvTimeoutError::Disconnected) => break,
            }
            let now = Instant::now();
            if self.retry_at.is_some_and(|at| now >= at) {
                self.retry_at = None;
                if self.want_live {
                    self.start();
                }
            }
            if now >= stall_check {
                stall_check = now + STALL_PERIOD;
                // ffmpeg blocks on socket backpressure, so progress going quiet means
                // the upload has stalled.
                if self.want_live && self.child.is_some() && self.progress.stalled(self.clock.elapsed().as_secs_f64()) {
                    (self.on_event)(Event::Rate(0.0));
                }
                if self.want_live && self.flowing_at.elapsed() >= GIVE_UP {
                    self.give_up();
                } else if self.connected && self.flowing_at.elapsed() >= STUCK {
                    self.run_ended();
                    self.end_process();
                    self.schedule_retry("upload timeout: the connection stopped taking audio");
                }
            }
        }
        self.end_process();
    }

    fn state(&self, text: impl Into<String>, live: bool, error: bool) {
        (self.on_event)(Event::State { text: text.into(), live, error, wanted: self.want_live });
    }

    fn set_connected(&mut self, connected: bool) {
        if self.connected != connected {
            self.connected = connected;
            if connected {
                self.connected_at = Instant::now();
            }
            (self.on_event)(Event::Connected(connected));
        }
    }

    fn go_live(&mut self, config: Box<Config>) {
        self.retry_at = None;
        let missing = if config.get("server", "host").trim().is_empty() {
            Some("No server host configured")
        } else if config.get("server", "mount").trim().trim_start_matches('/').is_empty() {
            Some("No stream mount configured")
        } else {
            None
        };
        if let Some(text) = missing {
            self.want_live = false;
            self.state(text, false, true);
            return;
        }
        self.config = Some(config);
        self.want_live = true;
        if self.child.is_none() {
            self.on_air = false;
            self.drops = 0;
            self.flowing_at = Instant::now();
        }
        (self.on_event)(Event::Diagnostic(String::new()));
        self.start();
    }

    fn stop(&mut self) {
        self.want_live = false;
        self.retry_at = None;
        self.set_connected(false);
        self.end_process();
        self.state("Off air", false, false);
    }

    fn give_up(&mut self) {
        self.want_live = false;
        self.retry_at = None;
        self.set_connected(false);
        self.end_process();
        self.state(format!("Streaming stopped: nothing reached the server for {} seconds", GIVE_UP.as_secs()), false, true);
    }

    fn start(&mut self) {
        let Some(config) = &self.config else { return };
        if self.child.is_some() {
            return;
        }
        let args = ffmpeg::stream_command(config, &self.sink);
        self.set_connected(false);
        self.progress = Progress::default();
        self.state("Connecting...", false, false);
        self.run += 1;
        match spawn_ffmpeg(&args, self.run, self.tx.clone()) {
            Ok(child) => {
                self.child = Some(child);
                self.started = Instant::now();
            }
            Err(error) => self.schedule_retry(&format!("ffmpeg error: could not start: {error}")),
        }
    }

    fn output(&mut self, chunk: &str) {
        if self.child.is_none() {
            return;
        }
        let now = self.clock.elapsed().as_secs_f64();
        for event in self.progress.feed(chunk, now) {
            match event {
                ProgressEvent::Rate(kbps) => {
                    // While the upload hangs ffmpeg still reports, with the same size.
                    if self.connected && kbps > 0.0 {
                        self.flowing_at = Instant::now();
                    }
                    (self.on_event)(Event::Rate(kbps));
                }
                ProgressEvent::Record if self.want_live && !self.connected && self.started.elapsed() >= REFUSED_WITHIN => {
                    self.flowing_at = Instant::now();
                    self.set_connected(true);
                    self.state("LIVE", true, false);
                }
                ProgressEvent::Record => {}
            }
        }
    }

    fn run_ended(&mut self) {
        if self.connected {
            let lasted = self.connected_at.elapsed();
            self.on_air |= lasted >= STABLE_RUN;
            self.drops = if lasted >= SETTLED { 1 } else { self.drops + 1 };
        }
        self.set_connected(false);
    }

    fn exited(&mut self) {
        let Some(mut child) = self.child.take() else { return };
        let code = child.wait().ok().and_then(|status| status.code()).unwrap_or(-1);
        self.run_ended();
        if !self.want_live {
            return;
        }
        let reason = match self.progress.last_output.trim() {
            "" => format!("ffmpeg exited (code {code})"),
            output => output.to_string(),
        };
        self.schedule_retry(&reason);
    }

    fn schedule_retry(&mut self, reason: &str) {
        let Some(config) = &self.config else { return };
        if !self.want_live || self.retry_at.is_some() {
            return;
        }
        let (mut summary, mut retry) = ffmpeg::classify_diagnostic(reason, &self.sink);
        // The settings worked: a refusal now means the server still holds the mount for
        // the connection that was lost.
        if self.on_air && !retry {
            (summary, retry) = ("connection lost", true);
        }
        if retry && self.drops >= MAX_DROPS {
            (summary, retry) = ("the connection keeps dropping", false);
        }
        let detail = ffmpeg::scrub_diagnostic(config, reason);
        self.set_connected(false);
        if !retry {
            self.want_live = false;
            self.state(format!("Streaming stopped: {summary}"), false, true);
        } else if summary == "stream process exited" {
            self.state(format!("Reconnecting... ({})", ffmpeg::final_diagnostic_line(&detail)), false, true);
        } else {
            self.state(format!("Reconnecting... ({summary})"), false, true);
        }
        (self.on_event)(Event::Diagnostic(detail));
        if retry {
            self.retry_at = Some(Instant::now() + RETRY);
        }
    }

    fn end_process(&mut self) {
        if let Some(mut child) = self.child.take() {
            ffmpeg::terminate(&mut child, Duration::from_secs(2));
        }
    }
}

/// Start ffmpeg with stdout and stderr merged into one pipe. A thread forwards the
/// output, then reports the end of the pipe: the process has exited.
fn spawn_ffmpeg(args: &[String], run: u64, tx: Sender<Msg>) -> std::io::Result<Child> {
    let (mut reader, writer) = std::io::pipe()?;
    let mut command = std::process::Command::new(&args[0]);
    command.args(&args[1..]).stdin(Stdio::null()).stdout(writer.try_clone()?).stderr(writer);
    let child = ffmpeg::start(&mut command)?;
    drop(command); // closes our copies of the pipe's write end, so the reader sees its end
    std::thread::spawn(move || {
        let mut buffer = [0u8; 4096];
        while let Ok(count) = reader.read(&mut buffer)
            && count > 0
        {
            let _ = tx.send(Msg::Output(run, String::from_utf8_lossy(&buffer[..count]).into_owned()));
        }
        let _ = tx.send(Msg::Exited(run));
    });
    Ok(child)
}

#[cfg(all(test, unix))]
pub(crate) mod tests {
    use super::*;
    use crate::pw::tests::{pactl, wait_for};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    pub(crate) const SINK: &str = "radio-dev-stream";
    pub(crate) const PORT: u16 = 18010;
    pub(crate) const PASSWORD: &str = "test-source-pw";

    /// The live tests share the sink and count this process's ffmpeg children.
    pub(crate) static LIVE: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// A test server; killed on drop.
    pub(crate) struct Server(Child);

    fn listening(port: u16) -> bool {
        std::net::TcpStream::connect(("127.0.0.1", port)).is_ok()
    }

    /// A local Icecast on `port`.
    pub(crate) fn start_icecast(dir: &std::path::Path, port: u16) -> Server {
        let xml = format!(
            "<icecast><location>test</location><admin>test@localhost</admin><hostname>localhost</hostname>
            <limits><sources>2</sources></limits>
            <authentication><source-password>{PASSWORD}</source-password>
            <admin-user>admin</admin-user><admin-password>{PASSWORD}</admin-password></authentication>
            <listen-socket><port>{port}</port><bind-address>127.0.0.1</bind-address></listen-socket>
            <mount><mount-name>/main.mp3</mount-name><charset>UTF-8</charset></mount>
            <paths><basedir>/usr/share/icecast</basedir><logdir>{}</logdir>
            <webroot>/usr/share/icecast/web</webroot><adminroot>/usr/share/icecast/admin</adminroot></paths>
            <logging><accesslog>access.log</accesslog><errorlog>error.log</errorlog></logging></icecast>",
            dir.display()
        );
        let file = dir.join(format!("icecast-{port}.xml"));
        std::fs::write(&file, xml).unwrap();
        let child = std::process::Command::new("icecast").arg("-c").arg(file).stdout(Stdio::null()).spawn().expect("icecast");
        wait_for("icecast listening", || listening(port));
        Server(child)
    }

    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    /// Response to a GET on `port`; empty if it cannot be reached.
    pub(crate) fn http_get(port: u16, path: &str) -> String {
        use std::io::Write;
        let mut body = String::new();
        if let Ok(mut stream) = std::net::TcpStream::connect(("127.0.0.1", port)) {
            let _ = stream.write_all(format!("GET {path} HTTP/1.0\r\n\r\n").as_bytes());
            let _ = stream.read_to_string(&mut body);
        }
        body
    }

    /// The `StreamTitle` a listener of `mount` on the Icecast at `PORT` gets in the
    /// stream (ICY metadata), as the bytes Icecast sent, read as UTF-8.
    pub(crate) fn icy_title(mount: &str) -> Option<String> {
        use std::io::{BufRead, BufReader, Write};
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", PORT)).ok()?;
        stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
        stream.write_all(format!("GET {mount} HTTP/1.0\r\nIcy-MetaData: 1\r\n\r\n").as_bytes()).ok()?;
        let mut reader = BufReader::new(stream);
        let mut metaint = None;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).ok()?;
            let line = line.trim_end().to_ascii_lowercase();
            if line.is_empty() {
                break;
            }
            if let Some(value) = line.strip_prefix("icy-metaint:") {
                metaint = value.trim().parse::<usize>().ok();
            }
        }
        let mut audio = vec![0; metaint?];
        reader.read_exact(&mut audio).ok()?;
        let mut length = [0u8];
        reader.read_exact(&mut length).ok()?;
        let mut block = vec![0; length[0] as usize * 16];
        reader.read_exact(&mut block).ok()?;
        let block = String::from_utf8(block).ok()?;
        let start = block.find("StreamTitle='")? + "StreamTitle='".len();
        Some(block[start..start + block[start..].find("';")?].to_string())
    }

    /// Mounts the Icecast on `PORT` lists.
    pub(crate) fn icecast_status() -> String {
        http_get(PORT, "/status-json.xsl")
    }

    /// Pids of the ffmpeg processes this test process started.
    pub(crate) fn ffmpeg_pids() -> Vec<String> {
        let own = std::process::id().to_string();
        let out = std::process::Command::new("pgrep").args(["-P", &own, "-x", "ffmpeg"]).output().expect("pgrep");
        String::from_utf8_lossy(&out.stdout).lines().map(str::to_string).collect()
    }

    /// Wait up to `seconds` for the first event `wanted` accepts, ignoring the others.
    pub(crate) fn wait_event<E>(rx: &Receiver<E>, seconds: u64, what: &str, wanted: impl Fn(&E) -> bool) -> E {
        let deadline = Instant::now() + Duration::from_secs(seconds);
        loop {
            match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(event) if wanted(&event) => return event,
                Ok(_) => {}
                Err(_) => panic!("timed out waiting for {what}"),
            }
        }
    }

    fn wait_state(rx: &Receiver<Event>, seconds: u64, start: &str, live: bool, error: bool, wanted: bool) -> String {
        let expected = |e: &Event| matches!(e, Event::State { text, live: l, error: r, wanted: w }
            if text.starts_with(start) && (*l, *r, *w) == (live, error, wanted));
        let Event::State { text, .. } = wait_event(rx, seconds, start, expected) else { unreachable!() };
        text
    }

    /// One test for the live servers: Icecast on `PORT` plus a silent sink monitor.
    /// Silent: nothing plays into the sink and it is not linked to an output.
    #[test]
    fn streams_to_local_icecast_and_reconnects() {
        let _live = LIVE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let dir = std::env::temp_dir().join(format!("radio-panel-test-streamer-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let sink = crate::pw::spawn(SINK, |_| {});
        wait_for("sink monitor visible to pulse", || pactl(&["list", "short", "sources"]).contains("radio-dev-stream.monitor"));

        let mut config = Config::load(&dir.join("none.conf")).unwrap();
        for (key, value) in [("host", "127.0.0.1"), ("port", "18010"), ("mount", "/main.mp3"), ("source_password", PASSWORD)] {
            config.set("server", key, value);
        }
        let mut wrongpw = config.clone();
        wrongpw.set("server", "source_password", "wrong-pw");
        let (tx, events) = channel();
        let streamer = spawn(SINK, move |event| drop(tx.send(event)));

        // Nothing to connect to: no server configured stops before ffmpeg starts.
        let mut no_host = config.clone();
        no_host.set("server", "host", " ");
        streamer.send(Command::GoLive(Box::new(no_host)));
        wait_state(&events, 15, "No server host configured", false, true, false);
        let mut no_mount = config.clone();
        no_mount.set("server", "mount", "/");
        streamer.send(Command::GoLive(Box::new(no_mount)));
        wait_state(&events, 15, "No stream mount configured", false, true, false);
        assert!(ffmpeg_pids().is_empty());

        // The server is down: refused, then retried, and it goes live
        // as soon as the server is back.
        streamer.send(Command::GoLive(Box::new(config.clone())));
        wait_state(&events, 15, "Connecting...", false, false, true);
        wait_state(&events, 15, "Reconnecting... (network connection failed)", false, true, true);
        let Event::Diagnostic(detail) = wait_event(&events, 15, "failure details", |e| matches!(e, Event::Diagnostic(d) if !d.is_empty()))
        else {
            unreachable!()
        };
        assert!(!detail.contains("wrong-pw"), "{detail}");
        let icecast = start_icecast(&dir, PORT);
        wait_event(&events, 15, "connected", |e| *e == Event::Connected(true));
        wait_state(&events, 15, "LIVE", true, false, true);
        wait_event(&events, 15, "an upload rate", |e| matches!(e, Event::Rate(kbps) if *kbps > 100.0));
        assert!(icecast_status().contains("/main.mp3"));

        // A second go-live keeps the running ffmpeg.
        let pids = ffmpeg_pids();
        assert_eq!(pids.len(), 1);
        streamer.send(Command::GoLive(Box::new(config.clone())));
        wait_event(&events, 15, "details cleared", |e| *e == Event::Diagnostic(String::new()));
        assert_eq!(ffmpeg_pids(), pids);

        // Stop and go live at once: the old ffmpeg's exit, reported late, must not
        // count as the new one failing; nor is LIVE announced again with each progress
        // report.
        streamer.send(Command::Stop);
        streamer.send(Command::GoLive(Box::new(config.clone())));
        wait_state(&events, 15, "LIVE", true, false, true);
        let quiet = Instant::now() + Duration::from_secs(3);
        while let Some(left) = quiet.checked_duration_since(Instant::now()) {
            if let Ok(event) = events.recv_timeout(left) {
                assert!(!matches!(event, Event::State { .. } | Event::Connected(_)), "{event:?}");
            }
        }
        let pids = ffmpeg_pids();
        assert_eq!(pids.len(), 1);

        // A frozen ffmpeg reports no progress: the rate drops to zero, then resumes.
        let signal = |name: &str| drop(std::process::Command::new("kill").args([name, &pids[0]]).status());
        signal("-STOP");
        wait_event(&events, 15, "a stalled upload", |e| *e == Event::Rate(0.0));
        signal("-CONT");
        wait_event(&events, 15, "the upload resuming", |e| matches!(e, Event::Rate(kbps) if *kbps > 100.0));

        // Off air ends ffmpeg and frees the mount; a wrong password is not retried.
        streamer.send(Command::Stop);
        wait_event(&events, 15, "disconnected", |e| *e == Event::Connected(false));
        wait_state(&events, 15, "Off air", false, false, false);
        assert!(ffmpeg_pids().is_empty());
        wait_for("mount is gone", || !icecast_status().contains("/main.mp3"));
        const CLOSED: &str = "Streaming stopped: server closed the connection; check password and mount";
        let mut wrong_opus = wrongpw.clone();
        streamer.send(Command::GoLive(Box::new(wrongpw)));
        wait_state(&events, 15, CLOSED, false, true, false);
        let Event::Diagnostic(detail) = wait_event(&events, 15, "failure details", |e| matches!(e, Event::Diagnostic(d) if !d.is_empty()))
        else {
            unreachable!()
        };
        assert!(!detail.contains("wrong-pw"), "{detail}");
        // The same with Opus, whose failure names no encoder: it stops too.
        wrong_opus.set("audio", "format", "opus");
        streamer.send(Command::GoLive(Box::new(wrong_opus)));
        wait_state(&events, 15, CLOSED, false, true, false);

        // The server dies before the run counts as stable: a broken pipe, as after a
        // wrong password, so it is not retried.
        streamer.send(Command::GoLive(Box::new(config.clone())));
        wait_event(&events, 15, "connected", |e| *e == Event::Connected(true));
        wait_state(&events, 15, "LIVE", true, false, true);
        drop(icecast);
        wait_state(&events, 15, CLOSED, false, true, false);

        // The server dies under a stable run: retried until the server is back, with
        // no new go-live.
        let icecast = start_icecast(&dir, PORT);
        streamer.send(Command::GoLive(Box::new(config.clone())));
        wait_event(&events, 15, "connected", |e| *e == Event::Connected(true));
        std::thread::sleep(STABLE_RUN + Duration::from_secs(1));
        drop(icecast);
        wait_state(&events, 15, "Reconnecting... (connection lost)", false, true, true);
        wait_state(&events, 15, "Reconnecting... (network connection failed)", false, true, true);
        let icecast = start_icecast(&dir, PORT);
        wait_event(&events, 40, "reconnected", |e| *e == Event::Connected(true));
        wait_for("mount is back", || icecast_status().contains("/main.mp3"));

        // Dropping the handle while live ends ffmpeg too.
        streamer.send(Command::Stop);
        wait_state(&events, 15, "Off air", false, false, false);
        streamer.send(Command::GoLive(Box::new(config.clone())));
        wait_event(&events, 15, "connected", |e| *e == Event::Connected(true));
        drop(streamer);
        assert!(ffmpeg_pids().is_empty());

        // The sink goes away while live: ffmpeg ends instead of capturing the default
        // sink's monitor, and without the sink no attempt gets on air again.
        let (tx, events) = channel();
        let streamer = spawn(SINK, move |event| drop(tx.send(event)));
        streamer.send(Command::GoLive(Box::new(config)));
        wait_event(&events, 15, "connected", |e| *e == Event::Connected(true));
        drop(sink);
        wait_event(&events, 15, "disconnected", |e| *e == Event::Connected(false));
        let until = Instant::now() + Duration::from_secs(6);
        while let Ok(event) = events.recv_timeout(until.saturating_duration_since(Instant::now())) {
            assert_ne!(event, Event::Connected(true), "on air without the sink");
        }
        drop(streamer);
        assert!(ffmpeg_pids().is_empty());

        drop(icecast);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A network between the panel and the Icecast on `PORT`. While `down` nothing passes
    /// and nothing is closed. `cut` ends the panel's connections; the server is not told.
    struct Network {
        down: Arc<AtomicBool>,
        clients: Arc<Mutex<Vec<TcpStream>>>,
    }

    impl Network {
        fn start(port: u16) -> Network {
            let network = Network { down: Arc::default(), clients: Arc::default() };
            let (down, clients) = (network.down.clone(), network.clients.clone());
            let listener = TcpListener::bind(("127.0.0.1", port)).unwrap();
            std::thread::spawn(move || {
                for client in listener.incoming().flatten() {
                    let Ok(server) = TcpStream::connect(("127.0.0.1", PORT)) else { continue };
                    clients.lock().unwrap().push(client.try_clone().unwrap());
                    let (up, back) = ((client.try_clone().unwrap(), server.try_clone().unwrap()), (server, client));
                    let flag = down.clone();
                    std::thread::spawn(move || {
                        let (_client, server) = pass(up, &flag);
                        std::mem::forget(server); // stays open: the server is not told
                    });
                    let flag = down.clone();
                    std::thread::spawn(move || {
                        let (_server, client) = pass(back, &flag);
                        let _ = client.shutdown(std::net::Shutdown::Both);
                    });
                }
            });
            network
        }

        fn cut(&self) {
            for client in self.clients.lock().unwrap().drain(..) {
                let _ = client.shutdown(std::net::Shutdown::Both);
            }
        }
    }

    /// Pass bytes on until either side ends.
    fn pass((mut from, mut to): (TcpStream, TcpStream), down: &AtomicBool) -> (TcpStream, TcpStream) {
        use std::io::Write;
        let mut buffer = [0; 4096];
        loop {
            while down.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(50));
            }
            match from.read(&mut buffer) {
                Ok(count) if count > 0 && to.write_all(&buffer[..count]).is_ok() => {}
                _ => return (from, to),
            }
        }
    }

    /// Network failures while on air: a short drop recovers although the server still
    /// holds the mount and refuses at first, and an upload that hangs gets a new
    /// connection. Streaming stops at the third drop in a row, and after `GIVE_UP`
    /// without a way through.
    #[test]
    fn recovers_from_a_short_drop_and_gives_up_on_a_long_one() {
        const GAVE_UP: &str = "Streaming stopped: nothing reached the server for 20 seconds";
        let _live = LIVE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let dir = std::env::temp_dir().join(format!("radio-panel-test-network-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let _sink = crate::pw::spawn(SINK, |_| {});
        wait_for("sink monitor visible to pulse", || pactl(&["list", "short", "sources"]).contains("radio-dev-stream.monitor"));
        let icecast = start_icecast(&dir, PORT);
        let network = Network::start(18011);
        let mut config = Config::load(&dir.join("none.conf")).unwrap();
        for (key, value) in [("host", "127.0.0.1"), ("port", "18011"), ("mount", "/main.mp3"), ("source_password", PASSWORD)] {
            config.set("server", key, value);
        }
        config.set("audio", "bitrate", "320");
        let (tx, events) = channel();
        let streamer = spawn(SINK, move |event| drop(tx.send(event)));

        // A short drop. The refused attempts in between are not announced as live.
        streamer.send(Command::GoLive(Box::new(config.clone())));
        wait_state(&events, 15, "LIVE", true, false, true);
        std::thread::sleep(STABLE_RUN + Duration::from_secs(1));
        network.cut();
        wait_state(&events, 5, "Reconnecting... (connection lost)", false, true, true);
        let mut attempts = 0;
        loop {
            match events.recv_timeout(GIVE_UP).expect("back on air") {
                Event::State { text, .. } if text == "Connecting..." => attempts += 1,
                Event::State { live: true, .. } => break,
                Event::State { text, wanted, .. } => assert!(wanted, "{text}"),
                _ => {}
            }
        }
        assert!(attempts > 1, "the server never refused");
        let quiet = Instant::now() + Duration::from_secs(5);
        while let Some(left) = quiet.checked_duration_since(Instant::now()) {
            if let Ok(event) = events.recv_timeout(left) {
                assert!(!matches!(event, Event::State { .. } | Event::Connected(_)), "{event:?}");
            }
        }

        // The upload hangs. The buffers of a loopback connection hold over 1.5 MB, which
        // ffmpeg fills first; hence the long wait and the high bitrate.
        network.down.store(true, Ordering::Relaxed);
        wait_event(&events, 120, "disconnected", |e| *e == Event::Connected(false));
        wait_state(&events, 5, "Reconnecting... (network connection failed)", false, true, true);
        assert!(ffmpeg_pids().is_empty());
        network.down.store(false, Ordering::Relaxed);
        wait_state(&events, GIVE_UP.as_secs(), "LIVE", true, false, true);

        // The third drop with little time on air in between.
        network.cut();
        wait_state(&events, 5, "Streaming stopped: the connection keeps dropping", false, true, false);
        std::thread::sleep(RETRY * 2);
        assert!(ffmpeg_pids().is_empty());

        // The server cannot be reached: given up after `GIVE_UP`, and not tried again.
        drop(icecast);
        config.set("server", "port", "18010");
        let went_live = Instant::now();
        streamer.send(Command::GoLive(Box::new(config)));
        wait_state(&events, 5, "Reconnecting... (network connection failed)", false, true, true);
        wait_state(&events, GIVE_UP.as_secs() + 5, GAVE_UP, false, true, false);
        assert!(went_live.elapsed() >= GIVE_UP, "{:?}", went_live.elapsed());
        std::thread::sleep(RETRY * 2);
        assert_eq!(events.try_iter().collect::<Vec<_>>(), []);
        drop(streamer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn p1_partial_lines() {
        let mut p = Progress::default();
        assert_eq!(p.feed("total_size=1000\ntotal_si", 0.0), vec![]);
        assert_eq!(p.feed("ze=6000\n", 0.5), vec![ProgressEvent::Rate(80.0)]);
    }

    #[test]
    fn p2_blank_lines_skipped() {
        let mut p = Progress::default();
        assert_eq!(p.feed("\n  \n\r\n", 0.0), vec![]);
        assert_eq!(p.last_output, "");
    }

    #[test]
    fn p3_telemetry_vs_log() {
        let mut p = Progress::default();
        let out = p.feed(
            "frame=  100\nsize=    1024kB time=00:00:04.20\n[pulse @ 0x1] latency=5 ms\nConnection refused\n",
            0.0,
        );
        assert_eq!(out, vec![]);
        assert_eq!(
            p.last_output,
            "[pulse @ 0x1] latency=5 ms\nConnection refused\n"
        );
    }

    #[test]
    fn p4_rate_samples() {
        let mut p = Progress::default();
        assert_eq!(p.feed("total_size=1000\n", 1.0), vec![]);
        assert_eq!(p.feed("total_size=6000\n", 1.5), vec![ProgressEvent::Rate(80.0)]);
        assert_eq!(p.feed("total_size=1000\n", 2.0), vec![ProgressEvent::Rate(0.0)]);
        assert_eq!(p.feed("total_size=9000\n", 2.0), vec![]);
        assert_eq!(p.feed("total_size=N/A\n", 3.0), vec![]);
        assert_eq!(p.feed("total_size=\n", 3.0), vec![]);
        assert_eq!(p.feed("total_size=10000\n", 2.5), vec![ProgressEvent::Rate(16.0)]);
    }

    #[test]
    fn p5_record() {
        let mut p = Progress::default();
        assert_eq!(p.feed("progress=continue\n", 0.0), vec![ProgressEvent::Record]);
        assert_eq!(p.feed("progress=end\n", 0.0), vec![ProgressEvent::Record]);
        assert_eq!(p.feed("progress=whatever\n", 0.0), vec![]);
        assert_eq!(p.feed("total_size=0\n", 1.0), vec![]);
        assert_eq!(
            p.feed("total_size=5000\nprogress=continue\n", 1.5),
            vec![ProgressEvent::Rate(80.0), ProgressEvent::Record]
        );
    }

    #[test]
    fn p6_log_window() {
        let mut p = Progress::default();
        p.feed("pw secret\n", 0.0);
        assert_eq!(p.last_output, "pw secret\n");
        let chunk = "ąąąąąąąąą\n".repeat(300);
        p.feed(&chunk, 0.0);
        assert_eq!(p.last_output.chars().count(), 2000);
        assert!(p.last_output.ends_with("ą\n"));
        assert!(!p.last_output.contains("pw"));
        // Cut between lines: the rest of a URL that lost its start would show the end of
        // its password, which is no longer recognized.
        let mut p = Progress::default();
        p.feed(&format!("Error opening output icecast://source:{}@127.0.0.1\n", "long-secret"), 0.0);
        p.feed(&format!("{}\n", "x".repeat(1980)), 0.0);
        assert_eq!(p.last_output, format!("{}\n", "x".repeat(1980)));
    }

    /// A password that is also part of a word: the failure is still classified by
    /// ffmpeg's words, and the shown detail does not carry the password.
    #[test]
    fn p8_classified_raw_shown_scrubbed() {
        let mut config = Config::load(std::path::Path::new("/nonexistent/radio-panel-test.conf")).unwrap();
        config.set("server", "source_password", "out");
        let mut p = Progress::default();
        p.feed("Connection timed out\n", 0.0);
        assert_eq!(ffmpeg::classify_diagnostic(&p.last_output, SINK), ("network connection failed", true));
        assert!(!ffmpeg::scrub_diagnostic(&config, &p.last_output).contains("out"));
    }

    #[test]
    fn p7_stalled() {
        let mut p = Progress::default();
        assert!(!p.stalled(100.0));
        p.feed("total_size=1\n", 10.0);
        assert!(!p.stalled(11.5));
        assert!(p.stalled(11.6));
    }
}
