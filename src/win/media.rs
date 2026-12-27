//! Track titles from a media player on Windows, with the interface of `mpris.rs`:
//! the media sessions that Windows shows beside its volume control.

use windows::Media::Control::{
    GlobalSystemMediaTransportControlsSession as Session, GlobalSystemMediaTransportControlsSessionManager as Manager,
    GlobalSystemMediaTransportControlsSessionPlaybackStatus as Status,
};
use windows::core::Result;

pub type Connection = Manager;

pub fn connect() -> Result<Connection> {
    Manager::RequestAsync()?.join()
}

/// The player of a session: the name of its program, or the id of a store app.
fn player_id(session: &Session) -> Option<String> {
    let id = session.SourceAppUserModelId().ok()?.to_string();
    let id = id.strip_suffix(".exe").unwrap_or(&id);
    (!id.is_empty()).then(|| id.to_string())
}

/// The players with a media session, sorted, each once.
pub fn players() -> Vec<String> {
    // Not on the caller's thread: the window thread must not block in a COM call.
    let sessions = || Some(connect().ok()?.GetSessions().ok()?.into_iter().filter_map(|session| player_id(&session)).collect());
    let mut ids: Vec<String> = std::thread::spawn(sessions).join().ok().flatten().unwrap_or_default();
    ids.sort();
    ids.dedup();
    ids
}

/// The title this player plays now. A browser can have several sessions: one that
/// plays goes first. A missing or broken player is `Ok(None)`.
pub fn current_title(connection: &Connection, id: &str) -> Result<Option<String>> {
    let status = |session: &Session| session.GetPlaybackInfo().and_then(|info| info.PlaybackStatus()).unwrap_or(Status::Closed);
    let sessions: Vec<Session> = connection.GetSessions()?.into_iter().filter(|session| player_id(session).as_deref() == Some(id)).collect();
    let session = sessions.iter().find(|session| status(session) == Status::Playing).or(sessions.first());
    Ok(session.filter(|session| !matches!(status(session), Status::Closed | Status::Stopped)).and_then(|session| {
        let properties = session.TryGetMediaPropertiesAsync().ok()?.join().ok()?;
        crate::meta::artist_title(&properties.Artist().ok()?.to_string(), &properties.Title().ok()?.to_string())
    }))
}
