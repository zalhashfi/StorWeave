//! File-backed grammers session: mirrors `MemorySession` semantics but
//! persists to a `0600` JSON snapshot. Replaces `grammers-session`'s
//! `sqlite-storage` feature, whose bundled SQLite collides with `rusqlite`'s
//! `sqlite3_version` when both live in one binary.

use std::path::Path;
use std::sync::Mutex;

use grammers_session::types::{DcOption, PeerId, PeerInfo, UpdateState, UpdatesState};
use grammers_session::{BoxFuture, Session, SessionData};
use serde::{Deserialize, Serialize};

/// Persisted representation. Field names are short and the file is `0600`.
#[derive(Serialize, Deserialize)]
struct Snapshot {
    home_dc: i32,
    dc_options: Vec<DcOption>,
    peer_infos: Vec<PeerInfo>,
    updates_state: UpdatesState,
}

impl Snapshot {
    fn from_data(data: &SessionData) -> Self {
        Self {
            home_dc: data.home_dc,
            dc_options: data.dc_options.values().cloned().collect(),
            peer_infos: data.peer_infos.values().cloned().collect(),
            updates_state: data.updates_state.clone(),
        }
    }

    fn into_data(self) -> SessionData {
        let mut data = SessionData {
            home_dc: self.home_dc,
            ..SessionData::default()
        };
        data.dc_options
            .extend(self.dc_options.into_iter().map(|dc| (dc.id, dc)));
        data.peer_infos
            .extend(self.peer_infos.into_iter().map(|peer| (peer.id(), peer)));
        data.updates_state = self.updates_state;
        data
    }
}

/// Session storage persisted to a single `0600` file.
pub struct FileSession {
    path: std::path::PathBuf,
    data: Mutex<SessionData>,
}

#[derive(Debug)]
pub enum FileSessionError {
    Poisoned,
    Io(std::io::Error),
}

impl std::fmt::Display for FileSessionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FileSessionError::Poisoned => write!(f, "session lock is poisoned"),
            FileSessionError::Io(e) => write!(f, "session io: {e}"),
        }
    }
}

impl std::error::Error for FileSessionError {}

impl FileSession {
    /// Open (or create) the session file. A corrupt file is an error rather
    /// than a silent fresh login.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, FileSessionError> {
        let path = path.as_ref().to_path_buf();
        let data = match std::fs::read(&path) {
            Ok(bytes) if !bytes.is_empty() => {
                let snapshot: Snapshot =
                    serde_json::from_slice(&bytes).map_err(|e| {
                        FileSessionError::Io(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            e,
                        ))
                    })?;
                snapshot.into_data()
            }
            Ok(_) => SessionData::default(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => SessionData::default(),
            Err(e) => return Err(FileSessionError::Io(e)),
        };
        Ok(Self {
            path,
            data: Mutex::new(data),
        })
    }

    fn data(&self) -> Result<std::sync::MutexGuard<'_, SessionData>, FileSessionError> {
        self.data.lock().map_err(|_| FileSessionError::Poisoned)
    }

    /// Flush the snapshot to disk (write temp + rename, so a crash never
    /// leaves a half-written session).
    fn persist(&self, data: &SessionData) -> Result<(), FileSessionError> {
        let bytes = serde_json::to_vec(&Snapshot::from_data(data))
            .map_err(|e| FileSessionError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e)))?;
        let tmp = self.path.with_extension("tmp");
        std::fs::write(&tmp, &bytes).map_err(FileSessionError::Io)?;
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))
            .map_err(FileSessionError::Io)?;
        std::fs::rename(&tmp, &self.path).map_err(FileSessionError::Io)
    }
}

impl Session for FileSession {
    type Error = FileSessionError;

    fn home_dc_id(&self) -> Result<i32, FileSessionError> {
        Ok(self.data()?.home_dc)
    }

    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, Result<(), FileSessionError>> {
        Box::pin(async move {
            let mut data = self.data()?;
            data.home_dc = dc_id;
            self.persist(&data)
        })
    }

    fn dc_option(&self, dc_id: i32) -> Result<Option<DcOption>, FileSessionError> {
        Ok(self.data()?.dc_options.get(&dc_id).cloned())
    }

    fn set_dc_option(&self, dc_option: &DcOption) -> BoxFuture<'_, Result<(), FileSessionError>> {
        let dc_option = dc_option.clone();
        Box::pin(async move {
            let mut data = self.data()?;
            data.dc_options.insert(dc_option.id, dc_option);
            self.persist(&data)
        })
    }

    fn peer(&self, peer: PeerId) -> BoxFuture<'_, Result<Option<PeerInfo>, FileSessionError>> {
        Box::pin(async move { Ok(self.data()?.peer_infos.get(&peer).cloned()) })
    }

    fn cache_peer(&self, peer: PeerInfo) -> BoxFuture<'_, Result<(), FileSessionError>> {
        Box::pin(async move {
            let mut data = self.data()?;
            let id = peer.id();
            data.peer_infos
                .entry(id)
                .or_insert_with(|| peer.clone())
                .extend_info(&peer);
            self.persist(&data)
        })
    }

    fn updates_state(&self) -> BoxFuture<'_, Result<UpdatesState, FileSessionError>> {
        Box::pin(async move { Ok(self.data()?.updates_state.clone()) })
    }

    fn set_update_state(
        &self,
        update: UpdateState,
    ) -> BoxFuture<'_, Result<(), FileSessionError>> {
        Box::pin(async move {
            let mut data = self.data()?;
            match update {
                UpdateState::All(updates_state) => data.updates_state = updates_state,
                UpdateState::Primary { pts, date, seq } => {
                    data.updates_state.pts = pts;
                    data.updates_state.date = date;
                    data.updates_state.seq = seq;
                }
                UpdateState::Secondary { qts } => data.updates_state.qts = qts,
                UpdateState::Channel { id, pts } => {
                    data.updates_state.channels.retain(|c| c.id != id);
                    data.updates_state
                        .channels
                        .push(grammers_session::types::ChannelState { id, pts });
                }
            }
            self.persist(&data)
        })
    }
}
