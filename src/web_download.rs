//! Stream a resolved record to an HTTP client without writing the book to disk.
//!
//! One librqbit session is shared by every download. Piece bytes live in
//! [`crate::mem_storage`]. Several results can download at once; each browser
//! request is its own stream.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use bytes::Bytes;
use serde::Serialize;
use futures::Stream;
use librqbit::storage::StorageFactoryExt;
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, Magnet, ManagedTorrent, Session,
    SessionOptions, TorrentStatsState,
};
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::OnceCell;
use tokio_util::io::ReaderStream;

use crate::download::{
    copy_matching_tar_member, covering_span_fits, format_byte_size_iec, piece_span_bytes,
    piece_span_is_compact,
    plan_file_selection, DownloadPlan, ResolvedDownload, TorrentDownloadMeta,
};
use crate::mem_storage::{MemoryInner, MemoryStorageFactory, DEFAULT_PIECE_CAP_BYTES};

const TOKEN_TTL: Duration = Duration::from_secs(180);
const TOKEN_DONE_TTL: Duration = Duration::from_secs(30);
/// How long a finished book stays after the last status check.
///
/// The page copies it into the browser and then cancels the token. This bound
/// covers a tab that closes before that cancel arrives. An in-flight copy holds
/// its own pin, so the deadline does not cut a response that is already sending.
const TOKEN_COLLECT_TTL: Duration = Duration::from_secs(300);

#[derive(Debug)]
pub enum DownloadError {
    NotFound(String),
    Unavailable(String),
    BadRequest(String),
    /// This copy would download an archive or a much larger piece. Try another.
    Packed(String),
    Other(anyhow::Error),
}

impl DownloadError {
    pub fn status(&self) -> u16 {
        match self {
            Self::NotFound(_) | Self::Packed(_) => 404,
            Self::BadRequest(_) => 400,
            Self::Unavailable(_) => 504,
            Self::Other(_) => 500,
        }
    }

    /// Another torrent for the same record might still be fetchable.
    pub fn try_another(&self) -> bool {
        matches!(
            self,
            Self::NotFound(_) | Self::Packed(_) | Self::Unavailable(_) | Self::BadRequest(_)
        )
    }

    pub fn message(&self) -> String {
        match self {
            Self::NotFound(m) | Self::Unavailable(m) | Self::BadRequest(m) | Self::Packed(m) => {
                m.clone()
            }
            Self::Other(err) => err.to_string(),
        }
    }
}

impl From<anyhow::Error> for DownloadError {
    fn from(err: anyhow::Error) -> Self {
        Self::Other(err)
    }
}

#[derive(Clone, Debug)]
enum StreamMode {
    Direct,
    Nested {
        gzip: bool,
        inner_path: String,
        extension: Option<String>,
    },
}

struct Slot {
    handle: Arc<ManagedTorrent>,
    users: usize,
    only_files: HashSet<usize>,
    storage: Arc<MemoryInner>,
}

struct TokenEntry {
    pin: Arc<PinInner>,
    handle: Arc<ManagedTorrent>,
    storage: Arc<MemoryInner>,
    filename: String,
    content_type: String,
    content_length: Option<u64>,
    /// Bytes of the book itself.
    total_bytes: u64,
    /// Bytes the swarm has to fetch. A large piece makes this 64 or 256 MiB
    /// rather than the size of the book.
    fetch_bytes: u64,
    file_id: usize,
    file_abs_offset: u64,
    /// Parked at absolute offset 0 so streaming a save does not drop pieces.
    keep_cursor: u64,
    mode: StreamMode,
    /// When the token is dropped if the page stops checking in.
    /// A finished book uses [`TOKEN_COLLECT_TTL`], not an open-ended hold.
    expires_at: Option<Instant>,
}

impl Drop for TokenEntry {
    fn drop(&mut self) {
        self.storage.remove_cursor(self.keep_cursor);
    }
}

/// Peers, speed, and byte progress for one in-flight download.
#[derive(Debug, Serialize)]
pub struct DownloadProgress {
    pub peers: u32,
    pub connecting: u32,
    pub speed_bps: u64,
    pub progress_bytes: u64,
    pub total_bytes: u64,
    pub finished: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

struct PinInner {
    hub: Weak<DownloadHub>,
    hash: String,
}

impl Drop for PinInner {
    fn drop(&mut self) {
        if let Some(hub) = self.hub.upgrade() {
            hub.release(&self.hash);
        }
    }
}

pub struct PreparedDownload {
    pub token: String,
    pub filename: String,
    pub bytes: Option<u64>,
}

pub struct OpenedDownload {
    pub filename: String,
    pub content_type: String,
    pub content_length: Option<u64>,
    pub body: Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>>,
}

pub struct DownloadHub {
    session: OnceCell<Arc<Session>>,
    scratch: PathBuf,
    factory: MemoryStorageFactory,
    slots: Mutex<HashMap<String, Slot>>,
    meta_cache: Mutex<HashMap<String, TorrentDownloadMeta>>,
    tokens: Mutex<HashMap<String, TokenEntry>>,
}

impl DownloadHub {
    pub fn new() -> anyhow::Result<Arc<Self>> {
        let scratch = tempfile::Builder::new()
            .prefix("alexandria-serve-")
            .tempdir()
            .context("create serve scratch dir")?
            .keep();
        Ok(Arc::new(Self {
            session: OnceCell::new(),
            scratch,
            factory: MemoryStorageFactory::new(DEFAULT_PIECE_CAP_BYTES),
            slots: Mutex::new(HashMap::new()),
            meta_cache: Mutex::new(HashMap::new()),
            tokens: Mutex::new(HashMap::new()),
        }))
    }

    pub async fn shutdown(&self) {
        if let Some(session) = self.session.get() {
            session.stop().await;
        }
    }

    pub fn scratch_path(&self) -> PathBuf {
        self.scratch.clone()
    }

    async fn session(self: &Arc<Self>) -> Result<Arc<Session>, DownloadError> {
        let scratch = self.scratch.clone();
        let factory = self.factory.clone();
        self.session
            .get_or_try_init(|| {
                let scratch = scratch.clone();
                let factory = factory.clone();
                async move {
                    Session::new_with_opts(
                        scratch,
                        SessionOptions {
                            disable_dht_persistence: true,
                            persistence: None,
                            default_storage_factory: Some(factory.boxed()),
                            ..Default::default()
                        },
                    )
                    .await
                }
            })
            .await
            .map(Arc::clone)
            .map_err(DownloadError::from)
    }

    pub async fn prepare(
        self: &Arc<Self>,
        resolved: ResolvedDownload,
        filename: String,
    ) -> Result<PreparedDownload, DownloadError> {
        let hash = info_hash_key(&resolved.magnet).map_err(|err| {
            DownloadError::BadRequest(format!("could not read info hash: {err}"))
        })?;
        let meta = self.metadata(&hash, &resolved.magnet).await?;
        let plan = plan_file_selection(
            &meta.info,
            &resolved.path_in_torrent,
            Some(resolved.record_id.as_str()),
        )
        .map_err(|err| DownloadError::NotFound(err.to_string()))?;

        let (file_id, mode, content_length, total_bytes) = match plan {
            DownloadPlan::Direct { indices } => {
                if indices.len() != 1 {
                    return Err(DownloadError::BadRequest(
                        "this record matches more than one torrent file; use the download command"
                            .into(),
                    ));
                }
                let file_id = indices[0];
                let (len, _) = file_span(&meta, file_id)?;
                (file_id, StreamMode::Direct, Some(len), len)
            }
            DownloadPlan::NestedArchive {
                container_index,
                container_torrent_path,
                inner_path,
                ..
            } => {
                let gzip = is_gzip_name(&container_torrent_path);
                let (len, _) = file_span(&meta, container_index)?;
                (
                    container_index,
                    StreamMode::Nested {
                        gzip,
                        inner_path,
                        extension: resolved.extension.clone(),
                    },
                    None,
                    len,
                )
            }
        };

        let (_, file_abs_offset) = file_span(&meta, file_id)?;
        reject_packed(&meta, &mode, file_abs_offset, total_bytes)?;
        let fetch_bytes = fetch_total(
            meta.info.lengths().default_piece_length() as u64,
            file_abs_offset,
            total_bytes,
        );

        let pinned = self.pin(&hash, &meta, &[file_id]).await?;
        let content_type = content_type_for(resolved.extension.as_deref());
        let token = random_token();
        let bytes = content_length;
        let keep_cursor = pinned.storage.register_cursor(0);
        self.tokens.lock().unwrap_or_else(|e| e.into_inner()).insert(
            token.clone(),
            TokenEntry {
                pin: pinned.pin,
                handle: pinned.handle,
                storage: pinned.storage,
                filename: filename.clone(),
                content_type,
                content_length,
                total_bytes,
                fetch_bytes,
                file_id,
                file_abs_offset,
                keep_cursor,
                mode,
                expires_at: Some(Instant::now() + TOKEN_TTL),
            },
        );
        self.watch_token(token.clone());
        Ok(PreparedDownload {
            token,
            filename,
            bytes,
        })
    }

    /// Snapshot peers, speed, and progress.
    ///
    /// Polling extends the token. A finished book gets [`TOKEN_COLLECT_TTL`] from
    /// this check, so the server drops it if the browser never collects it.
    /// An error expires on the short done TTL.
    pub fn status(&self, token: &str) -> Result<DownloadProgress, DownloadError> {
        let (handle, file_id, total_bytes, fetch_bytes, arrived) = {
            let tokens = self.tokens.lock().unwrap_or_else(|e| e.into_inner());
            let entry = tokens.get(token).ok_or_else(|| {
                DownloadError::NotFound("download link expired".into())
            })?;
            let arrived = if entry.fetch_bytes > entry.total_bytes {
                entry
                    .storage
                    .received_covering(entry.file_abs_offset, entry.fetch_bytes)
            } else {
                0
            };
            (
                Arc::clone(&entry.handle),
                entry.file_id,
                entry.total_bytes,
                entry.fetch_bytes,
                arrived,
            )
        };
        let progress = progress_of(&handle, file_id, total_bytes, fetch_bytes, arrived);
        let mut tokens = self.tokens.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = tokens.get_mut(token) {
            entry.expires_at =
                Some(Instant::now() + retention_ttl(progress.finished, progress.error.is_some()));
        }
        Ok(progress)
    }

    /// Forget a download and release its pieces. Safe to call more than once.
    pub fn cancel(&self, token: &str) {
        self.tokens
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(token);
    }

    fn watch_token(self: &Arc<Self>, token: String) {
        let hub = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let mut tokens = hub.tokens.lock().unwrap_or_else(|e| e.into_inner());
                let Some(entry) = tokens.get(&token) else {
                    break;
                };
                match entry.expires_at {
                    None => break,
                    Some(deadline) if Instant::now() >= deadline => {
                        tokens.remove(&token);
                        break;
                    }
                    Some(_) => {}
                }
            }
        });
    }

    pub async fn open(
        self: &Arc<Self>,
        token: &str,
    ) -> Result<OpenedDownload, DownloadError> {
        let entry = self
            .tokens
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(token)
            .map(|entry| TokenEntryRef::from(entry))
            .ok_or_else(|| DownloadError::NotFound("download link expired".into()))?;

        // FileStream stays pending until a have-bit flips, and a waker registered
        // after that piece completed never runs. The browser then sits at
        // "Starting" with Content-Length set and no body. Read the piece map
        // instead; a missing piece fails this response.
        let end = entry
            .file_abs_offset
            .checked_add(entry.total_bytes)
            .ok_or_else(|| DownloadError::Other(anyhow::anyhow!("file range overflows")))?;
        entry
            .storage
            .ensure_present(entry.file_abs_offset, entry.total_bytes)
            .map_err(|err| {
                DownloadError::Other(anyhow::anyhow!("this file is not downloaded yet: {err:#}"))
            })?;
        let reader = PinnedRead {
            inner: MemorySpan {
                storage: Arc::clone(&entry.storage),
                pos: entry.file_abs_offset,
                end,
            },
            _pin: Arc::clone(&entry.pin),
        };

        let body: Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>> =
            match entry.mode.clone() {
                StreamMode::Direct => Box::pin(ReaderStream::new(reader)),
                StreamMode::Nested {
                    gzip,
                    inner_path,
                    extension,
                } => Box::pin(nested_member_stream(reader, gzip, inner_path, extension)),
            };

        Ok(OpenedDownload {
            filename: entry.filename,
            content_type: entry.content_type,
            content_length: entry.content_length,
            body,
        })
    }

    async fn metadata(
        self: &Arc<Self>,
        hash: &str,
        magnet: &str,
    ) -> Result<TorrentDownloadMeta, DownloadError> {
        if let Some(meta) = self
            .meta_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(hash)
            .cloned()
        {
            return Ok(meta);
        }
        let session = self.session().await?;
        let added = session
            .add_torrent(
                AddTorrent::from_url(magnet),
                Some(AddTorrentOptions {
                    list_only: true,
                    ..Default::default()
                }),
            )
            .await
            .map_err(|err| DownloadError::Unavailable(format!("could not fetch torrent metadata: {err:#}")))?;
        let AddTorrentResponse::ListOnly(list) = added else {
            return Err(DownloadError::Other(anyhow::anyhow!(
                "expected torrent metadata, got an active torrent"
            )));
        };
        let meta = TorrentDownloadMeta {
            torrent_bytes: list.torrent_bytes,
            info: list.info,
        };
        self.meta_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(hash.to_string(), meta.clone());
        Ok(meta)
    }

    async fn pin(
        self: &Arc<Self>,
        hash: &str,
        meta: &TorrentDownloadMeta,
        file_ids: &[usize],
    ) -> Result<Pinned, DownloadError> {
        if let Some(existing) = self.try_join(hash, file_ids) {
            return self.finish_join(existing).await;
        }

        let session = self.session().await?;
        let added = session
            .add_torrent(
                AddTorrent::from_bytes(meta.torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    only_files: Some(file_ids.to_vec()),
                    output_folder: Some(self.scratch.display().to_string()),
                    ..Default::default()
                }),
            )
            .await
            .map_err(|err| DownloadError::Unavailable(format!("could not start torrent: {err:#}")))?;
        let handle = match added {
            AddTorrentResponse::Added(_, handle) | AddTorrentResponse::AlreadyManaged(_, handle) => {
                handle
            }
            AddTorrentResponse::ListOnly(_) => {
                return Err(DownloadError::Other(anyhow::anyhow!(
                    "torrent was listed instead of started"
                )));
            }
        };
        let storage = self.factory.lookup(hash).ok_or_else(|| {
            DownloadError::Other(anyhow::anyhow!("torrent storage was not registered"))
        })?;

        if let Some(existing) = self.try_join(hash, file_ids) {
            return self.finish_join(existing).await;
        }

        let only_files: HashSet<usize> = file_ids.iter().copied().collect();
        let raced = {
            let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(slot) = slots.get_mut(hash) {
                slot.users += 1;
                for id in file_ids {
                    slot.only_files.insert(*id);
                }
                Some(Joined {
                    hash: hash.to_string(),
                    handle: Arc::clone(&slot.handle),
                    storage: Arc::clone(&slot.storage),
                    only_files: slot.only_files.clone(),
                    update: true,
                })
            } else {
                slots.insert(
                    hash.to_string(),
                    Slot {
                        handle: Arc::clone(&handle),
                        users: 1,
                        only_files,
                        storage: Arc::clone(&storage),
                    },
                );
                None
            }
        };
        if let Some(joined) = raced {
            return self.finish_join(joined).await;
        }
        Ok(Pinned {
            pin: Arc::new(PinInner {
                hub: Arc::downgrade(self),
                hash: hash.to_string(),
            }),
            handle,
            storage,
        })
    }

    fn try_join(&self, hash: &str, file_ids: &[usize]) -> Option<Joined> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = slots.get_mut(hash)?;
        slot.users += 1;
        for id in file_ids {
            slot.only_files.insert(*id);
        }
        Some(Joined {
            hash: hash.to_string(),
            handle: Arc::clone(&slot.handle),
            storage: Arc::clone(&slot.storage),
            only_files: slot.only_files.clone(),
            update: true,
        })
    }

    async fn finish_join(self: &Arc<Self>, joined: Joined) -> Result<Pinned, DownloadError> {
        let pin = Arc::new(PinInner {
            hub: Arc::downgrade(self),
            hash: joined.hash,
        });
        if joined.update {
            let session = match self.session().await {
                Ok(session) => session,
                Err(err) => {
                    drop(pin);
                    return Err(err);
                }
            };
            if let Err(err) = session
                .update_only_files(&joined.handle, &joined.only_files)
                .await
            {
                drop(pin);
                return Err(DownloadError::Other(anyhow::anyhow!(
                    "could not add file to torrent: {err:#}"
                )));
            }
        }
        Ok(Pinned {
            pin,
            handle: joined.handle,
            storage: joined.storage,
        })
    }

    fn release(&self, hash: &str) {
        let handle = {
            let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
            let Some(slot) = slots.get_mut(hash) else {
                return;
            };
            slot.users = slot.users.saturating_sub(1);
            if slot.users > 0 {
                return;
            }
            let handle = Arc::clone(&slot.handle);
            slots.remove(hash);
            handle
        };
        self.factory.forget(hash);
        let Some(session) = self.session.get().cloned() else {
            return;
        };
        let id = handle.id();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(err) = session
                    .delete(librqbit::api::TorrentIdOrHash::Id(id), false)
                    .await
                {
                    tracing::debug!(torrent_id = id, "drop torrent: {err:#}");
                }
            });
        }
    }
}

impl Drop for DownloadHub {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.scratch);
    }
}

struct Joined {
    hash: String,
    handle: Arc<ManagedTorrent>,
    storage: Arc<MemoryInner>,
    only_files: HashSet<usize>,
    update: bool,
}

struct Pinned {
    pin: Arc<PinInner>,
    handle: Arc<ManagedTorrent>,
    storage: Arc<MemoryInner>,
}

/// Owned copy of the token fields the stream needs. The pin keeps the torrent alive.
struct TokenEntryRef {
    pin: Arc<PinInner>,
    storage: Arc<MemoryInner>,
    filename: String,
    content_type: String,
    content_length: Option<u64>,
    total_bytes: u64,
    file_abs_offset: u64,
    mode: StreamMode,
}

impl TokenEntryRef {
    fn from(entry: &TokenEntry) -> Self {
        Self {
            pin: Arc::clone(&entry.pin),
            storage: Arc::clone(&entry.storage),
            filename: entry.filename.clone(),
            content_type: entry.content_type.clone(),
            content_length: entry.content_length,
            total_bytes: entry.total_bytes,
            file_abs_offset: entry.file_abs_offset,
            mode: entry.mode.clone(),
        }
    }
}

/// Reads `[pos, end)` from the piece map. Does not wait on torrent have-bits.
struct MemorySpan {
    storage: Arc<MemoryInner>,
    pos: u64,
    end: u64,
}

impl AsyncRead for MemorySpan {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let left = this.end.saturating_sub(this.pos);
        if left == 0 {
            return Poll::Ready(Ok(()));
        }
        let n = (left as usize).min(buf.remaining()).min(8192);
        if n == 0 {
            return Poll::Ready(Ok(()));
        }
        let mut tmp = [0u8; 8192];
        if let Err(err) = this.storage.read_at(this.pos, &mut tmp[..n]) {
            return Poll::Ready(Err(std::io::Error::other(err)));
        }
        buf.put_slice(&tmp[..n]);
        this.pos += n as u64;
        Poll::Ready(Ok(()))
    }
}

struct PinnedRead<R> {
    inner: R,
    _pin: Arc<PinInner>,
}

impl<R: AsyncRead + Unpin> AsyncRead for PinnedRead<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

fn nested_member_stream<R>(
    reader: R,
    gzip: bool,
    inner_path: String,
    extension: Option<String>,
) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send
where
    R: AsyncRead + Unpin + Send + 'static,
{
    let (tar_write, tar_read) = tokio::io::duplex(64 * 1024);
    let (chunk_tx, chunk_rx) = tokio::sync::mpsc::channel(8);
    tokio::spawn(async move {
        let mut reader = reader;
        let mut tar_write = tar_write;
        if let Err(err) = tokio::io::copy(&mut reader, &mut tar_write).await {
            tracing::debug!("archive stream closed: {err}");
        }
    });
    let tx_for_extract = chunk_tx.clone();
    tokio::task::spawn_blocking(move || {
        let bridge = tokio_util::io::SyncIoBridge::new(tar_read);
        let result = copy_matching_tar_member(
            bridge,
            gzip,
            &inner_path,
            extension.as_deref(),
            ChunkWriter { tx: tx_for_extract },
        );
        if let Err(err) = result {
            tracing::warn!("extract archive member: {err:#}");
            let _ = chunk_tx.blocking_send(Err(std::io::Error::other(err.to_string())));
        }
    });
    futures::stream::unfold(chunk_rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    })
}

struct ChunkWriter {
    tx: tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
}

impl std::io::Write for ChunkWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        self.tx
            .blocking_send(Ok(Bytes::copy_from_slice(buf)))
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "download cancelled"))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Progress for one file.
///
/// `file_have` is that file's downloaded byte count. It is missing while
/// librqbit is still checksumming, and the torrent-wide counter then includes
/// every piece it walked. A 4 MiB piece is already larger than a short book,
/// so that counter must not mark the book finished. Torrent-wide `finished`
/// is also true when nothing is selected.
fn retention_ttl(finished: bool, failed: bool) -> Duration {
    if finished {
        TOKEN_COLLECT_TTL
    } else if failed {
        TOKEN_DONE_TTL
    } else {
        TOKEN_TTL
    }
}

fn file_byte_progress(file_have: Option<u64>, total_bytes: u64) -> (u64, bool) {
    let have = file_have.unwrap_or(0);
    let progress_bytes = if total_bytes == 0 {
        have
    } else {
        have.min(total_bytes)
    };
    let finished = total_bytes > 0 && have >= total_bytes;
    (progress_bytes, finished)
}

/// What the queue should say. A compact file reports its own size. A book
/// sitting in a 64 or 256 MiB piece reports bytes written into that piece.
fn progress_amounts(
    file_have: Option<u64>,
    file_bytes: u64,
    fetch_bytes: u64,
    arrived: u64,
) -> (u64, u64, bool) {
    let (have, finished) = file_byte_progress(file_have, file_bytes);
    if fetch_bytes > file_bytes {
        let shown = if finished {
            fetch_bytes
        } else {
            arrived.min(fetch_bytes)
        };
        return (shown, fetch_bytes, finished);
    }
    (have, file_bytes, finished)
}

fn fetch_total(piece_length: u64, file_offset: u64, file_bytes: u64) -> u64 {
    let Some(span) = piece_span_bytes(piece_length, file_offset, file_bytes) else {
        return file_bytes;
    };
    if piece_span_is_compact(file_bytes, span) {
        file_bytes
    } else {
        span
    }
}

fn progress_of(
    handle: &ManagedTorrent,
    file_id: usize,
    file_bytes: u64,
    fetch_bytes: u64,
    arrived: u64,
) -> DownloadProgress {
    let stats = handle.stats();
    let (progress_bytes, mut finished, total_bytes) = {
        let (shown, total, done) = progress_amounts(
            stats.file_progress.get(file_id).copied(),
            file_bytes,
            fetch_bytes,
            arrived,
        );
        (shown, done, total)
    };
    let error = match stats.state {
        TorrentStatsState::Error => Some(
            stats
                .error
                .unwrap_or_else(|| "torrent entered an error state".into()),
        ),
        _ => None,
    };
    if error.is_some() {
        finished = false;
    }
    let (peers, connecting, speed_bps) = match stats.live.as_ref() {
        Some(live) => (
            live.snapshot.peer_stats.live,
            live.snapshot.peer_stats.connecting,
            live.download_speed.as_bytes(),
        ),
        None => (0, 0, 0),
    };
    DownloadProgress {
        peers,
        connecting,
        speed_bps,
        progress_bytes,
        total_bytes,
        finished,
        error,
    }
}

fn reject_packed(
    meta: &TorrentDownloadMeta,
    mode: &StreamMode,
    file_abs_offset: u64,
    total_bytes: u64,
) -> Result<(), DownloadError> {
    if matches!(mode, StreamMode::Nested { .. }) {
        return Err(DownloadError::Packed(
            "no download — this copy is inside an archive".into(),
        ));
    }
    let piece_length = meta.info.lengths().default_piece_length() as u64;
    let span = piece_span_bytes(piece_length, file_abs_offset, total_bytes).unwrap_or(u64::MAX);
    if covering_span_fits(total_bytes, span, DEFAULT_PIECE_CAP_BYTES) {
        return Ok(());
    }
    Err(DownloadError::Packed(format!(
        "no download — this copy sits in a {} piece, so the {} book cannot be fetched on its own",
        format_byte_size_iec(span),
        format_byte_size_iec(total_bytes),
    )))
}

fn file_span(meta: &TorrentDownloadMeta, file_id: usize) -> Result<(u64, u64), DownloadError> {
    let mut offset = 0u64;
    for (index, file) in meta.info.iter_file_details().enumerate() {
        if index == file_id {
            return Ok((file.len, offset));
        }
        offset = offset.saturating_add(file.len);
    }
    Err(DownloadError::NotFound(format!(
        "torrent has no file at index {file_id}"
    )))
}

fn info_hash_key(magnet: &str) -> anyhow::Result<String> {
    let parsed = Magnet::parse(magnet)?;
    let id = parsed
        .as_id20()
        .context("magnet link has no v1 info hash")?;
    Ok(id.as_string())
}

fn is_gzip_name(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    lower.ends_with(".gz") || lower.ends_with(".tgz")
}

fn content_type_for(extension: Option<&str>) -> String {
    let Some(extension) = extension.map(str::trim).filter(|ext| !ext.is_empty()) else {
        return "application/octet-stream".to_string();
    };
    mime_guess::from_path(format!("file.{extension}"))
        .first_or_octet_stream()
        .to_string()
}

fn random_token() -> String {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("os random");
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(32);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0xf) as usize] as char);
    }
    out
}

/// Browser download name: sanitized title, or the record id, plus the extension.
pub fn download_file_name(title: Option<&str>, record_id: &str, extension: Option<&str>) -> String {
    let extension = extension
        .map(|ext| ext.trim().trim_start_matches('.').to_ascii_lowercase())
        .filter(|ext| !ext.is_empty() && ext.len() <= 10 && ext.chars().all(|c| c.is_ascii_alphanumeric()));
    let mut stem = sanitize_stem(title.unwrap_or(""));
    if stem.is_empty() {
        stem = sanitize_stem(record_id);
    }
    if stem.is_empty() {
        stem = "download".to_string();
    }
    if stem.chars().count() > 120 {
        stem = stem.chars().take(120).collect();
        stem = stem.trim().trim_end_matches('.').to_string();
    }
    match extension {
        Some(extension) => {
            let suffix = format!(".{extension}");
            if stem.to_ascii_lowercase().ends_with(&suffix) {
                stem
            } else {
                format!("{stem}.{extension}")
            }
        }
        None => stem,
    }
}

fn sanitize_stem(raw: &str) -> String {
    let mut out = String::new();
    let mut spaced = false;
    for ch in raw.chars() {
        let skip = ch.is_control()
            || matches!(ch, '/' | '\\' | '"' | ':' | '*' | '?' | '<' | '>' | '|');
        if skip || ch.is_whitespace() {
            if !spaced && !out.is_empty() {
                out.push(' ');
                spaced = true;
            }
            continue;
        }
        spaced = false;
        out.push(ch);
    }
    out.trim().trim_matches('.').trim().to_string()
}

pub fn content_disposition(filename: &str) -> String {
    let fallback: String = filename
        .chars()
        .map(|ch| {
            if ch.is_ascii() && ch != '"' && ch != '\\' && !ch.is_control() {
                ch
            } else {
                '_'
            }
        })
        .collect();
    let encoded = percent_encode(filename);
    format!("attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}")
}

fn percent_encode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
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
    use super::{
        download_file_name, fetch_total, file_byte_progress, progress_amounts, retention_ttl,
        MemorySpan, TOKEN_DONE_TTL, TOKEN_TTL,
    };
    use crate::mem_storage::MemoryInner;
    use std::io::ErrorKind;
    use std::time::Duration;
    use tokio::io::AsyncReadExt;

    #[test]
    fn finished_file_expires_unless_the_browser_collects_it() {
        assert_eq!(retention_ttl(true, false), Duration::from_secs(300));
        assert_eq!(retention_ttl(false, true), TOKEN_DONE_TTL);
        assert_eq!(retention_ttl(false, false), TOKEN_TTL);
    }

    #[test]
    fn checksum_progress_does_not_finish_a_smaller_file() {
        // file_progress is empty during the initial checksum. A single piece
        // is often larger than the book (455 KiB here).
        let (bytes, finished) = file_byte_progress(None, 455 * 1024);
        assert_eq!(bytes, 0);
        assert!(!finished);
    }

    #[test]
    fn large_piece_progress_names_the_chunk() {
        let file = 455 * 1024;
        let piece = 256 * 1024 * 1024;
        let fetch = fetch_total(piece, 100, file);
        assert_eq!(fetch, piece);
        assert_eq!(progress_amounts(None, file, fetch, 0), (0, piece, false));
        let partial = 538 * 1024;
        assert_eq!(
            progress_amounts(None, file, fetch, partial),
            (partial, piece, false)
        );
        assert_eq!(
            progress_amounts(Some(file), file, fetch, partial),
            (piece, piece, true)
        );

        let small_piece = 64 * 1024 * 1024;
        assert_eq!(fetch_total(small_piece, 0, file), small_piece);
        let across = fetch_total(piece, piece - 10, file);
        assert_eq!(across, piece * 2);
        assert_eq!(
            progress_amounts(None, file, across, partial),
            (partial, piece * 2, false)
        );
    }

    #[test]
    fn compact_file_progress_stays_on_the_book() {
        let file = 455 * 1024;
        let fetch = fetch_total(4 * 1024 * 1024, 100, file);
        assert_eq!(fetch, file);
        assert_eq!(
            progress_amounts(Some(100), file, fetch, 999),
            (100, file, false)
        );
        assert_eq!(
            progress_amounts(Some(file), file, fetch, 999),
            (file, file, true)
        );
    }

    #[test]
    fn file_finishes_only_when_its_own_bytes_are_present() {
        assert_eq!(file_byte_progress(Some(100), 455), (100, false));
        assert_eq!(file_byte_progress(Some(455), 455), (455, true));
        assert_eq!(file_byte_progress(Some(900), 455), (455, true));
        assert_eq!(file_byte_progress(Some(0), 0), (0, false));
    }

    #[tokio::test]
    async fn memory_span_returns_the_range_and_errors_on_a_hole() {
        let storage = MemoryInner::filled_for_test(8, 0, b"01234567abcd", 24);
        let mut span = MemorySpan {
            storage: std::sync::Arc::clone(&storage),
            pos: 4,
            end: 12,
        };
        let mut got = Vec::new();
        span.read_to_end(&mut got).await.unwrap();
        assert_eq!(got, b"4567abcd");

        let mut hole = MemorySpan {
            storage,
            pos: 0,
            end: 24,
        };
        let err = hole.read_to_end(&mut Vec::new()).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Other);
        assert!(err.to_string().contains("not in memory"), "{err}");
    }

    #[test]
    fn filename_strips_path_and_quotes() {
        assert_eq!(
            download_file_name(Some("A/B: \"Title\""), "abc", Some("pdf")),
            "A B Title.pdf"
        );
    }

    #[test]
    fn filename_falls_back_to_record_id() {
        assert_eq!(
            download_file_name(Some("   "), "md5:abcd", Some(".EPUB")),
            "md5 abcd.epub"
        );
    }

    #[test]
    fn filename_without_extension() {
        assert_eq!(download_file_name(Some("Notes"), "id", None), "Notes");
    }
}
