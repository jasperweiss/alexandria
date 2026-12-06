//! In-memory torrent piece storage.
//!
//! librqbit calls these methods while pieces arrive out of order. A download
//! stream records how far it has read, and pieces fully behind every cursor
//! are dropped so a large archive does not stay resident.

use std::collections::HashMap;
use std::io::IoSlice;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::Context;
use librqbit::file_info::FileInfo;
use librqbit::storage::{StorageFactory, StorageFactoryExt, TorrentStorage};
use librqbit::{ManagedTorrentShared, TorrentMetadata};

use crate::download::format_byte_size_iec;

/// Default per-torrent cap for piece bytes still waiting to be streamed.
pub const DEFAULT_PIECE_CAP_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Clone)]
struct FileSpan {
    offset_in_torrent: u64,
    len: u64,
}

struct PieceState {
    pieces: HashMap<u32, Vec<u8>>,
    stored_bytes: u64,
    /// Bytes actually written into each piece, merged so a repeated write
    /// does not count twice. Kept after the piece buffer is dropped.
    covered: HashMap<u32, PieceCover>,
    cursors: HashMap<u64, u64>,
}

/// Non-overlapping written ranges inside one piece, in piece-local offsets.
struct PieceCover {
    ranges: Vec<(u32, u32)>,
    bytes: u32,
}

impl PieceCover {
    fn add(&mut self, start: u32, end: u32) {
        if start >= end {
            return;
        }
        let mut start = start;
        let mut end = end;
        let mut index = 0;
        while index < self.ranges.len() {
            let (range_start, range_end) = self.ranges[index];
            if range_end < start {
                index += 1;
                continue;
            }
            if range_start > end {
                break;
            }
            start = start.min(range_start);
            end = end.max(range_end);
            self.ranges.remove(index);
        }
        self.ranges.insert(index, (start, end));
        self.bytes = self.ranges.iter().map(|(from, to)| to - from).sum();
    }

    fn bytes_in(&self, start: u32, end: u32) -> u32 {
        if start >= end {
            return 0;
        }
        self.ranges
            .iter()
            .map(|(range_start, range_end)| {
                let from = (*range_start).max(start);
                let to = (*range_end).min(end);
                if from < to { to - from } else { 0 }
            })
            .sum()
    }
}

/// Shared piece map for one torrent.
pub struct MemoryInner {
    piece_length: u32,
    total_length: u64,
    cap_bytes: u64,
    files: Vec<FileSpan>,
    next_cursor: AtomicU64,
    state: Mutex<PieceState>,
}

impl MemoryInner {
    fn new(piece_length: u32, total_length: u64, cap_bytes: u64, files: Vec<FileSpan>) -> Self {
        Self {
            piece_length,
            total_length,
            cap_bytes,
            files,
            next_cursor: AtomicU64::new(1),
            state: Mutex::new(PieceState {
                pieces: HashMap::new(),
                stored_bytes: 0,
                covered: HashMap::new(),
                cursors: HashMap::new(),
            }),
        }
    }

    fn from_metadata(metadata: &TorrentMetadata, cap_bytes: u64) -> anyhow::Result<Self> {
        let lengths = metadata.lengths();
        let piece_length = lengths.default_piece_length();
        if piece_length == 0 {
            anyhow::bail!("torrent piece length is 0");
        }
        let files = metadata
            .file_infos
            .iter()
            .map(|fi: &FileInfo| FileSpan {
                offset_in_torrent: fi.offset_in_torrent,
                len: fi.len,
            })
            .collect();
        Ok(Self::new(
            piece_length,
            lengths.total_length(),
            cap_bytes,
            files,
        ))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PieceState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn piece_len_of(&self, index: u32) -> u32 {
        let start = index as u64 * self.piece_length as u64;
        let end = (start + self.piece_length as u64).min(self.total_length);
        (end - start) as u32
    }

    fn piece_end(&self, index: u32) -> u64 {
        index as u64 * self.piece_length as u64 + self.piece_len_of(index) as u64
    }

    /// Remember a stream cursor at an absolute torrent offset.
    /// Pieces that end at or before every cursor are dropped.
    pub fn register_cursor(&self, abs_offset: u64) -> u64 {
        let id = self.next_cursor.fetch_add(1, Ordering::Relaxed);
        self.set_cursor(id, abs_offset);
        id
    }

    pub fn set_cursor(&self, id: u64, abs_offset: u64) {
        {
            let mut state = self.lock();
            state.cursors.insert(id, abs_offset);
        }
        self.discard_passed();
    }

    pub fn remove_cursor(&self, id: u64) {
        {
            let mut state = self.lock();
            state.cursors.remove(&id);
        }
        self.discard_passed();
    }

    fn discard_passed(&self) {
        let mut state = self.lock();
        let Some(min) = state.cursors.values().copied().min() else {
            return;
        };
        let expired: Vec<u32> = state
            .pieces
            .keys()
            .copied()
            .filter(|index| self.piece_end(*index) <= min)
            .collect();
        for index in expired {
            if let Some(buf) = state.pieces.remove(&index) {
                state.stored_bytes = state.stored_bytes.saturating_sub(buf.len() as u64);
            }
        }
    }

    fn write_abs(&self, mut abs: u64, mut buf: &[u8]) -> anyhow::Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        let end = abs
            .checked_add(buf.len() as u64)
            .context("write offset overflow")?;
        if end > self.total_length {
            anyhow::bail!(
                "write past end of torrent ({end} > {})",
                self.total_length
            );
        }
        let mut state = self.lock();
        while !buf.is_empty() {
            let index = (abs / self.piece_length as u64) as u32;
            let piece_off = (abs % self.piece_length as u64) as usize;
            let piece_len = self.piece_len_of(index) as usize;
            let n = (piece_len - piece_off).min(buf.len());
            if !state.pieces.contains_key(&index) {
                let next = state.stored_bytes + piece_len as u64;
                if next > self.cap_bytes {
                    anyhow::bail!(
                        "in-memory piece buffer exceeded {} while streaming; \
                         peers are delivering data faster than it can be sent",
                        format_byte_size_iec(self.cap_bytes)
                    );
                }
                state.pieces.insert(index, vec![0u8; piece_len]);
                state.stored_bytes = next;
            }
            let piece = state.pieces.get_mut(&index).expect("piece just inserted");
            piece[piece_off..piece_off + n].copy_from_slice(&buf[..n]);
            state
                .covered
                .entry(index)
                .or_insert_with(|| PieceCover {
                    ranges: Vec::new(),
                    bytes: 0,
                })
                .add(piece_off as u32, (piece_off + n) as u32);
            abs += n as u64;
            buf = &buf[n..];
        }
        Ok(())
    }

    /// Bytes written into the pieces that cover `span` beginning at the piece
    /// that contains `file_offset`. Repeated writes of the same bytes count once.
    pub fn received_covering(&self, file_offset: u64, span: u64) -> u64 {
        if span == 0 || self.piece_length == 0 {
            return 0;
        }
        let piece = self.piece_length as u64;
        let start = file_offset / piece * piece;
        let end = start.saturating_add(span).min(self.total_length);
        let state = self.lock();
        let mut total = 0u64;
        let mut at = start;
        while at < end {
            let index = (at / piece) as u32;
            let piece_off = (at % piece) as u32;
            let piece_end = self.piece_end(index).min(end);
            let within_end = piece_off + (piece_end - at) as u32;
            if let Some(cover) = state.covered.get(&index) {
                total += u64::from(cover.bytes_in(piece_off, within_end));
            }
            if piece_end <= at {
                break;
            }
            at = piece_end;
        }
        total
    }

    /// Copy bytes at an absolute torrent offset. Errors if a piece is absent.
    pub fn read_at(&self, abs: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.read_abs(abs, buf)
    }

    /// Error unless every piece overlapping `[abs, abs + len)` is stored.
    pub fn ensure_present(&self, abs: u64, len: u64) -> anyhow::Result<()> {
        if len == 0 {
            return Ok(());
        }
        let end = abs.checked_add(len).context("read offset overflow")?;
        if end > self.total_length {
            anyhow::bail!("read past end of torrent ({end} > {})", self.total_length);
        }
        let state = self.lock();
        let mut at = abs;
        while at < end {
            let index = (at / self.piece_length as u64) as u32;
            if !state.pieces.contains_key(&index) {
                anyhow::bail!(
                    "piece {index} is not in memory (not downloaded yet, or already streamed)"
                );
            }
            let next = self.piece_end(index);
            if next <= at {
                anyhow::bail!("piece {index} does not advance");
            }
            at = next;
        }
        Ok(())
    }

    fn read_abs(&self, mut abs: u64, mut buf: &mut [u8]) -> anyhow::Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        let end = abs
            .checked_add(buf.len() as u64)
            .context("read offset overflow")?;
        if end > self.total_length {
            anyhow::bail!("read past end of torrent ({end} > {})", self.total_length);
        }
        let state = self.lock();
        while !buf.is_empty() {
            let index = (abs / self.piece_length as u64) as u32;
            let piece_off = (abs % self.piece_length as u64) as usize;
            let piece_len = self.piece_len_of(index) as usize;
            let n = (piece_len - piece_off).min(buf.len());
            let piece = state.pieces.get(&index).with_context(|| {
                format!("piece {index} is not in memory (not downloaded yet, or already streamed)")
            })?;
            buf[..n].copy_from_slice(&piece[piece_off..piece_off + n]);
            abs += n as u64;
            buf = &mut buf[n..];
        }
        Ok(())
    }

    fn file_abs(&self, file_id: usize, offset: u64, len: usize) -> anyhow::Result<u64> {
        let file = self.files.get(file_id).context("no such file")?;
        let end = offset
            .checked_add(len as u64)
            .context("file offset overflow")?;
        if end > file.len {
            anyhow::bail!(
                "file {file_id} offset {offset}+{len} exceeds file length {}",
                file.len
            );
        }
        file.offset_in_torrent
            .checked_add(offset)
            .context("absolute offset overflow")
    }
}

#[derive(Clone)]
pub struct MemoryStorage {
    inner: Arc<MemoryInner>,
}

impl TorrentStorage for MemoryStorage {
    fn init(
        &mut self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
        _only_files: Option<&[usize]>,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let abs = self.inner.file_abs(file_id, offset, buf.len())?;
        self.inner.read_abs(abs, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        let abs = self.inner.file_abs(file_id, offset, buf.len())?;
        self.inner.write_abs(abs, buf)
    }

    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: [IoSlice<'_>; 2],
    ) -> anyhow::Result<usize> {
        let mut offset = offset;
        let mut size = 0;
        for slice in bufs {
            self.pwrite_all(file_id, offset, &slice)?;
            offset += slice.len() as u64;
            size += slice.len();
        }
        Ok(size)
    }

    fn remove_file(&self, _file_id: usize, _filename: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_directory_if_empty(&self, _path: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn ensure_file_length(&self, _file_id: usize, _length: u64) -> anyhow::Result<()> {
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(self.clone()))
    }
}

#[derive(Clone)]
pub struct MemoryStorageFactory {
    cap_bytes: u64,
    live: Arc<Mutex<HashMap<String, Arc<MemoryInner>>>>,
}

impl MemoryStorageFactory {
    pub fn new(cap_bytes: u64) -> Self {
        Self {
            cap_bytes,
            live: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn lookup(&self, info_hash: &str) -> Option<Arc<MemoryInner>> {
        self.live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(info_hash)
            .cloned()
    }

    pub fn forget(&self, info_hash: &str) {
        self.live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(info_hash);
    }
}

impl StorageFactory for MemoryStorageFactory {
    type Storage = MemoryStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        let inner = Arc::new(MemoryInner::from_metadata(metadata, self.cap_bytes)?);
        let key = shared.info_hash.as_string();
        self.live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, Arc::clone(&inner));
        Ok(MemoryStorage { inner })
    }

    fn clone_box(&self) -> librqbit::storage::BoxStorageFactory {
        self.clone().boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(cap: u64) -> MemoryInner {
        MemoryInner::new(
            16,
            40,
            cap,
            vec![FileSpan {
                offset_in_torrent: 0,
                len: 40,
            }],
        )
    }

    #[test]
    fn write_read_spans_piece_boundary() {
        let store = store(1024);
        let data: Vec<u8> = (1..=12).collect();
        store.write_abs(10, &data).unwrap();
        let mut got = [0u8; 12];
        store.read_abs(10, &mut got).unwrap();
        assert_eq!(got, data.as_slice());
    }

    #[test]
    fn discard_drops_pieces_behind_the_cursor() {
        let store = store(1024);
        let data: Vec<u8> = (1..=12).collect();
        store.write_abs(10, &data).unwrap();
        let cursor = store.register_cursor(0);
        store.set_cursor(cursor, 16);
        let err = store.read_abs(10, &mut [0u8; 1]).unwrap_err();
        assert!(
            err.to_string().contains("not in memory"),
            "{err:#}"
        );
        let mut tail = [0u8; 6];
        store.read_abs(16, &mut tail).unwrap();
        assert_eq!(tail, data[6..]);
    }

    #[test]
    fn received_covering_counts_new_bytes_once() {
        let store = MemoryInner::new(
            1024,
            4096,
            u64::MAX,
            vec![FileSpan {
                offset_in_torrent: 0,
                len: 4096,
            }],
        );
        store.write_abs(10, &[1u8; 100]).unwrap();
        store.write_abs(50, &[2u8; 100]).unwrap();
        assert_eq!(store.received_covering(10, 1024), 140);
        store.write_abs(10, &[3u8; 140]).unwrap();
        assert_eq!(store.received_covering(10, 1024), 140);
        store.write_abs(1024, &[4u8; 20]).unwrap();
        assert_eq!(store.received_covering(0, 2048), 160);
        assert_eq!(store.received_covering(0, 1024), 140);
    }

    #[test]
    fn cap_rejects_another_piece() {
        let store = store(16);
        store.write_abs(0, &[7u8; 16]).unwrap();
        let err = store.write_abs(16, &[8u8; 16]).unwrap_err();
        assert!(err.to_string().contains("piece buffer"), "{err:#}");
    }

    #[test]
    fn earliest_cursor_keeps_pieces_the_other_stream_still_needs() {
        let store = store(1024);
        store.write_abs(0, &[1u8; 32]).unwrap();
        let early = store.register_cursor(8);
        let late = store.register_cursor(32);
        assert!(store.read_abs(0, &mut [0u8; 1]).is_ok());
        store.remove_cursor(early);
        let _ = late;
        let err = store.read_abs(0, &mut [0u8; 1]).unwrap_err();
        assert!(err.to_string().contains("not in memory"), "{err:#}");
    }

    #[test]
    fn cursor_parked_at_zero_keeps_pieces_after_a_stream_moves_on() {
        let store = store(1024);
        store.write_abs(0, &[1u8; 32]).unwrap();
        let keep = store.register_cursor(0);
        let stream = store.register_cursor(0);
        store.set_cursor(stream, 32);
        store.remove_cursor(stream);
        assert!(store.read_abs(0, &mut [0u8; 1]).is_ok());
        let _ = keep;
    }

    #[test]
    fn ensure_present_rejects_a_missing_piece() {
        let store = store(1024);
        store.write_abs(0, &[1u8; 16]).unwrap();
        store.ensure_present(0, 16).unwrap();
        let mut got = [0u8; 4];
        store.read_at(0, &mut got).unwrap();
        assert_eq!(got, [1, 1, 1, 1]);
        let err = store.ensure_present(0, 32).unwrap_err();
        assert!(err.to_string().contains("not in memory"), "{err:#}");
    }

    impl MemoryInner {
        pub(crate) fn filled_for_test(
            piece_length: u32,
            at: u64,
            bytes: &[u8],
            total: u64,
        ) -> Arc<Self> {
            let inner = Self::new(
                piece_length,
                total,
                u64::MAX,
                vec![FileSpan {
                    offset_in_torrent: 0,
                    len: total,
                }],
            );
            if !bytes.is_empty() {
                inner.write_abs(at, bytes).unwrap();
            }
            Arc::new(inner)
        }
    }
}
