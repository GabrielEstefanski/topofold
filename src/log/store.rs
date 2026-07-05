//! Byte-level log storage: durable line appends, whole-log reads, and
//! truncation of a torn tail.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

pub(crate) const LOG_FORMAT_VERSION: u64 = 1;

/// First line of every log. Unknown extra fields are accepted so later
/// versions can add them without breaking this reader.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct Header {
    pub topofold_log: u64,
}

/// Append-only line storage for the command log.
///
/// Contract: `append` writes the whole line and makes it durable before
/// returning; `truncate` drops everything past `len` bytes. One process,
/// one writer per store; nothing here locks across processes.
pub trait LogStore {
    /// Appends one complete line (caller includes the trailing newline);
    /// durable when it returns. On `Err` the store makes a best effort
    /// to be left as if the call never happened; a torn prefix can
    /// remain only after a crash, or if that rollback itself fails.
    fn append(&mut self, line: &[u8]) -> io::Result<()>;
    /// Reads the whole log from the start.
    fn read_all(&mut self) -> io::Result<Vec<u8>>;
    /// Truncates the log to `len` bytes.
    fn truncate(&mut self, len: u64) -> io::Result<()>;
}

/// In-memory store for tests and embedding. Never fails.
#[derive(Default)]
pub struct MemLog {
    buf: Vec<u8>,
}

impl MemLog {
    /// An empty in-memory log.
    pub fn new() -> Self {
        Self::default()
    }

    /// A log pre-filled with `bytes`, e.g. a copy of another store.
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        MemLog { buf: bytes }
    }
}

impl LogStore for MemLog {
    fn append(&mut self, line: &[u8]) -> io::Result<()> {
        self.buf.extend_from_slice(line);
        Ok(())
    }

    fn read_all(&mut self) -> io::Result<Vec<u8>> {
        Ok(self.buf.clone())
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.buf.truncate(len as usize);
        Ok(())
    }
}

/// File-backed store: `append` seeks to the end, writes the whole line,
/// and syncs it, so every acknowledged line has reached the disk.
///
/// Single process, single writer: there is no file locking; a second
/// process writing the same file corrupts it. Seek-to-end (rather than
/// append mode) is safe under exactly that contract; see [`FileLog::open`].
pub struct FileLog {
    file: File,
}

impl FileLog {
    /// Opens `path` for reading and writing, creating the file when it
    /// does not exist.
    ///
    /// Writes seek to the end instead of using append mode: Windows
    /// denies `set_len` on append-mode handles, and the single-writer
    /// contract makes the two equivalent.
    ///
    /// On non-Unix platforms the durability of the file's directory entry
    /// (i.e. that the file survives a crash right after first creation)
    /// is left to the OS.
    ///
    /// # Errors
    ///
    /// Any `std::io::Error` from opening the file.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.as_ref())?;
        #[cfg(unix)]
        if let Some(parent) = path.as_ref().parent() {
            let dir = if parent.as_os_str().is_empty() {
                std::path::Path::new(".")
            } else {
                parent
            };
            File::open(dir)?.sync_all()?;
        }
        Ok(FileLog { file })
    }
}

impl LogStore for FileLog {
    fn append(&mut self, line: &[u8]) -> io::Result<()> {
        let end = self.file.seek(SeekFrom::End(0))?;
        let result = self
            .file
            .write_all(line)
            .and_then(|()| self.file.sync_data());
        if result.is_err() {
            // A failed append must not leave a partial line: a later
            // retry would bury it as a terminated, unparseable line.
            let _ = self.file.set_len(end);
        }
        result
    }

    fn read_all(&mut self) -> io::Result<Vec<u8>> {
        self.file.seek(SeekFrom::Start(0))?;
        let mut buf = Vec::new();
        self.file.read_to_end(&mut buf)?;
        Ok(buf)
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)?;
        self.file.sync_data()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memlog_appends_reads_and_truncates() {
        let mut log = MemLog::new();
        log.append(b"a\n").unwrap();
        log.append(b"bb\n").unwrap();
        assert_eq!(log.read_all().unwrap(), b"a\nbb\n");
        log.truncate(2).unwrap();
        assert_eq!(log.read_all().unwrap(), b"a\n");
    }

    #[test]
    fn filelog_round_trips_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cmd.log");
        {
            let mut log = FileLog::open(&path).unwrap();
            log.append(b"one\n").unwrap();
            log.append(b"two\n").unwrap();
        }
        let mut log = FileLog::open(&path).unwrap();
        assert_eq!(log.read_all().unwrap(), b"one\ntwo\n");
        log.truncate(4).unwrap();
        assert_eq!(log.read_all().unwrap(), b"one\n");
        log.append(b"three\n").unwrap();
        assert_eq!(log.read_all().unwrap(), b"one\nthree\n");
    }
}
