//! A thread's stored messages while its history loads and later live messages arrive.

/// Replace a private file atomically, readable only by its owner.
pub fn replace_secret(path: &std::path::Path, contents: &str) -> anyhow::Result<()> {
    use std::io::Write as _;
    let name = path.file_name().ok_or_else(|| anyhow::anyhow!("{} names no file", path.display()))?;
    let mut temporary = name.to_owned();
    temporary.push(format!(".{}.tmp", std::process::id()));
    let temporary = path.with_file_name(temporary);
    let write = || -> anyhow::Result<()> {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(&temporary)?;
        #[cfg(unix)]
        file.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
        file.write_all(contents.as_bytes())?;
        Ok(())
    };
    let written = write().and_then(|()| std::fs::rename(&temporary, path).map_err(Into::into));
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    written
}

use ants_client::entry::Entry;
use ants_proto::ThreadId;

/// A thread's stored messages, as its history loads and messages on it are read from the stream meanwhile.
#[derive(Debug)]
pub struct History {
    pub thread: ThreadId,
    /// While loading, the messages on the thread read from the stream meanwhile, merged in once loaded.
    pub entries: Vec<Entry>,
    pub loading: bool,
    pub gone: bool,
}

impl History {
    /// The history of `thread`, to be loaded.
    pub fn new(thread: ThreadId) -> Self {
        Self { thread, entries: Vec::new(), loading: true, gone: false }
    }

    /// Take the messages read from the stream: insert older rows and replace repeats in place.
    pub fn stored(&mut self, entries: Vec<Entry>) {
        for entry in entries {
            if entry.thread_id != self.thread {
                continue;
            }
            match self.entries.binary_search_by_key(&entry.seq, |held| held.seq) {
                Ok(at) => self.entries[at] = entry,
                Err(at) => self.entries.insert(at, entry),
            }
        }
    }

    /// Take the history of `thread` read from the stream, if it is the one loading, merging in the messages read
    /// meanwhile; the read's error if it failed.
    pub fn loaded(&mut self, thread: &ThreadId, read: anyhow::Result<Vec<Entry>>) -> anyhow::Result<()> {
        if self.thread != *thread || !self.loading {
            return Ok(());
        }
        self.loading = false;
        self.gone = false;
        let mut entries = read?;
        let after = entries.last().map_or(0, |e| e.seq);
        entries.extend(std::mem::take(&mut self.entries).into_iter().filter(|e| e.seq > after));
        self.entries = entries;
        Ok(())
    }
}
