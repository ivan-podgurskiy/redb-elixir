// redb 5.0.1 performs immediate flushes synchronously on the calling
// thread. Never attribute another dirty worker's I/O to this write.
use super::monotonic_ns;
use redb::{BackendError, StorageBackend};
use std::{cell::Cell, ops::Bound};

#[derive(Clone, Copy, Default)]
struct Syncs {
    ns: i64,
    calls: u64,
}

thread_local! {
    static SYNCS: Cell<Option<Syncs>> = const { Cell::new(None) };
}

#[derive(Default)]
pub(super) struct Write {
    started: Option<i64>,
    committing: Option<i64>,
    ended: Option<i64>,
    staged: Syncs,
}

pub(super) type Breakdown = (i64, i64, i64, i64, u64, u64, bool);

impl Write {
    pub fn start(&mut self) {
        SYNCS.set(Some(Syncs::default()));
        self.started = Some(monotonic_ns());
    }

    pub fn commit<T>(&mut self, commit: impl FnOnce() -> T) -> T {
        self.staged = SYNCS.replace(Some(Syncs::default())).unwrap_or_default();
        self.committing = Some(monotonic_ns());
        let result = commit();
        self.ended = Some(monotonic_ns());
        result
    }

    pub fn finish(self) -> Breakdown {
        let end = self.ended.unwrap_or_else(monotonic_ns);
        let boundary = self.committing.unwrap_or(end);
        let current = SYNCS.take().unwrap_or_default();
        let (tx, commit) = if self.committing.is_some() {
            (self.staged, current)
        } else {
            (current, Syncs::default())
        };
        (
            boundary - self.started.unwrap_or(boundary),
            end - boundary,
            tx.ns,
            commit.ns,
            tx.calls,
            commit.calls,
            self.committing.is_some(),
        )
    }
}

impl Drop for Write {
    fn drop(&mut self) {
        // Also clear the dirty worker's slot during unwinding.
        SYNCS.set(None);
    }
}

#[derive(Debug)]
pub(super) struct Backend<B> {
    pub file: B,
    pub allow_empty: bool,
}

impl<B: StorageBackend> StorageBackend for Backend<B> {
    fn len(&self) -> Result<u64, BackendError> {
        let len = self.file.len()?;
        // create_with_backend can initialize an empty file. Preserve
        // Builder::open's refusal while redb holds the header lock.
        if len == 0 && !self.allow_empty {
            return Err(std::io::Error::from(std::io::ErrorKind::InvalidData).into());
        }
        Ok(len)
    }
    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.file.set_len(len)
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.file.read(offset, out)
    }
    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.file.write(offset, data)
    }
    fn sync_data(&self) -> Result<(), BackendError> {
        // No ERTS calls on cleanup threads or during open/close.
        let Some(mut syncs) = SYNCS.get() else {
            return self.file.sync_data();
        };
        let start = monotonic_ns();
        let result = self.file.sync_data();
        syncs.ns += monotonic_ns() - start;
        syncs.calls += 1;
        SYNCS.set(Some(syncs));
        result
    }
    fn close(&self) -> Result<(), BackendError> {
        self.file.close()
    }
    fn try_lock_range(&self, s: Bound<u64>, e: Bound<u64>) -> Result<bool, BackendError> {
        self.file.try_lock_range(s, e)
    }
    fn try_lock_shared_range(&self, s: Bound<u64>, e: Bound<u64>) -> Result<bool, BackendError> {
        self.file.try_lock_shared_range(s, e)
    }
    fn lock_range(&self, s: Bound<u64>, e: Bound<u64>) -> Result<(), BackendError> {
        self.file.lock_range(s, e)
    }
    fn lock_shared_range(&self, s: Bound<u64>, e: Bound<u64>) -> Result<(), BackendError> {
        self.file.lock_shared_range(s, e)
    }
    fn unlock_range(&self, s: Bound<u64>, e: Bound<u64>) -> Result<(), BackendError> {
        self.file.unlock_range(s, e)
    }
    fn query_lock_range(&self, s: Bound<u64>, e: Bound<u64>) -> Result<bool, BackendError> {
        self.file.query_lock_range(s, e)
    }
}
