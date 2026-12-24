// Only linked into the test NIF. The backend holds plain Rust state so it
// never calls into BEAM when the last resource is drained by the GC worker.
use super::*;
use redb::{BackendError, StorageBackend, backends::FileBackend};
use std::sync::atomic::{AtomicBool, Ordering};
use std::{fs::OpenOptions, ops::Bound, time::Duration};

#[derive(Debug, Clone, Copy, PartialEq, rustler::NifUnitEnum)]
enum Fault {
    Read,
    Write,
    DiskFull,
    Growth,
    PartialWrite,
    Sync,
    AfterSync,
    Close,
    PauseBeforeCommit,
    PausePartialWrite,
    PauseSync,
    PauseAfterSync,
}

#[derive(Debug, Default)]
struct Control {
    armed: Mutex<Option<Fault>>,
    hit: AtomicBool,
}

impl Control {
    fn arm(&self, action: Fault) {
        let mut armed = lock(&self.armed);
        self.hit.store(false, Ordering::Release);
        *armed = Some(action);
    }

    fn take(&self, fault: Fault) -> bool {
        let mut armed = lock(&self.armed);
        if *armed != Some(fault) {
            return false;
        }
        *armed = None;
        true
    }

    fn check(&self, fault: Fault, errno: i32) -> Result<(), BackendError> {
        if self.take(fault) {
            self.hit.store(true, Ordering::Release);
            return Err(std::io::Error::from_raw_os_error(errno).into());
        }
        Ok(())
    }

    // Signal only once the target operation is parked. The child checks
    // the flag again before self-termination to reject expired barriers.
    fn barrier(&self) -> Result<(), BackendError> {
        self.hit.store(true, Ordering::Release);
        std::thread::sleep(Duration::from_secs(15));
        self.hit.store(false, Ordering::Release);
        Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into())
    }
}

#[derive(Debug)]
struct Backend {
    file: FileBackend,
    control: Arc<Control>,
}

impl StorageBackend for Backend {
    fn len(&self) -> Result<u64, BackendError> {
        self.file.len()
    }
    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.control.check(Fault::Growth, libc::ENOSPC)?;
        self.file.set_len(len)
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.control.check(Fault::Read, libc::EIO)?;
        self.file.read(offset, out)
    }
    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.control.check(Fault::DiskFull, libc::ENOSPC)?;
        self.control.check(Fault::Write, libc::EIO)?;
        if data.len() > 1 {
            let pause = self.control.take(Fault::PausePartialWrite);
            if pause || self.control.take(Fault::PartialWrite) {
                self.file.write(offset, &data[..data.len() / 2])?;
                if pause {
                    return self.control.barrier();
                }
                self.control.hit.store(true, Ordering::Release);
                return Err(std::io::Error::from_raw_os_error(libc::EIO).into());
            }
        }
        self.file.write(offset, data)
    }
    fn sync_data(&self) -> Result<(), BackendError> {
        if self.control.take(Fault::PauseSync) {
            // Only a pre-sync pause may resume. Crash tests leave it parked.
            let deadline = std::time::Instant::now() + Duration::from_secs(15);
            self.control.hit.store(true, Ordering::Release);
            while self.control.hit.load(Ordering::Acquire) {
                if std::time::Instant::now() >= deadline {
                    self.control.hit.store(false, Ordering::Release);
                    return Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into());
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        self.control.check(Fault::Sync, libc::EIO)?;
        self.file.sync_data()?;
        if self.control.take(Fault::PauseAfterSync) {
            return self.control.barrier();
        }
        self.control.check(Fault::AfterSync, libc::EIO)
    }
    fn close(&self) -> Result<(), BackendError> {
        self.file.close()?;
        self.control.check(Fault::Close, libc::EIO)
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

struct Switch(Arc<Control>);
#[rustler::resource_impl]
impl rustler::Resource for Switch {}

#[rustler::nif(schedule = "DirtyIo")]
fn fault_open(path: String) -> Result<(ResourceArc<Handle>, ResourceArc<Switch>), Atom> {
    let control = Arc::new(Control::default());
    let handle = open_database(4 << 20, |builder| {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        builder.create_with_backend(timing::Backend {
            allow_empty: true,
            file: Backend {
                file: FileBackend::new(file),
                control: control.clone(),
            },
        })
    })?;
    Ok((handle, ResourceArc::new(Switch(control))))
}

#[rustler::nif(schedule = "DirtyIo")]
fn fault_arm(control: ResourceArc<Switch>, action: Fault) -> Atom {
    control.0.arm(action);
    ok()
}

#[rustler::nif]
fn fault_hit(control: ResourceArc<Switch>) -> bool {
    control.0.hit.load(Ordering::Acquire)
}

#[rustler::nif]
fn resume_sync(control: ResourceArc<Switch>) -> Atom {
    control.0.hit.store(false, Ordering::Release);
    ok()
}

#[rustler::nif(schedule = "DirtyIo")]
fn fault_write<'a>(
    env: Env<'a>,
    h: ResourceArc<Handle>,
    list: Term<'a>,
    control: ResourceArc<Switch>,
    action: Fault,
) -> Term<'a> {
    response(
        env,
        h.run(|db| {
            // File growth may itself issue sync_data during insert. Arm only
            // after staging every mutation so this targets commit exclusively.
            data::apply(db, list, false, None, || {
                if action == Fault::PauseBeforeCommit {
                    return control.0.barrier().map_err(|_| storage());
                }
                control.0.arm(action);
                Ok(())
            })
        }),
    )
}
