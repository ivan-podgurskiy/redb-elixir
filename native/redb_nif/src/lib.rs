// Both entry points run the same operation on the same dirty scheduler.
// Encode the ordinary reply before t2, including errors and large read results.
macro_rules! nif_pair {
    ($schedule:literal, $plain:ident, $timed:ident, $body:ident, $($arg:ident),+) => {
        #[rustler::nif(schedule = $schedule)]
        fn $plain<'a>(env: Env<'a>, $($arg: Term<'a>),+) -> Term<'a> {
            $body(env, $($arg),+).encode(env)
        }

        #[rustler::nif(schedule = $schedule)]
        fn $timed<'a>(env: Env<'a>, $($arg: Term<'a>),+) -> (Term<'a>, i64, i64) {
            let entered = crate::monotonic_ns();
            let reply = $body(env, $($arg),+).encode(env);
            let finished = crate::monotonic_ns();
            (reply, entered, finished)
        }
    };
}

fn monotonic_ns() -> i64 {
    use rustler::sys::{ErlNifTimeUnit::ERL_NIF_NSEC, enif_monotonic_time};
    // SAFETY: called inside a NIF with a valid time unit. ERTS shares
    // the origin and scale with System.monotonic_time(:nanosecond).
    unsafe { enif_monotonic_time(ERL_NIF_NSEC) }
}

mod cleanup;
mod data;
mod timing;
use redb::{ConcurrencyMode, Database, DatabaseError, StorageError};
use rustler::{Atom, Encoder, Env, ResourceArc, Term};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, MutexGuard};

rustler::atoms! {ok, error, invalid_argument, busy, closed, unavailable, storage, locked, not_found, permission_denied, io, corrupt, upgrade_required, commit_unknown}

fn reason(e: DatabaseError) -> Atom {
    use std::io::ErrorKind;
    match e {
        DatabaseError::DatabaseAlreadyOpen => locked(),
        DatabaseError::UpgradeRequired(_) => upgrade_required(),
        DatabaseError::Storage(StorageError::Corrupted(_)) => corrupt(),
        DatabaseError::Storage(StorageError::Io(e)) => match e.kind() {
            ErrorKind::NotFound => not_found(),
            ErrorKind::PermissionDenied => permission_denied(),
            _ => io(),
        },
        DatabaseError::Storage(StorageError::PreviousIo) => io(),
        _ => storage(),
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

const MAX_ACTIVE: usize = 8;

enum State {
    Opening,
    Open {
        db: Arc<Database>,
        quarantined: bool,
    },
    Closing,
    Closed(Result<(), Atom>),
}

struct Handle(Arc<Mutex<State>>);
#[rustler::resource_impl]
impl rustler::Resource for Handle {}

impl Handle {
    // The only other owner of State is the cleanup registry. Each operation
    // holds exactly one database Arc, released even when the operation unwinds.
    fn run<T>(&self, f: impl FnOnce(&Database) -> Result<T, Atom>) -> Result<T, Atom> {
        let db = match &*lock(&self.0) {
            State::Open {
                quarantined: true, ..
            } => return Err(unavailable()),
            State::Open { db, .. } => {
                // One Arc belongs to the handle itself.
                if Arc::strong_count(db) > MAX_ACTIVE {
                    return Err(busy());
                }
                Arc::clone(db)
            }
            State::Closed(_) => return Err(closed()),
            _ => return Err(busy()),
        };
        let result = f(&db);
        if matches!(&result, Err(e) if *e == commit_unknown())
            && let State::Open { quarantined, .. } = &mut *lock(&self.0)
        {
            *quarantined = true;
        }
        result
    }

    fn finish(&self, close_db: impl FnOnce(Database) -> Result<(), Atom>) -> Result<(), Atom> {
        let db = {
            let mut state = lock(&self.0);
            match &*state {
                State::Closed(result) => return *result,
                State::Open { db, .. } if Arc::strong_count(db) == 1 => (),
                _ => return Err(busy()),
            }
            let State::Open { db, .. } = std::mem::replace(&mut *state, State::Closing) else {
                return Err(storage());
            };
            db
        };
        let result = catch_unwind(AssertUnwindSafe(|| {
            close_db(Arc::try_unwrap(db).map_err(|_| storage())?)
        }))
        .unwrap_or_else(|_| Err(storage()));
        *lock(&self.0) = State::Closed(result);
        cleanup::release(self);
        result
    }
}

#[rustler::nif(schedule = "DirtyIo")]
fn open(path: Term, create: Term, cache: Term) -> Result<ResourceArc<Handle>, Atom> {
    open_impl(path, create, cache, false)
}

#[rustler::nif(schedule = "DirtyIo")]
fn timed_open<'a>(
    env: Env<'a>,
    path: Term<'a>,
    create: Term<'a>,
    cache: Term<'a>,
) -> (Term<'a>, i64, i64) {
    let entered = monotonic_ns();
    let result = open_impl(path, create, cache, true).encode(env);
    (result, entered, monotonic_ns())
}

fn open_impl(
    path: Term,
    create: Term,
    cache: Term,
    timed: bool,
) -> Result<ResourceArc<Handle>, Atom> {
    let path = path.decode::<String>().map_err(|_| invalid_argument())?;
    let create = create.decode::<bool>().map_err(|_| invalid_argument())?;
    let cache = cache.decode::<usize>().map_err(|_| invalid_argument())?;
    if !path.starts_with('/') || path.contains('\0') || !(4194304..=1073741824).contains(&cache) {
        return Err(invalid_argument());
    }
    open_database(cache, |builder| {
        if timed {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(create)
                .truncate(false)
                .open(path)?;
            builder.create_with_backend(timing::Backend {
                file: redb::backends::FileBackend::new(file),
                allow_empty: create,
            })
        } else if create {
            builder.create(path)
        } else {
            builder.open(path)
        }
    })
}

fn open_database(
    cache: usize,
    open_file: impl FnOnce(&redb::Builder) -> Result<Database, DatabaseError>,
) -> Result<ResourceArc<Handle>, Atom> {
    let handle = cleanup::reserve()?;
    let mut builder = Database::builder();
    builder
        .set_cache_size(cache)
        .set_concurrency_mode(ConcurrencyMode::ExclusiveWriter);
    match open_file(&builder) {
        Ok(db) => {
            *lock(&handle.0) = State::Open {
                db: Arc::new(db),
                quarantined: false,
            };
            Ok(ResourceArc::new(handle))
        }
        Err(e) => {
            cleanup::release(&handle);
            Err(reason(e))
        }
    }
}

fn response(env: Env, result: Result<(), Atom>) -> Term {
    match result {
        Ok(()) => ok().encode(env),
        Err(e) => (error(), e).encode(env),
    }
}

nif_pair!("DirtyIo", close, timed_close, close_impl, term);
fn close_impl<'a>(env: Env<'a>, term: Term<'a>) -> Term<'a> {
    response(
        env,
        term.decode::<ResourceArc<Handle>>()
            .map_err(|_| invalid_argument())
            .and_then(|h| h.finish(|db| db.close().map_err(reason))),
    )
}

#[cfg(feature = "test-hooks")]
mod faults;
#[cfg(feature = "test-hooks")]
mod test_hooks;

rustler::init!("Elixir.Redb.Native");
