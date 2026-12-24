use super::*;
use redb::{Durability, ReadableDatabase, TransactionError};
rustler::atoms! {write}
#[rustler::nif(schedule = "DirtyIo")]
fn probe<'a>(env: Env<'a>, h: ResourceArc<Handle>, ms: u32, mode: Atom) -> Term<'a> {
    let delay = || std::thread::sleep(std::time::Duration::from_millis(ms.min(1000) as u64));
    let result = if mode == io() {
        h.finish(|db| {
            delay();
            db.close().map_err(reason)?;
            Err(io())
        })
    } else if mode == write() {
        h.run(|db| {
            let mut tx = db.try_begin_write().map_err(|e| match e {
                TransactionError::WouldBlock => busy(),
                _ => storage(),
            })?;
            tx.set_durability(Durability::Immediate)
                .map_err(|_| storage())?;
            delay();
            tx.commit().map_err(|_| commit_unknown())
        })
    } else {
        h.run(|db| {
            let _snapshot = db.begin_read().map_err(|_| storage())?;
            delay();
            if mode == commit_unknown() {
                Err(mode)
            } else {
                Ok(())
            }
        })
    };
    response(env, result)
}

#[rustler::nif(schedule = "DirtyIo")]
fn active(h: ResourceArc<Handle>) -> Result<usize, Atom> {
    match &*lock(&h.0) {
        State::Open { db, .. } => Ok(Arc::strong_count(db) - 1),
        State::Closed(_) => Err(closed()),
        _ => Err(busy()),
    }
}

#[rustler::nif(schedule = "DirtyIo")]
fn cleanup_stats() -> (usize, bool) {
    cleanup::stats()
}

#[rustler::nif(schedule = "DirtyIo")]
fn malloc_bytes() -> Option<usize> {
    #[cfg(target_os = "macos")]
    {
        // A null zone requests totals across all malloc zones in this VM.
        let mut stats = std::mem::MaybeUninit::<libc::malloc_statistics_t>::zeroed();
        unsafe {
            libc::malloc_zone_statistics(std::ptr::null_mut(), stats.as_mut_ptr());
            Some(stats.assume_init().size_in_use)
        }
    }
    #[cfg(not(target_os = "macos"))]
    None
}

#[rustler::nif(schedule = "DirtyIo")]
fn unwind_probe<'a>(env: Env<'a>, h: ResourceArc<Handle>) -> Term<'a> {
    let result = catch_unwind(AssertUnwindSafe(|| {
        h.run(|_| std::panic::resume_unwind(Box::new(())))
    }));
    response(env, result.unwrap_or_else(|_| Err(storage())))
}

// Count requested live bytes in this test cdylib only. The process-wide macOS
// zone counters also include BEAM, libc and allocator bookkeeping.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

struct CountedSystem;
static LIVE: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOCATOR: CountedSystem = CountedSystem;

// SAFETY: forward every allocation, layout and pointer unchanged to System.
// Atomic bookkeeping neither allocates nor calls back into the runtime.
unsafe impl GlobalAlloc for CountedSystem {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(layout.size(), Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let result = unsafe { System.realloc(ptr, layout, size) };
        if !result.is_null() {
            LIVE.fetch_add(size.wrapping_sub(layout.size()), Ordering::Relaxed);
        }
        result
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(layout.size(), Ordering::Relaxed);
        }
        ptr
    }
}

#[rustler::nif]
fn rust_live_bytes() -> usize {
    LIVE.load(Ordering::Relaxed)
}
