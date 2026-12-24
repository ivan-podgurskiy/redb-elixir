use super::*;
use std::{sync::OnceLock, time::Duration};

const LIMIT: usize = 64;
struct Registry {
    slots: Vec<Arc<Mutex<State>>>,
    running: bool,
    draining: usize,
}
static REGISTRY: Mutex<Registry> = Mutex::new(Registry {
    slots: Vec::new(),
    running: false,
    draining: 0,
});

// Keep this exact image mapped for the VM lifetime, including after code purge.
// A background thread must never return into an unloaded NIF. No BEAM API
// (including atom creation) is called by the worker.
#[cfg(unix)]
fn pinned() -> bool {
    static PIN: OnceLock<bool> = OnceLock::new();
    *PIN.get_or_init(|| unsafe {
        let mut info = std::mem::MaybeUninit::uninit();
        let addr = pinned as *const () as *const libc::c_void;
        if libc::dladdr(addr, info.as_mut_ptr()) == 0 {
            return false;
        }
        let info = info.assume_init();
        if info.dli_fname.is_null() {
            return false;
        }
        let image = libc::dlopen(info.dli_fname, libc::RTLD_NOW | libc::RTLD_NOLOAD);
        !image.is_null()
            && libc::dlsym(image, c"nif_init".as_ptr()) == crate::nif_init as *const () as *mut _
    })
}
#[cfg(not(unix))]
fn pinned() -> bool {
    false
}

pub(super) fn reserve() -> Result<Handle, Atom> {
    if !pinned() {
        return Err(unavailable());
    }
    let mut registry = lock(&REGISTRY);
    if registry.slots.len() + registry.draining >= LIMIT {
        return Err(busy());
    }
    if !registry.running {
        std::thread::Builder::new()
            .name("redb-cleanup".into())
            .spawn(worker)
            .map_err(|_| unavailable())?;
        registry.running = true;
    }
    let handle = Handle(Arc::new(Mutex::new(State::Opening)));
    registry.slots.push(handle.0.clone());
    Ok(handle)
}

pub(super) fn release(handle: &Handle) {
    lock(&REGISTRY).slots.retain(|s| !Arc::ptr_eq(s, &handle.0));
}

fn worker() {
    loop {
        std::thread::sleep(Duration::from_millis(10));
        loop {
            let slot = {
                let mut registry = lock(&REGISTRY);
                if registry.slots.is_empty() {
                    registry.running = false;
                    return;
                }
                // GC only decrements an Arc. Once the registry is the sole
                // owner no new handle or operation can appear.
                let Some(i) = registry
                    .slots
                    .iter()
                    .position(|s| Arc::strong_count(s) == 1)
                else {
                    break;
                };
                registry.draining += 1;
                registry.slots.swap_remove(i)
            };
            let _ = catch_unwind(AssertUnwindSafe(|| drop(slot)));
            lock(&REGISTRY).draining -= 1;
        }
    }
}

#[cfg(feature = "test-hooks")]
pub(super) fn stats() -> (usize, bool) {
    let registry = lock(&REGISTRY);
    (registry.slots.len() + registry.draining, registry.running)
}
