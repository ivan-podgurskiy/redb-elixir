// Test crate only. Measure whole passes instead of reading a clock for every field.
use super::*;
use std::hint::black_box;

rustler::atoms! {traverse, scratch, binaries, legacy}

fn control<'a>(
    env: Env<'a>,
    db: &Database,
    name: Term<'a>,
    opts: Term<'a>,
    mode: Atom,
) -> Result<Term<'a>, Atom> {
    let mut left = MAX_BYTES;
    let name = table_name(name, &mut left)?;
    let opts = Options::parse(opts, &mut left)?;
    if mode == legacy() {
        // Use the per-row encoder while keeping traversal identical.
        let mut rows: Vec<(Binary, Binary)> = Vec::new();
        let more = walk(db, name, &opts, |k, v| {
            let inspect = |s: &[u8]| Binary::from_term(copy_binary(env, s)).unwrap();
            rows.push((inspect(k), inspect(v)));
        })?;
        let cursor = if more {
            (after(), rows.last().ok_or_else(too_large)?.0).encode(env)
        } else {
            done().encode(env)
        };
        return Ok((ok(), rows, cursor).encode(env));
    }
    let mut count = 0usize;
    let mut size = 0usize;
    let mut account = |k: &[u8], v: &[u8]| {
        count += 1;
        size += k.len() + v.len();
    };
    let more = if mode == traverse() {
        walk(db, name, &opts, &mut account)?
    } else if mode == scratch() {
        // A single allocation outside the row loop, capped at the validated budget.
        let mut data = Vec::with_capacity(opts.bytes);
        let more = walk(db, name, &opts, |k, v| {
            account(k, v);
            data.extend_from_slice(k);
            data.extend_from_slice(v);
        })?;
        black_box(&data);
        more
    } else if mode == binaries() {
        walk(db, name, &opts, |k, v| {
            account(k, v);
            black_box((copy_binary(env, k), copy_binary(env, v)));
        })?
    } else {
        return Err(invalid_argument());
    };
    Ok((ok(), count, size, more).encode(env))
}

#[rustler::nif(schedule = "DirtyIo")]
fn scan_probe<'a>(
    env: Env<'a>,
    resource: Term<'a>,
    name: Term<'a>,
    opts: Term<'a>,
    mode: Atom,
) -> (Term<'a>, i64, i64) {
    let entered = crate::monotonic_ns();
    let reply = handle(resource)
        .and_then(|h| h.run(|db| control(env, db, name, opts, mode)))
        .unwrap_or_else(|e| (error(), e).encode(env));
    (reply, entered, crate::monotonic_ns())
}
