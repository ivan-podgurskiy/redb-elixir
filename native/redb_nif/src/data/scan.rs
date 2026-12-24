use super::*;
use std::ops::Bound::{self, Excluded, Included, Unbounded};

rustler::atoms! {from, after, before, limit, max_bytes, done, packed}

struct Options<'a> {
    lower: Bound<&'a [u8]>,
    upper: Bound<&'a [u8]>,
    rows: usize,
    bytes: usize,
}

fn cap(term: Term, max: usize) -> Result<usize, Atom> {
    term.decode::<usize>()
        .ok()
        .filter(|n| (1..=max).contains(n))
        .ok_or_else(invalid_argument)
}

impl<'a> Options<'a> {
    fn parse(mut opts: Term<'a>, left: &mut usize) -> Result<Self, Atom> {
        let mut lower = Unbounded;
        let mut upper = Unbounded;
        let mut rows = None;
        let mut budget = None;
        while !opts.is_empty_list() {
            let (head, tail) = opts.list_get_cell().map_err(|_| invalid_argument())?;
            let (tag, value) = head
                .decode::<(Atom, Term)>()
                .map_err(|_| invalid_argument())?;
            if tag == from() && lower == Unbounded {
                lower = Included(bytes(value, left, MAX_KEY)?);
            } else if tag == after() && lower == Unbounded {
                lower = Excluded(bytes(value, left, MAX_KEY)?);
            } else if tag == before() && upper == Unbounded {
                upper = Excluded(bytes(value, left, MAX_KEY)?);
            } else if tag == limit() && rows.is_none() {
                rows = Some(cap(value, MAX_COUNT)?);
            } else if tag == max_bytes() && budget.is_none() {
                budget = Some(cap(value, MAX_BYTES)?);
            } else {
                return Err(invalid_argument());
            }
            opts = tail;
        }
        if let (Included(lo) | Excluded(lo), Excluded(hi)) = (lower, upper)
            && lo > hi
        {
            return Err(invalid_argument());
        }
        Ok(Self {
            lower,
            upper,
            rows: rows.unwrap_or(100),
            bytes: budget.unwrap_or(2 << 20),
        })
    }
}

// The callback may copy the slices but cannot retain a borrow of a redb guard.
// Return true only after seeing an in-range row beyond the page.
fn walk(
    db: &Database,
    name: &str,
    opts: &Options,
    mut emit: impl FnMut(&[u8], &[u8]),
) -> Result<bool, Atom> {
    let snapshot = db.begin_read().map_err(tx_error)?;
    let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(name);
    let table = match snapshot.open_table(definition) {
        Ok(table) => table,
        Err(TableError::TableDoesNotExist(_)) => return Ok(false),
        Err(e) => return Err(table_error(e)),
    };
    if let (Included(lo) | Excluded(lo), Excluded(hi)) = (opts.lower, opts.upper)
        && lo == hi
    {
        return Ok(false);
    }
    let mut remaining = opts.bytes;
    // Pagination only advances forward. Use one cursor and the same exclusive
    // end check for both returned rows and the single lookahead key.
    let mut cursor = table.lower_bound(opts.lower).map_err(storage_error)?;
    for index in 0..=opts.rows {
        let Some((key, value)) = cursor.next().map_err(storage_error)? else {
            return Ok(false);
        };
        let k = key.value();
        if matches!(opts.upper, Excluded(end) if k >= end) {
            return Ok(false);
        }
        if index == opts.rows {
            return Ok(true);
        }
        let v = value.value();
        if k.len() + v.len() > remaining {
            return if index == 0 {
                Err(too_large())
            } else {
                Ok(true)
            };
        }
        charge(&mut remaining, k.len(), MAX_KEY)?;
        charge(&mut remaining, v.len(), MAX_VALUE)?;
        emit(k, v);
    }
    Ok(false)
}

// Limit how much a caller must detach on a normal BEAM scheduler.
// Never publish uninitialized capacity, even on a short range or mixed page.
const PACKET_BYTES: usize = 64 * 1024;
struct Packet {
    data: rustler::OwnedBinary,
    used: usize,
}

impl Packet {
    fn push(&mut self, key: &[u8], value: &[u8]) -> bool {
        let end = self.used + 3 + key.len() + value.len();
        let Some(row) = self.data.as_mut_slice().get_mut(self.used..end) else {
            return false;
        };
        row[0] = key.len() as u8;
        row[1..3].copy_from_slice(&(value.len() as u16).to_be_bytes());
        let (k, v) = row[3..].split_at_mut(key.len());
        k.copy_from_slice(key);
        v.copy_from_slice(value);
        self.used = end;
        true
    }

    fn finish(self, env: Env) -> Term {
        let Self { mut data, used } = self;
        if used != data.len() && !data.realloc(used) {
            return copy_binary(env, &data.as_slice()[..used]);
        }
        data.release(env).encode(env)
    }
}

fn page<'a>(env: Env<'a>, db: &Database, name: Term<'a>, opts: Term<'a>) -> Result<Term<'a>, Atom> {
    let mut left = MAX_BYTES;
    let name = table_name(name, &mut left)?;
    let opts = Options::parse(opts, &mut left)?;
    // Batch a prefix only. On the first incompatible row, switch permanently
    // to direct terms so mixed pages never need a second walk or reordering.
    // Only detach small values on the caller. Larger copies stay on DirtyIo.
    let mut packet = None;
    let mut rows = Vec::new();
    let mut last_key = None;
    let more = walk(db, name, &opts, |k, v| {
        if rows.is_empty() && opts.rows >= 16 && k.len() <= 64 && (65..=256).contains(&v.len()) {
            if packet.is_none() {
                let estimate = opts.rows * (3 + k.len() + v.len());
                let capacity = estimate.min(opts.bytes + opts.rows * 3);
                packet = rustler::OwnedBinary::new(capacity.min(PACKET_BYTES))
                    .map(|data| Packet { data, used: 0 });
            }
            if let Some(p) = &mut packet
                && p.push(k, v)
            {
                return;
            }
        }
        if rows.is_empty() {
            rows.reserve_exact(opts.rows);
        }
        let key = copy_binary(env, k);
        let value = copy_binary(env, v);
        last_key = Some(key);
        rows.push((key, value).encode(env));
    })?;
    if let Some(packet) = packet {
        return Ok((packed(), packet.finish(env), rows, more).encode(env));
    }
    let cursor = if more {
        (after(), last_key.ok_or_else(too_large)?).encode(env)
    } else {
        done().encode(env)
    };
    Ok((ok(), rows, cursor).encode(env))
}

#[cfg(feature = "test-hooks")]
mod probe;

nif_pair!(
    "DirtyIo",
    scan_raw,
    timed_scan_raw,
    scan_impl,
    resource,
    name,
    opts
);
fn scan_impl<'a>(env: Env<'a>, resource: Term<'a>, name: Term<'a>, opts: Term<'a>) -> Term<'a> {
    handle(resource)
        .and_then(|h| h.run(|db| page(env, db, name, opts)))
        .unwrap_or_else(|e| (error(), e).encode(env))
}
