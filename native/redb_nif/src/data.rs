use super::*;
use redb::{
    Durability, ReadTransaction, ReadableDatabase, ReadableTable, TableDefinition, TableError,
    TransactionError,
};
use rustler::{Binary, NewBinary};
use std::collections::HashSet;

rustler::atoms! {missing, check, put, delete, too_large, schema_mismatch, conflict}

const MAX_COUNT: usize = 1024;
const MAX_KEY: usize = 4096;
const MAX_VALUE: usize = 1 << 20;
const MAX_BYTES: usize = 8 << 20;

fn storage_error(e: StorageError) -> Atom {
    reason(DatabaseError::Storage(e))
}

fn table_error(e: TableError) -> Atom {
    match e {
        TableError::TableTypeMismatch(_)
        | TableError::TypeDefinitionChanged(_)
        | TableError::TableIsMultimap(_)
        | TableError::TableIsNotMultimap(_) => schema_mismatch(),
        TableError::Storage(e) => storage_error(e),
        _ => storage(),
    }
}

fn tx_error(e: TransactionError) -> Atom {
    match e {
        TransactionError::WouldBlock => busy(),
        TransactionError::Storage(e) => storage_error(e),
        _ => storage(),
    }
}

fn charge(left: &mut usize, len: usize, limit: usize) -> Result<(), Atom> {
    if len > limit || len > *left {
        return Err(too_large());
    }
    *left -= len;
    Ok(())
}

fn bytes<'a>(term: Term<'a>, left: &mut usize, limit: usize) -> Result<&'a [u8], Atom> {
    let data = term
        .decode::<Binary>()
        .map_err(|_| invalid_argument())?
        .as_slice();
    charge(left, data.len(), limit)?;
    Ok(data)
}

mod scan;

fn table_name<'a>(name: Term<'a>, left: &mut usize) -> Result<&'a str, Atom> {
    let name = bytes(name, left, 63)?;
    if !name.first().is_some_and(u8::is_ascii_alphabetic)
        || !name.iter().all(|c| c.is_ascii_alphanumeric() || *c == b'_')
    {
        return Err(invalid_argument());
    }
    std::str::from_utf8(name).map_err(|_| invalid_argument())
}

fn copy_binary<'a>(env: Env<'a>, data: &[u8]) -> Term<'a> {
    // The NewBinary already owns its BEAM term. Converting via Binary would
    // call enif_inspect_binary again for bytes we just initialized.
    let mut out = NewBinary::new(env, data.len());
    out.as_mut_slice().copy_from_slice(data);
    out.into()
}

struct Pair<'a> {
    name: &'a str,
    key: &'a [u8],
}

impl<'a> Pair<'a> {
    fn parse(name: Term<'a>, key: Term<'a>, left: &mut usize) -> Result<Self, Atom> {
        Ok(Self {
            name: table_name(name, left)?,
            key: bytes(key, left, MAX_KEY)?,
        })
    }

    fn table(&self) -> TableDefinition<'a, &'static [u8], &'static [u8]> {
        TableDefinition::new(self.name)
    }
}

// Rustler's ListIterator panics on improper tails. Decode one cell at a time
// and never traverse an excess element or allocate from an untrusted length.
fn request<'a, T>(
    mut list: Term<'a>,
    mut parse: impl FnMut(Term<'a>, &mut usize) -> Result<T, Atom>,
) -> Result<Vec<T>, Atom> {
    let mut left = MAX_BYTES;
    let mut items = Vec::new();
    while !list.is_empty_list() {
        let (head, tail) = list.list_get_cell().map_err(|_| invalid_argument())?;
        if items.len() == MAX_COUNT {
            return Err(too_large());
        }
        items.push(parse(head, &mut left)?);
        list = tail;
    }
    Ok(items)
}

fn handle(term: Term) -> Result<ResourceArc<Handle>, Atom> {
    term.decode().map_err(|_| invalid_argument())
}

nif_pair!(
    "DirtyIo",
    get_many,
    timed_get_many,
    get_many_impl,
    resource,
    list
);
fn get_many_impl<'a>(
    env: Env<'a>,
    resource: Term<'a>,
    list: Term<'a>,
) -> Result<Vec<Term<'a>>, Atom> {
    handle(resource)?.run(|db| {
        let pairs = request(list, |term, left| {
            let (name, key) = term.decode().map_err(|_| invalid_argument())?;
            Pair::parse(name, key, left)
        })?;
        let snapshot = db.begin_read().map_err(tx_error)?;
        let mut left = MAX_BYTES;
        pairs
            .into_iter()
            .map(|pair| {
                let table = match snapshot.open_table(pair.table()) {
                    Ok(t) => t,
                    Err(TableError::TableDoesNotExist(_)) => return Ok(missing().encode(env)),
                    Err(e) => return Err(table_error(e)),
                };
                let Some(value) = table.get(pair.key).map_err(storage_error)? else {
                    return Ok(missing().encode(env));
                };
                let data = value.value();
                charge(&mut left, data.len(), MAX_VALUE)?;
                Ok(copy_binary(env, data))
            })
            .collect()
    })
}

enum Action<'a> {
    Check(Option<&'a [u8]>),
    Put(&'a [u8]),
    Delete,
}

fn batch(list: Term) -> Result<Vec<(Pair, Action)>, Atom> {
    let mut mutated = false;
    let ops = request(list, |term, left| {
        let (tag, name, key, value) =
            if let Ok((tag, name, key, value)) = term.decode::<(Atom, Term, Term, Term)>() {
                (tag, name, key, Some(value))
            } else {
                let (tag, name, key) = term
                    .decode::<(Atom, Term, Term)>()
                    .map_err(|_| invalid_argument())?;
                (tag, name, key, None)
            };
        let pair = Pair::parse(name, key, left)?;
        let action = match value {
            Some(v) if tag == check() && !mutated => {
                let expected = if v.decode::<Atom>().ok() == Some(missing()) {
                    None
                } else {
                    Some(bytes(v, left, MAX_VALUE)?)
                };
                Action::Check(expected)
            }
            Some(v) if tag == put() => Action::Put(bytes(v, left, MAX_VALUE)?),
            None if tag == delete() => Action::Delete,
            _ => return Err(invalid_argument()),
        };
        mutated |= !matches!(action, Action::Check(_));
        Ok((pair, action))
    })?;
    if !mutated {
        return Err(invalid_argument());
    }
    Ok(ops)
}

// Validate before publishing to a writer queue. Use the same parser again
// at commit so the low-level API never trusts caller-supplied metadata.
nif_pair!(
    "DirtyCpu",
    batch_info,
    timed_batch_info,
    batch_info_impl,
    list
);
fn batch_info_impl(_: Env, list: Term) -> Result<(usize, usize, bool), Atom> {
    let ops = batch(list)?;
    let size = ops
        .iter()
        .map(|(pair, action)| {
            pair.name.len()
                + pair.key.len()
                + match action {
                    Action::Put(v) | Action::Check(Some(v)) => v.len(),
                    _ => 0,
                }
        })
        .sum();
    Ok((
        ops.len(),
        size,
        matches!(ops.first(), Some((_, Action::Check(_)))),
    ))
}

// WriteTransaction::open_table creates missing tables. Look up existence
// against a snapshot acquired AFTER reserving the sole writer. Track tables
// created by earlier puts so a following delete sees them.
fn exists(snapshot: &ReadTransaction, pair: &Pair) -> Result<bool, Atom> {
    match snapshot.open_table(pair.table()) {
        Ok(_) => Ok(true),
        Err(TableError::TableDoesNotExist(_)) => Ok(false),
        Err(e) => Err(table_error(e)),
    }
}

fn validate_stored(value: Option<&[u8]>) -> Result<(), Atom> {
    if value.is_some_and(|bytes| bytes.len() > MAX_VALUE) {
        return Err(too_large());
    }
    Ok(())
}

pub(super) fn apply(
    db: &Database,
    list: Term,
    fail_after_first: bool,
    mut timer: Option<&mut timing::Write>,
    before_commit: impl FnOnce() -> Result<(), Atom>,
) -> Result<(), Atom> {
    let ops = batch(list)?;
    if let Some(clock) = timer.as_mut() {
        clock.start();
    }
    let mut tx = db.try_begin_write().map_err(tx_error)?;
    tx.set_durability(Durability::Immediate)
        .map_err(|_| storage())?;
    let mut snapshot = None;
    let mut known = HashSet::new();
    for (pair, action) in ops {
        if !matches!(action, Action::Put(_)) && !known.contains(pair.name) {
            let original = match snapshot.as_ref() {
                Some(view) => view,
                None => snapshot.insert(db.begin_read().map_err(tx_error)?),
            };
            if !exists(original, &pair)? {
                if matches!(action, Action::Check(Some(_))) {
                    return Err(conflict());
                }
                continue;
            }
        }
        known.insert(pair.name);
        let mut table = tx.open_table(pair.table()).map_err(table_error)?;
        let previous = match action {
            Action::Check(expected) => {
                let actual = table.get(pair.key).map_err(storage_error)?;
                let value = actual.as_ref().map(|guard| guard.value());
                validate_stored(value)?;
                if value != expected {
                    return Err(conflict());
                }
                continue;
            }
            Action::Put(value) => table.insert(pair.key, value),
            Action::Delete => table.remove(pair.key),
        }
        .map_err(storage_error)?;
        validate_stored(previous.as_ref().map(|guard| guard.value()))?;
        if fail_after_first {
            return Err(storage());
        }
    }
    drop(snapshot);
    before_commit()?;
    match timer {
        Some(clock) => clock.commit(|| tx.commit()),
        None => tx.commit(),
    }
    .map_err(|_| commit_unknown())
}

#[rustler::nif(schedule = "DirtyIo")]
fn write<'a>(env: Env<'a>, resource: Term<'a>, list: Term<'a>) -> Term<'a> {
    write_impl(env, resource, list, None)
}

#[rustler::nif(schedule = "DirtyIo")]
fn timed_write<'a>(
    env: Env<'a>,
    resource: Term<'a>,
    list: Term<'a>,
) -> (Term<'a>, i64, i64, timing::Breakdown) {
    let entered = monotonic_ns();
    let mut timer = timing::Write::default();
    let reply = write_impl(env, resource, list, Some(&mut timer));
    let breakdown = timer.finish();
    (reply, entered, monotonic_ns(), breakdown)
}

fn write_impl<'a>(
    env: Env<'a>,
    resource: Term<'a>,
    list: Term<'a>,
    timer: Option<&mut timing::Write>,
) -> Term<'a> {
    response(
        env,
        handle(resource).and_then(|h| h.run(|db| apply(db, list, false, timer, || Ok(())))),
    )
}

#[cfg(feature = "test-hooks")]
#[rustler::nif(schedule = "DirtyIo")]
fn fail_write<'a>(env: Env<'a>, resource: Term<'a>, list: Term<'a>) -> Term<'a> {
    response(
        env,
        handle(resource).and_then(|h| h.run(|db| apply(db, list, true, None, || Ok(())))),
    )
}
