# redb for Elixir

Store ordered binary keys and values in a local file. A single database handle supports concurrent readers, conditional writes across tables and bounded forward scans. The engine is Rust redb 5.0.1. Open only trusted local files. Native code runs inside the BEAM.

## Installation

Add `{:redb, "0.1.0"}` to your Mix dependencies when the package is available in your registry. Run `mix deps.get` and keep the generated lockfile. For a local checkout, use the path dependency below.

The Hex package includes precompiled NIFs for macOS arm64 and Linux x86_64 with glibc. Neither requires Rust to install. Checkouts and path dependencies build from source with Rust and Cargo (tested with 1.96.1).

For other targets or to rebuild the Hex dependency locally, install Rust and a native linker, then add this to your application's `config/config.exs` before compiling dependencies.

```elixir
import Config
config :rustler_precompiled, :force_build, redb: true
```

If already compiled, run `mix deps.compile redb --force`. A checksum mismatch stops the build. Restore a trusted copy of the package before retrying. Linux musl has no bundled binary.

## Try it

From the checkout, run

```sh
mix deps.get
mix run examples/catalog.exs
```

The [catalog example](examples/catalog.exs) creates a temporary file, writes a document and a secondary index in one transaction, checks a conflict, drains the writer and reopens the file to read two pages. It cleans up its own files.

To use a local checkout in another Mix project, add `{:redb, path: "../redb"}` to the dependencies, adjusting the path as needed. Run `mix deps.get`. With a fresh file in an existing directory, try

```elixir
{:ok, db} = Redb.open("catalog.redb", create: true)

try do
  :ok = Redb.write(db, [
    {:check, "docs", "42", :missing},
    {:put, "docs", "42", "draft"},
    {:put, "by_state", "draft/42", <<>>}
  ])

  {:ok, ["draft", <<>>]} =
    Redb.get_many(db, [{"docs", "42"}, {"by_state", "draft/42"}])
after
  :ok = Redb.close(db)
end
```

Repeating the write returns `{:error, :conflict}`. The example pattern matches on success to expose unexpected results. Applications should handle errors explicitly.

## Data and limits

- Use one handle per file. Share it across processes. Closing any alias closes the handle. The cache defaults to 64 MiB per database. Choose 4–1,024 MiB in bytes with `:cache_bytes`.
- Table names are case-sensitive ASCII identifiers starting with a letter and containing up to 63 letters, digits or underscores. Keys and values may be empty. Keys are at most 4 KiB and values at most 1 MiB.
- `get/3` returns `:missing` for an absent key or table. A stored empty binary returns `{:ok, <<>>}`. `get_many/2` preserves order and duplicates and returns `:missing` in each absent position. A single read observes one snapshot.
- `write/2` evaluates all checks against the original state, then applies mutations in order. Put all checks first and include at least one put or delete. Only puts create tables. Deleting an absent key succeeds.
- A batch or multi-read has at most 1,024 entries. Input and output each allow 8 MiB of binary payload, counting repeated fields. The cache and payload limits exclude BEAM term overhead.
- `scan/3` reads in binary key order. Use inclusive `:from` or exclusive `:after`, together with an optional exclusive `:before`. The defaults are 100 rows and 2 MiB per page. Resume with the last key returned in `{:after, key}`, keeping the upper bound. Stop on `:done`. Each page gets a new snapshot. Concurrent changes can affect subsequent pages. Budget for separate copies of repeated values.

## Handling failures

Calls return `{:error, reason}` on failure. The direct [API](lib/redb.ex) and [writer](lib/redb/writer.ex) declare the reason types.

| Reason | What to do |
|---|---|
| `:invalid_argument`, `:too_large` | Correct the request or reduce its size. If the first scan row cannot fit, increase the page byte budget within the limit. |
| `:not_found`, `:permission_denied`, `:locked` | Check the file path, permissions and existing owner. Creating a new database requires explicit `create: true`. |
| `:conflict` | No mutation was applied. Re-read before constructing another conditional write. |
| `:busy`, `:overloaded` | Bound producers. Retry with a limit and delay only when appropriate. A full writer refuses the request before accepting it. |
| `:closed`, `:unavailable` | Check lifecycle and prior errors. Stop using a quarantined handle. |
| `:commit_unknown` | The write may have committed. Drain outstanding work, close, reopen, and reconcile persisted state before retrying. |
| `:schema_mismatch`, `:upgrade_required` | Check table types and engine compatibility. Test upgrades on a copy of a closed file. |
| `:io`, `:corrupt`, `:storage` | Preserve the file and investigate the cause. Opening may trigger engine recovery. Never assume an I/O error proves corruption. |

Each handle admits eight active operations. Direct writers can contend. For queued writes use `Redb.Writer` with bounded capacity. Requests grouped in a commit share its outcome. Conditional requests run alone. Collect each ticket in the submitting process. `Redb.Writer.await(ticket, 100)` waits up to 100 ms. On `{:error, :timeout}`, await the same ticket again. The write remains accepted. Repeating the submission could apply it twice. After a final reply, further waits return `{:error, :invalid_argument}`. A flush is a barrier, so check each ticket separately. Monitor overloads with [Telemetry](lib/redb/telemetry.ex).

Writes use immediate durability, subject to the storage device honoring flushes. A caller exiting or losing a reply does not undo a commit. Stop producers, drain and stop the writer, then explicitly close the database. A busy close leaves active work in place. Repeating a completed close returns its original result. Garbage collection cannot report close errors.

## License

The Elixir wrapper and its native binding are available under the [MIT License](LICENSE). See [third-party notices](THIRD_PARTY.md) for the bundled binaries.
