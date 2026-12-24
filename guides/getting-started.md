# Getting started

Use redb when one BEAM instance owns an ordered key-value file on local storage. One handle supports concurrent readers and atomic updates across tables. Open only trusted files. The native engine runs inside your VM.

## Installation

For a registry containing redb `0.1.0`, add `{:redb, "0.1.0"}` to your Mix dependencies. Run `mix deps.get` and keep the lockfile to pin the package checksum.

For a sibling checkout, add `{:redb, path: "../redb"}` to the dependencies in your Mix project and run `mix deps.get`. This path needs a Rust toolchain and a linker. The tested source build uses Rust 1.96.1.

The Hex package includes precompiled NIFs for macOS arm64 and Linux x86_64 with glibc. RustlerPrecompiled checks the selected archive before loading it. A checksum error requires a trusted replacement. Linux musl has no bundled library. To build from source, set `config :rustler_precompiled, :force_build, redb: true` in your application's `config/config.exs` before compiling. Recompile an existing dependency with `mix deps.compile redb --force`.

Previous builds of the library were tested on macOS 15.8.3 and Ubuntu 24.04 (glibc 2.39) with both installation modes. Tested Elixir/OTP pairs were 1.18.0/25, 1.18.4/26, 1.18.3/27, 1.19.5/28 and 1.20.5/29.

## Write a document and its index

Run each guide in a scratch directory with the application started by `mix run`. The examples use fresh filenames and assert results so unexpected outcomes are visible. In a service, handle [errors explicitly](errors.md).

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

  :ok = Redb.put(db, "docs", "43", "published")
  {:ok, [{"42", "draft"}], {:after, key}} =
    Redb.scan(db, "docs", from: "4", before: "5", limit: 1)

  {:ok, [{"43", "published"}], :done} =
    Redb.scan(db, "docs", after: key, before: "5", limit: 1)
after
  :ok = Redb.close(db)
end
```

`create: true` also opens existing files. The check prevents overwriting an existing document. Checks precede mutations and observe the original transaction state. `Redb.get/3` returns `:missing` for an absent key or table. Use `:missing` in a check to require absence. An empty binary is a stored value. A missing file on open yields `{:error, :not_found}`. `Redb.get_many/2` preserves request order and marks individual gaps with `:missing`.

Keys sort by binary bytes. Keep the exclusive upper bound on subsequent pages. Every call to `Redb.scan/3` takes a new snapshot, so a concurrent write ahead of the cursor can appear on a later page. See `Redb` for size and concurrency limits.

Next, [supervise writes and shut down safely](supervision.md).
