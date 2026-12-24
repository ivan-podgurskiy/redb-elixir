# OTP supervision and shutdown

Use one handle per file. The owner opens it before starting the tree and closes it after the tree stops. Pass that same handle to readers. Route writes through one `Redb.Writer` per handle. The library application starts its registry automatically as a Mix dependency.

## A supervised writer

Here the calling process owns the handle for the lifetime of the supervisor. The long poll interval makes it easy to exercise shutdown with an outstanding ticket. Use the normal 2 ms default for ordinary work.

```elixir
{:ok, db} = Redb.open("supervised.redb", create: true)

try do
  children = [
    {Redb.Writer, db: db, name: CatalogWriter, capacity: 32, flush_interval: 60_000}
  ]

  {:ok, tree} = Supervisor.start_link(children, strategy: :one_for_one)

  ticket =
    try do
      {:ok, ticket} = Redb.Writer.submit(CatalogWriter, [{:put, "docs", "42", "saved"}])
      ticket
    after
      :ok = Supervisor.stop(tree, :normal, :infinity)
    end

  :ok = Redb.Writer.await(ticket)
  {:ok, "saved"} = Redb.get(db, "docs", "42")
after
  :ok = Redb.close(db)
end

{:ok, reopened} = Redb.open("supervised.redb")
try do
  {:ok, "saved"} = Redb.get(reopened, "docs", "42")
after
  :ok = Redb.close(reopened)
end
```

In a long-running OTP application, open in `c:Application.start/2`, start the supervisor and return `{:ok, supervisor, db}`. Close the handle on startup failure. Use `c:Application.prep_stop/1` to stop intake and wait for active callers. The application controller then stops the tree. In `c:Application.stop/1` close the handle and report any failure. Keep a distinct registered name per database. The writer has a transient restart policy. A normal stop leaves it stopped. An abnormal exit can leave submitted work with an unknown outcome.

## Shutdown checklist

1. Stop accepting requests. Start producer children **after** the writer so they stop first in reverse child order. Let each producer await its own tickets before it exits. Join readers too.
2. While the writer is alive, `Redb.Writer.flush/1` can wait for earlier requests. It leaves admission open. Check each ticket separately. A successful barrier says nothing about an individual write result.
3. Stop the supervisor as above, or use `Redb.Writer.stop/1` for a standalone writer. Orderly shutdown seals admission and drains accepted requests. The example keeps the submitting process alive to collect its reply after shutdown.
4. Call `Redb.close/1` once all users have finished. It closes every alias. On `:busy`, wait for active operations to finish before trying again. Report other close errors and preserve the file. Do not rely on garbage collection to report failures.

Supervisor shutdown can wait on storage. Give the service manager enough time to drain. A kill or VM crash can bypass cleanup. If a reply is missing, follow [the recovery procedure](errors.md) before replaying any write. For a deployment, continue with [upgrading](upgrading.md).
