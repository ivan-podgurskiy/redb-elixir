# Errors and backpressure

## Refuse excess work

`Redb.Writer.submit/2` either rejects a request immediately or returns a ticket. Collect the result in the submitting process. `Redb.Writer.await(ticket)` waits indefinitely. `Redb.Writer.await(ticket, milliseconds)` bounds the wait and zero polls for an available result.

On `{:error, :timeout}`, keep the ticket and await it again. An accepted write can commit even after a timeout or caller exit. Resubmitting it may duplicate work. A final reply consumes the ticket, including a conflict or `:commit_unknown`. A subsequent wait or a wait in another process returns `{:error, :invalid_argument}`. Collect every outstanding reply so its monitor and tracking entry can be released.

The example deliberately fills a single slot. The long poll interval keeps the first request pending until the explicit flush. The rejected update never reaches the database.

```elixir
{:ok, db} = Redb.open("pressure.redb", create: true)

try do
  {:ok, writer} = Redb.Writer.start_link(db: db, capacity: 1, flush_interval: 60_000)

  try do
    {:ok, ticket} = Redb.Writer.submit(writer, [{:put, "docs", "42", "draft"}])

    {:error, :timeout} = Redb.Writer.await(ticket, 0)

    response =
      case Redb.Writer.submit(writer, [{:put, "docs", "43", "later"}]) do
        {:error, :overloaded} -> :retry_later
        {:error, reason} -> {:failed, reason}
        {:ok, accepted} -> Redb.Writer.await(accepted)
      end

    :retry_later = response
    %{pending: 1, overloaded: 1} = Redb.Writer.stats(writer)
    :ok = Redb.Writer.flush(writer)
    :ok = Redb.Writer.await(ticket)
    {:error, :invalid_argument} = Redb.Writer.await(ticket, 0)
    :missing = Redb.get(db, "docs", "43")
  after
    :ok = Redb.Writer.stop(writer)
  end
after
  :ok = Redb.close(db)
end
```

In a service, bound producer concurrency and outstanding tickets. Translate `:retry_later` into a temporary refusal upstream, or retry a rejected request with a deadline, jitter and a small attempt limit. Avoid an unbounded second queue. Capacity includes in-flight requests. Observe overloads with `Redb.Telemetry` and use `Redb.Writer.stats/1` for snapshots. An unconditional batch shares a single commit result. Set `batch_size: 1` for independent outcomes. Conditional requests run alone.

## Resolve a stale update

A failed check rolls back the entire request. Read the current record and ask the caller to resolve the conflict.

```elixir
{:ok, db} = Redb.open("conflict.redb", create: true)

try do
  :ok = Redb.put(db, "docs", "42", "published")

  result =
    case Redb.write(db, [
           {:check, "docs", "42", "draft"},
           {:put, "docs", "42", "edited"}
         ]) do
      :ok -> :saved
      {:error, :conflict} -> {:stale, Redb.get(db, "docs", "42")}
      {:error, reason} -> {:failed, reason}
    end

  {:stale, {:ok, "published"}} = result
after
  :ok = Redb.close(db)
end
```

## When the outcome is unknown

A native `:commit_unknown` quarantines the handle. Losing the writer before its reply can also return `:commit_unknown`. Neither outcome proves a rollback. Stop intake, [drain and close](supervision.md), then reopen the original file without `create: true`. Check a stable request ID stored atomically with the mutation. If a matching receipt exists, return the stored result. If the outcome still cannot be established, escalate for reconciliation. Never blindly replay a debit or another non-idempotent operation.

This rehearsal discards a successful reply and reconciles after reopening. In a service, use a unique request ID, bind the receipt to the original operation and keep it for at least the retry window.

```elixir
{:ok, db} = Redb.open("receipts.redb", create: true)
try do
  _ignored_reply = Redb.write(db, [
    {:check, "receipts", "req-7", :missing},
    {:put, "docs", "42", "approved"},
    {:put, "receipts", "req-7", "approved:42"}
  ])
after
  :ok = Redb.close(db)
end

{:ok, recovered} = Redb.open("receipts.redb")
try do
  {:ok, "approved:42"} = Redb.get(recovered, "receipts", "req-7")
  {:ok, "approved"} = Redb.get(recovered, "docs", "42")
after
  :ok = Redb.close(recovered)
end
```

## Other failures

| Signal | Action |
| --- | --- |
| `:busy` | Reduce active operations or competing direct writers. Defer the request within a bounded retry budget. |
| `:locked` | Find the existing file owner. Reuse its handle or wait for proper shutdown. |
| `:closed`, `:unavailable` | Stop using the stale handle or writer. Investigate the owner and prior failures. |
| `:invalid_argument`, `:too_large` | Validate names and sizes. Adjust page limits. Splitting a write changes atomicity. |
| `:not_found` on open, `:permission_denied` | Check the path and permissions. Avoid creating a replacement for missing production data. |
| `:schema_mismatch`, `:upgrade_required` | Check table types and [test the upgrade on a copy](upgrading.md). |
| `:io`, `:storage`, `:corrupt` | Stop writes, preserve the file and investigate storage. An I/O error alone does not diagnose corruption. |
