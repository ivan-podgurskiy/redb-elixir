defmodule Redb do
  @moduledoc """
  A shared local redb database. Close explicitly to observe errors.
  Dropping the last reference releases the file asynchronously.
  Use `Redb.Writer` to serialize concurrent writes with bounded admission
  and group independent requests into one commit.
  See `Redb.Telemetry` for operation and writer metrics.

  ## Limits and ownership

  Use one handle per local file. A handle admits up to eight active operations
  including reads. Bound concurrency in the application. A ninth operation,
  a competing direct writer or a close during active work can return
  `{:error, :busy}`. Opening a file already owned by another handle returns
  `{:error, :locked}`. The native cleanup registry has 64 slots including
  handles being opened or drained.

  Tables use ASCII names matching `[A-Za-z][A-Za-z0-9_]{0,62}`. Keys and
  values are arbitrary binaries, including empty binaries. Each key is at
  most 4 KiB and each value at most 1 MiB. Returned bytes belong to the BEAM.
  Repeated values count separately toward the payload limit and may occupy
  separate memory. Cache size does not bound the memory of returned pages.

  ## Failure handling

  A successful write commits with immediate durability, subject to storage
  honoring sync requests. The library never retries a write automatically.
  A `:conflict` means a check failed and no mutation was applied. Re-read
  before attempting a new conditional write. For `:busy`, reduce concurrency
  or use bounded retries. Stop producers and drain a writer before closing.

  A native `:commit_unknown` quarantines the handle. Drain outstanding work,
  close, reopen and inspect persisted state before deciding whether to retry.
  A lost writer reply can also leave the outcome unknown. Caller exit does
  not cancel an operation already in progress. An error from closing a file
  must be handled explicitly.
  """
  alias Redb.Telemetry
  @opaque db :: reference()
  @typedoc "Reasons returned in error tuples by direct database operations."
  @type reason ::
          :invalid_argument
          | :too_large
          | :busy
          | :locked
          | :closed
          | :unavailable
          | :conflict
          | :schema_mismatch
          | :not_found
          | :permission_denied
          | :io
          | :corrupt
          | :upgrade_required
          | :storage
          | :commit_unknown

  @type open_option :: {:create, boolean()} | {:cache_bytes, 4_194_304..1_073_741_824}
  @mib 1_048_576

  @doc """
  Opens a trusted local path. Pass `create: true` to create or open.
  The parent directory must exist. The cache defaults to 64 MiB and accepts
  4–1,024 MiB in bytes. Opening a missing file without `create: true` returns
  `{:error, :not_found}`.
  redb may perform automatic recovery on open.
  """
  @spec open(binary(), [open_option()]) :: {:ok, db()} | {:error, reason()}
  def open(path, opts \\ [])

  def open(path, opts), do: Telemetry.operation(:open, fn -> do_open(path, opts) end)

  defp do_open(path, opts) when is_binary(path) and path != "" do
    with true <- String.valid?(path) and not String.contains?(path, <<0>>),
         {:ok, options} <- options(opts, %{}) do
      Redb.NativeTiming.open(
        Path.expand(path),
        Map.get(options, :create, false),
        Map.get(options, :cache_bytes, 64 * @mib)
      )
    else
      _ -> {:error, :invalid_argument}
    end
  end

  defp do_open(_, _), do: {:error, :invalid_argument}

  defp options([], acc), do: {:ok, acc}

  defp options([{key, value} | tail], acc)
       when key in [:create, :cache_bytes] and not is_map_key(acc, key) do
    options(tail, Map.put(acc, key, value))
  end

  defp options(_, _), do: :error

  @doc """
  Closes all aliases. Returns `{:error, :busy}` during active operations
  or another close. Subsequent calls repeat the final close result.
  """
  @spec close(db()) :: :ok | {:error, reason()}
  def close(handle), do: Telemetry.operation(:close, fn -> Redb.NativeTiming.close(handle) end)

  @type pair :: {binary(), binary()}
  @typedoc "A mutation or a check against the original state. Use `:missing` to require absence."
  @type operation ::
          {:check, binary(), binary(), binary() | :missing}
          | {:put, binary(), binary(), binary()}
          | {:delete, binary(), binary()}

  @doc "Reads a binary value. Missing tables and keys return `:missing`."
  @spec get(db(), binary(), binary()) :: {:ok, binary()} | :missing | {:error, reason()}
  def get(db, table, key) do
    Telemetry.operation(:get, fn ->
      case Redb.NativeTiming.get_many(db, [{table, key}]) do
        {:ok, [:missing]} -> :missing
        {:ok, [value]} -> {:ok, value}
        {:error, _} = error -> error
      end
    end)
  end

  @doc """
  Reads up to 1,024 table/key pairs in one snapshot. Preserves order and
  duplicates. Each absent pair returns `:missing` in its original position.
  Input and output each have an independent 8 MiB binary payload limit.
  """
  @spec get_many(db(), [pair()]) :: {:ok, [binary() | :missing]} | {:error, reason()}
  def get_many(db, pairs),
    do: Telemetry.operation(:get_many, fn -> Redb.NativeTiming.get_many(db, pairs) end)

  @doc "Creates the table if needed and inserts or replaces a binary value."
  @spec put(db(), binary(), binary(), binary()) :: :ok | {:error, reason()}
  def put(db, table, key, value),
    do:
      Telemetry.operation(:put, fn -> Redb.NativeTiming.write(db, [{:put, table, key, value}]) end)

  @doc "Deletes one key. Missing tables and keys are a successful no-op."
  @spec delete(db(), binary(), binary()) :: :ok | {:error, reason()}
  def delete(db, table, key),
    do:
      Telemetry.operation(:delete, fn -> Redb.NativeTiming.write(db, [{:delete, table, key}]) end)

  @doc """
  Commits up to 1,024 operations atomically with immediate durability.
  Place all checks first, followed by at least one put or delete. A failed
  check returns `{:error, :conflict}`. Mutations run in list order.

  Table names match `[A-Za-z][A-Za-z0-9_]{0,62}`. Keys can contain up to
  4 KiB and values up to 1 MiB. The 8 MiB input budget includes all names,
  keys, values and expected values, including repetitions.

  A competing writer returns `{:error, :busy}`. After `:commit_unknown`,
  drain, close and reopen the database to reconcile before retrying. Caller
  death or timeout can also leave the outcome uncertain.
  """
  @spec write(db(), [operation()]) :: :ok | {:error, reason()}
  def write(db, ops), do: Telemetry.operation(:write, fn -> Redb.NativeTiming.write(db, ops) end)

  @type scan_option ::
          {:from | :after | :before, binary()} | {:limit, 1..1024} | {:max_bytes, 1..8_388_608}
  @type continuation :: :done | {:after, binary()}

  @doc """
  Reads one page in ascending binary key order. Missing tables are empty.

  Use inclusive `:from` or exclusive `:after` for the lower bound and
  exclusive `:before` for the upper bound. Equal bounds return an empty
  page. Reversed bounds return `{:error, :invalid_argument}`.

  The default page holds up to 100 rows and 2 MiB of key and value bytes.
  Set `:limit` (1–1,024) and `:max_bytes` (1–8,388,608) to change these caps.
  If the first row cannot fit, the call returns `{:error, :too_large}`.

  For example, to continue a page that returned `{:after, key}`, replace
  the lower bound and keep the same upper bound.

      Redb.scan(db, "docs", after: key, before: "m", limit: 50)

  Each page sees one snapshot. Changes ahead of the cursor can appear on
  later pages. Keys at or behind the cursor are skipped even if the cursor
  key has since been deleted.
  """
  @spec scan(db(), binary(), [scan_option()]) ::
          {:ok, [{binary(), binary()}], continuation()} | {:error, reason()}
  def scan(db, table, opts \\ []),
    do: Telemetry.operation(:scan, fn -> Redb.NativeTiming.scan(db, table, opts) end)
end
