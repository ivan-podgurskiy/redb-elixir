defmodule Redb.Writer do
  @moduledoc """
  A supervised single writer for a borrowed `Redb` handle. Read directly
  through the handle and route writes through this process. Direct writes
  can still contend with the writer and return `:busy`.

      {:ok, writer} = Redb.Writer.start_link(db: db, capacity: 32)
      :ok = Redb.Writer.put(writer, "docs", "42", "draft")
      :ok = Redb.Writer.stop(writer)
      :ok = Redb.close(db)

  Use `{Redb.Writer, db: db, name: MyWriter}` under a supervisor. One writer
  may register per handle. It never closes the database. Stop the writer
  before closing the handle.

  * `:capacity` bounds accepted requests including in-flight work (1–1,024, default 32).
  * `:batch_size` limits requests per commit (1–1,024, default 32). A request is
    never split. Native limits of 1,024 operations and 8 MiB still apply.
  * `:flush_interval` is the delay in milliseconds between queue polls
    (1–60,000, default 2). It does not bound commit time.
  * `:refill_delay` gives arrivals during an automatic drain one chance to
    form a larger batch (milliseconds, default 1, at most `:flush_interval`).
    Set it to 0 for immediate repolling. A full batch at drain completion,
    explicit flush and shutdown skip this delay. New arrivals do not reset it.
  * `:name` optionally registers a local atom.

  Sequential submissions keep their order. Unconditional requests in one
  batch share the transaction outcome, including rollback on schema errors.
  Use `batch_size: 1` for independent outcomes. Requests containing checks
  always run alone. Errors are returned without retry. After `:commit_unknown`
  reconcile persisted state before replaying any writes.
  """
  use GenServer, restart: :transient, shutdown: :infinity
  alias Redb.Telemetry
  alias Redb.Writer.Queue

  @registry Redb.Writer.Registry
  @type server :: pid() | atom()
  @opaque ticket :: {pid(), reference()}
  @typedoc "A full writer returns `:overloaded` before accepting a request."
  @type reason :: Redb.reason() | :overloaded
  @type result :: :ok | {:error, reason()}

  @doc "Starts a linked writer on an open database."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    with {:ok, config} <- config(opts, %{}),
         {:ok, []} <- Redb.NativeTiming.get_many(config.db, []) do
      case GenServer.start_link(__MODULE__, config, Map.to_list(Map.take(config, [:name]))) do
        :ignore ->
          # The registered writer may already have stopped by the time we look it up.
          case Registry.lookup(@registry, config.db) do
            [{pid, _}] -> {:error, {:already_registered, pid}}
            [] -> {:error, :closed}
          end

        result ->
          result
      end
    end
  end

  defp config([], %{db: _} = opts) do
    config = Map.merge(%{capacity: 32, batch_size: 32, flush_interval: 2, refill_delay: 1}, opts)

    if config.refill_delay <= config.flush_interval,
      do: {:ok, config},
      else: {:error, :invalid_argument}
  end

  defp config([{k, v} | rest], acc)
       when not is_map_key(acc, k) and
              ((k == :db and is_reference(v)) or
                 (k == :name and is_atom(v) and v not in [nil, true, false, :undefined]) or
                 (k in [:capacity, :batch_size] and v in 1..1024) or
                 (k == :flush_interval and v in 1..60_000) or
                 (k == :refill_delay and v in 0..60_000)) do
    config(rest, Map.put(acc, k, v))
  end

  defp config(_, _), do: {:error, :invalid_argument}

  @doc "Submits a put and waits for its commit result."
  @spec put(server(), binary(), binary(), binary()) :: result()
  def put(writer, table, key, value), do: write(writer, [{:put, table, key, value}], :put)

  @doc "Submits a delete and waits for its commit result."
  @spec delete(server(), binary(), binary()) :: result()
  def delete(writer, table, key), do: write(writer, [{:delete, table, key}], :delete)

  @doc "Waits for the result of a single atomic request. A full queue returns `{:error, :overloaded}` immediately."
  @spec write(server(), [Redb.operation()]) :: result()
  def write(writer, ops), do: write(writer, ops, :write)

  defp write(writer, ops, operation) do
    with {:ok, ticket} <- submit(writer, ops, operation), do: await(ticket)
  end

  @doc """
  Publishes one request without waiting for disk. A ticket means accepted.
  Collect the result in the submitting process using `await/1` or `await/2`. Caller exit does
  not cancel accepted requests. Bound the number of outstanding tickets
  in each producer to avoid accumulating replies.
  """
  @spec submit(server(), [Redb.operation()]) :: {:ok, ticket()} | {:error, reason()}
  def submit(writer, ops), do: submit(writer, ops, :write)

  defp submit(writer, ops, operation) do
    start = if Telemetry.enabled?(), do: System.monotonic_time()

    case lookup(writer) do
      {:ok, pid, q} ->
        case Queue.submit(q, pid, ops, operation, start) do
          {:ok, {_, ref}} = accepted ->
            # A monitor alone cannot distinguish a consumed ticket from a pending reply.
            Process.put({__MODULE__, ref}, :pending)
            accepted

          error ->
            error
        end

      {:error, _} = error ->
        if start, do: Telemetry.request(nil, operation, error, System.monotonic_time() - start)
        error
    end
  end

  @doc "Waits indefinitely for the final result. See `await/2` for bounded waiting."
  @spec await(ticket()) :: result()
  def await(ticket), do: await(ticket, :infinity)

  @doc """
  Waits in the submitting process. Pass `:infinity` or 0 to 4,294,967,295
  milliseconds. Zero polls for a result without waiting.

  `{:error, :timeout}` leaves the ticket pending. Await the same ticket again.
  The write may already have committed. Do not resubmit it on timeout.
  A writer that exits before replying yields `{:error, :commit_unknown}`.
  Any final result consumes the ticket. A consumed, unknown or foreign ticket
  returns `{:error, :invalid_argument}` immediately.

  Collect every result to release its monitor and caller-local tracking entry.
  """
  @spec await(ticket(), :infinity | 0..4_294_967_295) :: result() | {:error, :timeout}
  def await({owner, ref}, timeout)
      when owner == self() and is_reference(ref) and
             (timeout == :infinity or timeout in 0..4_294_967_295) do
    if Process.get({__MODULE__, ref}) == :pending do
      receive do
        {:redb_writer, ^ref, result} ->
          Process.delete({__MODULE__, ref})
          Process.demonitor(ref, [:flush])
          result

        {:DOWN, ^ref, :process, _, _} ->
          Process.delete({__MODULE__, ref})
          if Telemetry.enabled?(), do: Telemetry.lost_reply()
          {:error, :commit_unknown}
      after
        timeout -> {:error, :timeout}
      end
    else
      {:error, :invalid_argument}
    end
  end

  def await(_, _), do: {:error, :invalid_argument}

  @doc "Returns pending requests, capacity, successful commits, failed requests and overload rejections."
  @spec stats(server()) ::
          %{
            capacity: pos_integer(),
            pending: non_neg_integer(),
            commits: non_neg_integer(),
            failed: non_neg_integer(),
            overloaded: non_neg_integer()
          }
          | {:error, reason()}
  def stats(writer) do
    with {:ok, _, q} <- lookup(writer), do: Queue.stats(q)
  end

  @doc "Waits for previously submitted requests. Check each ticket for its own result."
  @spec flush(server()) :: result()
  def flush(writer), do: control(writer, &GenServer.call(&1, :flush, :infinity))

  @doc "Stops admission and drains accepted requests. The database stays open."
  @spec stop(server()) :: result()
  def stop(writer), do: control(writer, &GenServer.stop(&1, :normal, :infinity))

  defp control(writer, action) do
    with {:ok, pid, _} <- lookup(writer), do: action.(pid)
  catch
    # A concurrent stop can finish between registration lookup and the call.
    :exit, {reason, _} when reason in [:noproc, :normal, :shutdown] -> {:error, :closed}
    :exit, _ -> {:error, :unavailable}
  end

  defp lookup(name) when is_atom(name) do
    case Process.whereis(name) do
      nil -> {:error, :closed}
      pid -> lookup(pid)
    end
  end

  defp lookup(pid) when is_pid(pid) do
    case Registry.lookup(@registry, pid) do
      [{^pid, q}] -> {:ok, pid, q}
      [] -> {:error, :closed}
    end
  end

  defp lookup(_), do: {:error, :invalid_argument}

  @impl true
  def init(config) do
    Process.flag(:trap_exit, true)

    case Registry.register(@registry, config.db, nil) do
      {:ok, partition} ->
        q = Queue.new(config.capacity, config[:name])
        {:ok, ^partition} = Registry.register(@registry, self(), q)
        schedule(config)
        {:ok, Map.merge(config, %{queue: q, partition: partition})}

      # OTP 25 does not accept {:error, reason} from init. A non-normal
      # stop can also send an exit signal to the linked caller.
      {:error, {:already_registered, _}} ->
        :ignore
    end
  end

  @impl true
  def handle_info(:poll, state) do
    if :ets.info(state.queue.slots, :size) > 0, do: drain(state)

    # Only the writer arms the next poll. A partial refill gets a single
    # bounded wait, never a sliding deadline or a producer notification.
    pending = :ets.info(state.queue.slots, :size)

    cond do
      pending == 0 ->
        schedule(state)

      pending >= min(state.capacity, state.batch_size) or state.refill_delay == 0 ->
        send(self(), :poll)

      true ->
        Process.send_after(self(), :poll, state.refill_delay)
    end

    {:noreply, state}
  end

  # Registry partitions link to their registrants. Never keep an
  # undiscoverable writer running after losing its registration.
  def handle_info({:EXIT, pid, _reason}, %{partition: pid} = state), do: {:stop, :shutdown, state}
  def handle_info({:EXIT, _, _}, state), do: {:noreply, state}

  @impl true
  def handle_call(:flush, _from, state) do
    drain(state)
    {:reply, :ok, state}
  end

  @impl true
  def terminate(reason, state)
      when reason in [:normal, :shutdown] or elem(reason, 0) == :shutdown do
    Queue.seal(state.queue)
    drain(state)
  end

  def terminate(_, _), do: :ok

  defp schedule(state), do: Process.send_after(self(), :poll, state.flush_interval)
  defp drain(state), do: Queue.drain(state.queue, state.db, state.batch_size)
end
