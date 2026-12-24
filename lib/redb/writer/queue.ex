defmodule Redb.Writer.Queue do
  @moduledoc false
  alias Redb.Telemetry

  @max_ops 1024
  @max_bytes 8_388_608
  @commits 1
  @failed 2
  @overloaded 3
  @quarantined 4

  def new(capacity, name) do
    %{
      name: name,
      slots: :ets.new(__MODULE__, [:set, :public]),
      capacity: capacity,
      counts: :counters.new(4, [])
    }
  end

  def seal(q), do: :ets.setopts(q.slots, protection: :protected)

  defp sealed(q) do
    if :counters.get(q.counts, @quarantined) == 1,
      do: {:error, :unavailable},
      else: {:error, :closed}
  end

  def stats(q) do
    case :ets.info(q.slots, :size) do
      :undefined ->
        {:error, :closed}

      size ->
        %{
          capacity: q.capacity,
          pending: size,
          commits: :counters.get(q.counts, @commits),
          failed: :counters.get(q.counts, @failed),
          overloaded: :counters.get(q.counts, @overloaded)
        }
    end
  end

  # Each slot contains a complete request. A producer killed at any point
  # either published everything or consumed no capacity. The owner alone
  # removes slots, and only after the native write has returned.
  def submit(q, pid, ops, operation, start) do
    result = admit(q, pid, ops, operation, start)

    if start, do: report_admission(q, operation, start, result)
    result
  end

  defp report_admission(q, operation, start, result) do
    case result do
      {:ok, _} ->
        sample(q, :accepted)

      {:error, reason} ->
        duration = System.monotonic_time() - start
        if reason == :overloaded, do: sample(q, :overloaded)
        Telemetry.request(q.name, operation, result, duration)
    end
  end

  defp sample(q, action), do: Telemetry.queue(q.name, action, q.slots, q.capacity)

  defp admit(q, pid, ops, operation, start) do
    cond do
      :ets.info(q.slots, :protection) != :public ->
        sealed(q)

      :ets.info(q.slots, :size) == q.capacity ->
        overload(q)

      true ->
        with {:ok, info} <- Redb.NativeTiming.batch_info(ops) do
          publish(q, pid, info, Enum.map(ops, &compact/1), operation, start)
        end
    end
  end

  defp publish(q, pid, info, ops, operation, start) do
    ref = Process.monitor(pid)
    seq = System.unique_integer([:monotonic, :positive])
    queued = if start, do: System.monotonic_time()
    request = {seq, info, {self(), ref, operation, start, queued}, ops}

    case insert(q, request) do
      :ok ->
        {:ok, {self(), ref}}

      error ->
        Process.demonitor(ref, [:flush])
        error
    end
  end

  defp insert(q, {seq, _, _, _} = request) do
    inserted =
      Enum.any?(0..(q.capacity - 1), fn offset ->
        slot = rem(seq + offset, q.capacity)
        :ets.insert_new(q.slots, {slot, request})
      end)

    if inserted, do: :ok, else: overload(q)
  rescue
    # Termination may seal or destroy the table between validation and insert.
    ArgumentError -> sealed(q)
  end

  defp overload(q) do
    :counters.add(q.counts, @overloaded, 1)
    {:error, :overloaded}
  end

  # A short sub-binary can otherwise keep a much larger source alive.
  defp compact(op) do
    op
    |> Tuple.to_list()
    |> Enum.map(fn
      bin when is_binary(bin) ->
        if :binary.referenced_byte_size(bin) > byte_size(bin), do: :binary.copy(bin), else: bin

      atom ->
        atom
    end)
    |> List.to_tuple()
  end

  # Inspect only metadata while deciding boundaries. Look up the payload
  # for one commit at a time. Never merge a check with another request.
  def drain(q, db, batch_size) do
    # A submission that starts during the scan must not jump ahead of
    # another slot that was already visited.
    cutoff = System.unique_integer([:monotonic, :positive])

    q.slots
    |> :ets.select([
      {{:"$1", {:"$2", :"$3", :_, :_}}, [{:<, :"$2", cutoff}], [{{:"$2", :"$1", :"$3"}}]}
    ])
    |> Enum.sort()
    |> Enum.reduce({[], 0, 0, 0}, fn {_, slot, {ops, bytes, conditional}},
                                     {slots, n, total, size} = batch ->
      cond do
        conditional ->
          commit(q, db, batch)
          commit(q, db, {[slot], 1, ops, bytes}, true)
          {[], 0, 0, 0}

        n == batch_size or total + ops > @max_ops or size + bytes > @max_bytes ->
          commit(q, db, batch)
          {[slot], 1, ops, bytes}

        true ->
          {[slot | slots], n + 1, total + ops, size + bytes}
      end
    end)
    |> then(&commit(q, db, &1))
  end

  defp commit(q, db, batch, conditional \\ false)
  defp commit(_, _, {[], 0, 0, 0}, _), do: :ok

  defp commit(q, db, {slots, count, operations, bytes}, conditional) do
    requests = for slot <- Enum.reverse(slots), do: :ets.lookup_element(q.slots, slot, 2)
    ops = Enum.flat_map(requests, &elem(&1, 3))
    start = if Telemetry.enabled?(), do: System.monotonic_time()
    result = Redb.NativeTiming.write(db, ops)
    finish = if start, do: System.monotonic_time()

    account(q, result, count)
    Enum.each(slots, &:ets.delete(q.slots, &1))

    if start do
      sample(q, :released)
      Telemetry.batch(q.name, result, finish - start, count, operations, bytes, conditional)
    end

    Enum.each(requests, fn {_, _, {pid, ref, operation, submitted, queued}, _} ->
      if start && submitted,
        do: Telemetry.request(q.name, operation, result, finish - submitted, start - queued)

      send(pid, {:redb_writer, ref, result})
    end)
  end

  defp account(q, :ok, _), do: :counters.add(q.counts, @commits, 1)

  defp account(q, {:error, reason}, count) do
    :counters.add(q.counts, @failed, count)

    if reason in [:commit_unknown, :unavailable, :closed] do
      if reason != :closed, do: :counters.put(q.counts, @quarantined, 1)
      seal(q)
    end
  end
end
