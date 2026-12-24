defmodule Redb.WriterTest do
  use ExUnit.Case, async: false
  alias Redb.{Native, Writer}
  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "writer.redb")
    {:ok, db} = Redb.open(path, create: true, cache_bytes: 4_194_304)
    on_exit(fn -> :ok = Redb.close(db) end)
    %{db: db, path: path}
  end

  defp start(db, opts \\ []) do
    start_supervised!({Writer, [db: db] ++ Keyword.put_new(opts, :flush_interval, 60_000)})
  end

  defp put(id), do: {:put, "T", <<id::32>>, <<id::32>>}

  defp submit(w, ops) do
    {:ok, ticket} = Writer.submit(w, ops)
    ticket
  end

  test "timeout leaves one pending write and only its owner can collect it", %{db: db} do
    w = start(db)
    ticket = submit(w, [put(1)])
    assert {:error, :timeout} = Writer.await(ticket, 0)
    assert {:error, :timeout} = Writer.await(ticket, 1)
    assert {:error, :invalid_argument} = Task.await(Task.async(fn -> Writer.await(ticket) end))

    for bad <- [-1, 4_294_967_296, 0.5, nil] do
      assert {:error, :invalid_argument} = Writer.await(ticket, bad)
    end

    assert %{pending: 1, commits: 0} = Writer.stats(w)
    assert :ok = Writer.flush(w)
    assert :ok = Writer.await(ticket, 0)
    assert {:error, :invalid_argument} = Writer.await(ticket)
    assert {:error, :invalid_argument} = Writer.await({self(), make_ref()})
    assert %{pending: 0, commits: 1} = Writer.stats(w)
    assert {:ok, <<1::32>>} = Redb.get(db, "T", <<1::32>>)
  end

  test "a late conflict consumes only its own ticket", %{db: db} do
    w = start(db)
    first = submit(w, [put(1)])
    second = submit(w, [{:check, "T", <<1::32>>, :missing}, put(2)])
    assert {:error, :timeout} = Writer.await(second, 0)
    assert :ok = Writer.stop(w)
    assert {:error, :conflict} = Writer.await(second, 1000)
    assert {:error, :invalid_argument} = Writer.await(second, 0)
    assert :ok = Writer.await(first, :infinity)
    assert :missing = Redb.get(db, "T", <<2::32>>)
  end

  test "named writer, duplicate registration and periodic writes", %{db: db} do
    w = start(db, name: :writer_test, flush_interval: 1)
    assert {:error, {:already_registered, ^w}} = Writer.start_link(db: db)
    assert :ok = Writer.put(:writer_test, "T", "", "x")
    assert {:ok, "x"} = Redb.get(db, "T", "")
    assert :ok = Writer.delete(w, "T", "")
    assert :missing = Redb.get(db, "T", "")
    assert %{pending: 0, commits: 2} = Writer.stats(w)
    :ok = Writer.stop(w)
    assert {:error, :closed} = Writer.write(w, [put(1)])
    assert {:error, :closed} = Writer.submit(:writer_test, [put(1)])
    assert :ok = Redb.write(db, [put(2)])
  end

  test "rejects invalid startup options and malformed requests before batching", %{db: db} do
    for opts <- [
          nil,
          [],
          [db: nil],
          [db: make_ref()],
          [db: db, extra: true],
          [db: db, capacity: 0],
          [db: db, batch_size: 1025],
          [db: db, flush_interval: -1],
          [db: db, refill_delay: -1],
          [db: db, refill_delay: 0.5],
          [db: db, flush_interval: 2, refill_delay: 3],
          [db: db, refill_delay: 1, refill_delay: 0],
          [db: db, capacity: 4, capacity: 5],
          [{:db, db} | :bad]
        ] do
      assert {:error, :invalid_argument} = Writer.start_link(opts)
    end

    w = start(db)

    for ops <- [
          [],
          [{:check, "T", "", :missing}],
          [put(1) | :bad],
          [{:put, "!", "", ""}],
          [put(2), {:check, "T", "", :missing}]
        ] do
      assert {:error, :invalid_argument} = Writer.submit(w, ops)
    end

    assert {:error, :too_large} = Writer.submit(w, List.duplicate(put(1), 1025))
    assert %{pending: 0} = Writer.stats(w)
    :ok = Writer.stop(w)
    :ok = Redb.close(db)
    assert {:error, :closed} = Writer.start_link(db: db)
  end

  test "128 racing producers cannot grow a suspended writer mailbox", %{db: db} do
    w = start(db, capacity: 8, batch_size: 4)
    parent = self()
    :ok = :sys.suspend(w)

    tasks =
      for i <- 1..128 do
        Task.async(fn ->
          case Writer.submit(w, [put(i)]) do
            {:ok, ticket} ->
              send(parent, :accepted)
              {i, Writer.await(ticket)}

            {:error, :overloaded} ->
              send(parent, :rejected)
              {i, :rejected}
          end
        end)
      end

    try do
      outcomes =
        for _ <- tasks do
          receive do
            :accepted -> :accepted
            :rejected -> :rejected
          after
            3000 -> flunk("admission blocked behind the writer")
          end
        end

      assert 8 == Enum.count(outcomes, &(&1 == :accepted))
      assert %{pending: 8, overloaded: 120, commits: 0} = Writer.stats(w)
      assert {:message_queue_len, 0} = Process.info(w, :message_queue_len)
      assert {:ok, [], :done} = Redb.scan(db, "T")
    after
      :ok = :sys.resume(w)
    end

    :ok = Writer.flush(w)
    results = Task.await_many(tasks)
    accepted = for {i, :ok} <- results, do: {<<i::32>>, <<i::32>>}
    assert length(accepted) == 8
    assert {:ok, ^accepted, :done} = Redb.scan(db, "T")
    assert %{pending: 0, commits: 2} = Writer.stats(w)
    next = submit(w, [put(129)])
    :ok = Writer.flush(w)
    assert :ok = Writer.await(next)
  end

  test "order across slot wrap, multi-op requests and conditional fences", %{db: db} do
    w = start(db, capacity: 5)

    tickets =
      for ops <- [
            [{:put, "T", "", "a"}],
            [{:delete, "T", ""}, {:put, "T", "", "b"}],
            [{:check, "T", "", "b"}, {:put, "T", "", "c"}],
            [{:check, "T", "", "b"}, {:put, "T", "", "bad"}],
            [{:put, "Other", "", "d"}]
          ],
          do: submit(w, ops)

    :ok = Writer.flush(w)
    assert [:ok, :ok, :ok, {:error, :conflict}, :ok] == Enum.map(tickets, &Writer.await/1)
    assert %{commits: 3, failed: 1, pending: 0} = Writer.stats(w)
    assert {:ok, ["c", "d"]} = Redb.get_many(db, [{"T", ""}, {"Other", ""}])
  end

  test "batch packing respects native operation and byte budgets", %{db: db} do
    w = start(db)

    for group <- [
          [List.duplicate(put(1), 512), List.duplicate(put(2), 512), [put(3)]],
          for(i <- 1..9, do: [{:put, "D", <<i>>, :binary.copy(<<i>>, 1_048_574)}])
        ] do
      prev = Writer.stats(w).commits
      tickets = Enum.map(group, &submit(w, &1))
      :ok = Writer.flush(w)
      for t <- tickets, do: assert(:ok == Writer.await(t))
      assert Writer.stats(w).commits == prev + 2
    end

    assert {:ok, v} = Redb.get(db, "D", <<9>>)
    assert byte_size(v) == 1_048_574
  end

  test "concurrent updates with checks elect one winner", %{db: db} do
    w = start(db, flush_interval: 2)

    tasks =
      for i <- 1..32 do
        Task.async(fn ->
          result = Writer.write(w, [{:check, "T", "", :missing}, {:put, "T", "", <<i>>}])
          {i, result}
        end)
      end

    results = Task.await_many(tasks)
    assert [{winner, :ok}] = Enum.filter(results, &(elem(&1, 1) == :ok))
    assert 31 == Enum.count(results, &(elem(&1, 1) == {:error, :conflict}))
    assert {:ok, <<winner>>} == Redb.get(db, "T", "")
  end

  test "caller death after admission cannot cancel or leak a slot", %{db: db} do
    w = start(db, capacity: 1)
    parent = self()

    {pid, ref} =
      spawn_monitor(fn ->
        submit(w, [put(1)])
        send(parent, :accepted)
        Process.sleep(:infinity)
      end)

    assert_receive :accepted, 1000
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, _, ^pid, :killed}, 1000
    assert {:error, :overloaded} = Writer.write(w, [put(2)])
    :ok = Writer.flush(w)
    assert %{pending: 0, commits: 1} = Writer.stats(w)
    assert {:ok, <<1::32>>} = Redb.get(db, "T", <<1::32>>)
  end

  test "a stalled disk sync retains capacity and cannot acknowledge early", %{tmp_dir: dir} do
    {:ok, {db, ctrl}} = Native.fault_open(Path.join(dir, "stall.redb"))
    :ok = Redb.write(db, [put(0)])
    w = start(db, capacity: 1, flush_interval: 1)
    :ok = Native.fault_arm(ctrl, :pause_sync)
    ticket = submit(w, [put(1)])

    try do
      assert Enum.any?(1..1000, fn _ ->
               Process.sleep(1)
               Native.fault_hit(ctrl)
             end)

      assert %{pending: 1, commits: 0} = Writer.stats(w)
      assert {:error, :overloaded} = Writer.submit(w, [put(2)])
      refute_received {:redb_writer, _, _}
    after
      :ok = Native.resume_sync(ctrl)
    end

    assert :ok = Writer.await(ticket)
    assert :ok = Writer.write(w, [put(3)])
    :ok = Writer.stop(w)

    assert {:ok, [<<1::32>>, :missing, <<3::32>>]} =
             Redb.get_many(db, for(i <- 1..3, do: {"T", <<i::32>>}))

    :ok = Redb.close(db)
  end

  # Force a known refill while commit owns its slot. A long idle timer
  # keeps the test independent of when the first periodic poll would fire.
  defp refill(dir, opts, incoming) do
    path = Path.join(dir, "refill.redb")
    {:ok, {db, ctrl}} = Native.fault_open(path)
    :ok = Redb.write(db, [put(0)])
    w = start(db, [capacity: 4] ++ opts)
    :ok = Native.fault_arm(ctrl, :pause_sync)
    first = submit(w, [put(1)])
    send(w, :poll)

    tickets =
      try do
        assert Enum.any?(1..1000, fn _ ->
                 Process.sleep(1)
                 Native.fault_hit(ctrl)
               end)

        pending = for i <- 2..(incoming + 1), do: submit(w, [put(i)])
        assert Writer.stats(w).pending == incoming + 1
        refute_received {:redb_writer, _, _}
        pending
      after
        :ok = Native.resume_sync(ctrl)
      end

    :ok = Writer.await(first)
    {w, db, ctrl, tickets}
  end

  test "a partially refilled batch expires without a second arrival", %{tmp_dir: dir} do
    {w, db, _, [ticket]} = refill(dir, [], 1)
    assert :ok = Writer.await(ticket, 3000)
    assert %{pending: 0, commits: 2} = Writer.stats(w)
    :ok = Writer.stop(w)
    :ok = Redb.close(db)
  end

  for {label, opts} <- [
        {:full, [batch_size: 2, refill_delay: 60_000]},
        {:immediate, [batch_size: 4, refill_delay: 0]}
      ] do
    @tag opts: opts
    test "#{label} refill drains without the long timer", %{tmp_dir: dir, opts: opts} do
      {w, db, _, tickets} = refill(dir, opts, 2)
      for t <- tickets, do: assert(:ok == Writer.await(t))
      assert %{commits: 2, pending: 0} = Writer.stats(w)
      :ok = Writer.stop(w)
      :ok = Redb.close(db)
    end
  end

  test "flush coalesces deferred requests and respects conditional fences", %{tmp_dir: dir} do
    {w, db, _, [t]} = refill(dir, [refill_delay: 60_000], 1)
    :sys.get_state(w)
    assert %{commits: 1, pending: 1} = Writer.stats(w)
    next = submit(w, [put(3)])
    check = submit(w, [{:check, "T", <<3::32>>, <<3::32>>}, put(4)])
    last = submit(w, [put(5)])
    assert {:error, :overloaded} = Writer.submit(w, [put(6)])
    :ok = Writer.flush(w)
    for ticket <- [t, next, check, last], do: assert(:ok == Writer.await(ticket))
    assert %{pending: 0, commits: 4} = Writer.stats(w)
    :ok = Writer.stop(w)
    :ok = Redb.close(db)
  end

  test "stop drains a deferred group before the timer and persists all members", %{tmp_dir: dir} do
    {w, db, _, [t]} = refill(dir, [refill_delay: 60_000], 1)
    :sys.get_state(w)
    assert %{commits: 1, pending: 1} = Writer.stats(w)
    other = submit(w, [put(3)])
    :ok = Writer.stop(w)
    for ticket <- [t, other], do: assert(:ok == Writer.await(ticket))
    :ok = Redb.close(db)
    {:ok, reopened} = Redb.open(Path.join(dir, "refill.redb"))
    assert {:ok, rows, :done} = Redb.scan(reopened, "T")
    assert rows == for(i <- 0..3, do: {<<i::32>>, <<i::32>>})
    :ok = Redb.close(reopened)
  end

  test "failed sync quarantines the entire refilled group without replay", %{tmp_dir: dir} do
    {w, db, ctrl, [t]} = refill(dir, [refill_delay: 60_000], 1)
    :sys.get_state(w)
    :ok = Native.fault_arm(ctrl, :sync)
    other = submit(w, [put(3)])
    assert :ok = Writer.flush(w)
    for ticket <- [t, other], do: assert({:error, :commit_unknown} == Writer.await(ticket))
    assert %{pending: 0, commits: 1, failed: 2} = Writer.stats(w)
    assert {:error, :unavailable} = Writer.submit(w, [put(4)])
    :ok = Writer.stop(w)
    assert {:error, :io} = Redb.close(db)
  end

  test "a commit fault is shared and pending requests are never replayed", %{tmp_dir: dir} do
    {:ok, {db, ctrl}} = Native.fault_open(Path.join(dir, "failure.redb"))
    w = start(db, batch_size: 2)
    :ok = Redb.write(db, [put(0)])
    tickets = for i <- 1..3, do: submit(w, [put(i)])
    :ok = Native.fault_arm(ctrl, :write)
    :ok = Writer.flush(w)
    assert Native.fault_hit(ctrl)

    assert [{:error, :commit_unknown}, {:error, :commit_unknown}, {:error, :unavailable}] ==
             Enum.map(tickets, &Writer.await/1)

    assert {:error, :unavailable} = Writer.submit(w, [put(4)])
    assert %{commits: 0, failed: 3, pending: 0} = Writer.stats(w)
    :ok = Writer.stop(w)
    assert {:error, :io} = Redb.close(db)
  end

  @tag capture_log: true
  test "forced writer death returns uncertainty and restart cannot replay", %{db: db} do
    w = start(db, name: :restart_test)
    ticket = submit(w, [put(1)])
    assert {:error, :timeout} = Writer.await(ticket, 0)
    Process.exit(w, :kill)
    assert {:error, :commit_unknown} = Writer.await(ticket, 3000)
    assert {:error, :invalid_argument} = Writer.await(ticket)
    fresh = wait_for_restart(w, 100)
    assert fresh != w
    :ok = Writer.flush(fresh)
    assert :missing = Redb.get(db, "T", <<1::32>>)
  end

  defp wait_for_restart(_, 0), do: flunk("supervisor did not restart writer")

  defp wait_for_restart(old, n) do
    case Process.whereis(:restart_test) do
      pid when is_pid(pid) and pid != old ->
        case Writer.stats(pid) do
          %{pending: 0} ->
            pid

          _ ->
            Process.sleep(2)
            wait_for_restart(old, n - 1)
        end

      _ ->
        Process.sleep(2)
        wait_for_restart(old, n - 1)
    end
  end

  test "stop seals admission, drains a full queue and waits for each transaction", %{db: db} do
    w = start(db, batch_size: 1)
    tickets = for i <- 1..32, do: submit(w, [put(i)])
    stopping = Task.async(fn -> Writer.stop(w) end)
    :ok = Writer.await(hd(tickets))
    assert {:error, :closed} = Writer.submit(w, [put(99)])
    :ok = Task.await(stopping, 15_000)
    for ticket <- tl(tickets), do: assert(:ok == Writer.await(ticket))
    assert {:ok, rows, :done} = Redb.scan(db, "T")
    assert Enum.map(rows, &elem(&1, 0)) == for(i <- 1..32, do: <<i::32>>)
  end

  test "submissions racing stop are either rejected or committed", %{db: db} do
    w = start(db, capacity: 16, batch_size: 4)
    first = submit(w, [put(0)])

    producers =
      for i <- 1..64 do
        Task.async(fn ->
          receive do
            :go -> {i, Writer.write(w, [put(i)])}
          end
        end)
      end

    Enum.each(producers, &send(&1.pid, :go))
    :ok = Writer.stop(w)
    assert :ok = Writer.await(first)
    results = Task.await_many(producers)

    for {_, outcome} <- results,
        do: assert(outcome in [:ok, {:error, :closed}, {:error, :overloaded}])

    committed = for {i, :ok} <- [{0, :ok} | results], do: {<<i::32>>, <<i::32>>}
    assert {:ok, ^committed, :done} = Redb.scan(db, "T")
  end

  test "supervisor shutdown drains all accepted writes and leaves the file usable", %{
    db: db,
    path: path
  } do
    w = start(db, batch_size: 2)
    tickets = for i <- 1..7, do: submit(w, [put(i)])
    assert :ok = stop_supervised(Writer)
    for t <- tickets, do: assert(:ok == Writer.await(t))
    assert {:error, :closed} = Writer.put(w, "T", "", "bad")
    assert :ok = Redb.close(db)
    {:ok, fresh} = Redb.open(path)
    assert {:ok, rows, :done} = Redb.scan(fresh, "T")
    assert length(rows) == 7
    :ok = Redb.close(fresh)
  end
end
