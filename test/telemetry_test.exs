defmodule Redb.TelemetryTest do
  use ExUnit.Case, async: false
  alias Redb.{Native, Telemetry, Writer}
  @moduletag :tmp_dir

  @operation [:redb, :operation, :stop]
  @request [:redb, :writer, :request, :stop]
  @batch [:redb, :writer, :batch, :stop]
  @queue [:redb, :writer, :queue]
  @overload [:redb, :writer, :overload]
  @lost_reply [:redb, :writer, :lost_reply]
  @put {:put, "Docs", "key", "secret"}

  setup %{tmp_dir: dir} do
    {:ok, db} = Redb.open(Path.join(dir, "data.redb"), create: true)
    id = make_ref()
    :ok = :telemetry.attach_many(id, Telemetry.events(), &__MODULE__.record/4, self())

    on_exit(fn ->
      :telemetry.detach(id)
      Redb.close(db)
    end)

    %{db: db, handler: id}
  end

  def record(event, measurements, metadata, target) do
    send(target, {:metric, event, measurements, metadata})
  end

  def fail_handler(_, _, _, _), do: raise("reporter failed")

  # All emitters have returned or been joined before collecting events.
  defp collect(event, acc \\ []) do
    receive do
      {:metric, ^event, measurements, metadata} ->
        collect(event, [{measurements, metadata} | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  defp start(db, opts \\ []) do
    start_supervised!({Writer, [db: db] ++ Keyword.put_new(opts, :flush_interval, 60_000)})
  end

  @tag capture_log: true
  test "a failed direct subscriber cannot replay or mask a conditional write", %{db: db} do
    id = make_ref()
    :ok = :telemetry.attach(id, @operation, &__MODULE__.fail_handler/4, nil)
    on_exit(fn -> :telemetry.detach(id) end)
    assert :ok = Redb.write(db, [{:check, "Docs", "key", :missing}, @put])
    assert [{_, %{operation: :write, status: :ok}}] = collect(@operation)
    refute Enum.any?(:telemetry.list_handlers(@operation), &(&1.id == id))
    assert {:ok, "secret"} = Redb.get(db, "Docs", "key")
  end

  test "lazy dispatch executes once and observes subscription changes between calls", %{
    handler: id
  } do
    :ok = :telemetry.detach(id)

    attempt = fn ->
      send(self(), :called)
      :unobserved
    end

    for subscribed <- [false, true, false] do
      if subscribed, do: :ok = :telemetry.attach(id, @operation, &__MODULE__.record/4, self())
      assert :unobserved = Telemetry.operation(:put, attempt)
      assert_received :called
      refute_received :called

      if subscribed do
        assert [{%{count: 1}, %{operation: :put}}] = collect(@operation)
        :ok = :telemetry.detach(id)
      else
        assert [] = collect(@operation)
      end
    end
  end

  test "a batch-only subscriber can attach after admission and detach before the next commit", %{
    handler: id,
    db: db
  } do
    :ok = :telemetry.detach(id)
    w = start(db)
    {:ok, first} = Writer.submit(w, [@put])
    :ok = :telemetry.attach(id, @batch, &__MODULE__.record/4, self())
    :ok = Writer.flush(w)
    :ok = Writer.await(first)
    assert [{%{bytes: 13, requests: 1}, %{status: :ok}}] = collect(@batch)
    :ok = :telemetry.detach(id)
    {:ok, second} = Writer.submit(w, [{:delete, "Docs", "key"}])
    :ok = Writer.flush(w)
    :ok = Writer.await(second)
    assert :missing = Redb.get(db, "Docs", "key")
    assert %{pending: 0, commits: 2} = Writer.stats(w)
    refute_received {:metric, _, _, _}
  end

  test "each direct call emits one bounded result without payloads or nested operations", %{
    tmp_dir: dir
  } do
    assert Enum.sort(Telemetry.events()) ==
             Enum.sort([@operation, @request, @batch, @queue, @overload, @lost_reply])

    path = Path.join(dir, "private.redb")
    before = System.monotonic_time()
    assert {:error, :invalid_argument} = Redb.open("")
    assert {:error, :not_found} = Redb.open(path)
    {:ok, db} = Redb.open(path, create: true)
    assert :missing = Redb.get(db, "Docs", "key")
    assert :ok = Redb.put(db, "Docs", "key", "secret")
    assert {:ok, "secret"} = Redb.get(db, "Docs", "key")
    assert {:ok, ["secret"]} = Redb.get_many(db, [{"Docs", "key"}])
    assert {:ok, [{"key", "secret"}], :done} = Redb.scan(db, "Docs")
    assert {:error, :conflict} = Redb.write(db, [{:check, "Docs", "key", :missing}, @put])
    assert :ok = Redb.delete(db, "Docs", "key")
    assert :ok = Redb.close(db)
    assert {:error, :closed} = Redb.write(db, [@put])
    elapsed = System.monotonic_time() - before

    samples = collect(@operation)

    assert Enum.map(samples, &elem(&1, 1)) ==
             for(
               {op, status, reason} <- [
                 {:open, :error, :invalid_argument},
                 {:open, :error, :not_found},
                 {:open, :ok, nil},
                 {:get, :missing, nil},
                 {:put, :ok, nil},
                 {:get, :ok, nil},
                 {:get_many, :ok, nil},
                 {:scan, :ok, nil},
                 {:write, :error, :conflict},
                 {:delete, :ok, nil},
                 {:close, :ok, nil},
                 {:write, :error, :closed}
               ],
               do: %{operation: op, status: status, reason: reason}
             )

    for {m, _} <- samples do
      assert m == %{count: 1, duration: m.duration}
      assert is_integer(m.duration) and m.duration >= 0
    end

    assert Enum.sum_by(samples, fn {m, _} -> m.duration end) <= elapsed
    refute_received {:metric, _, _, _}
  end

  test "queue depth, payload and timing match the transaction even before await", %{db: db} do
    w = start(db, name: :metric_writer, capacity: 3)
    before = System.monotonic_time()
    {:ok, t1} = Writer.submit(w, [@put, {:delete, "D", "abc"}])
    {:ok, t2} = Writer.submit(w, [{:put, "D", "", <<0, 1>>}])
    published = System.monotonic_time()
    Process.sleep(5)
    flushing = System.monotonic_time()
    assert :ok = Writer.flush(w)
    finished = System.monotonic_time()

    assert [{batch, meta}] = collect(@batch)
    assert meta == %{writer: :metric_writer, conditional: false, status: :ok, reason: nil}
    assert batch == %{count: 1, requests: 2, operations: 3, bytes: 20, duration: batch.duration}
    assert batch.duration >= 0 and batch.duration <= finished - flushing

    assert [{a, %{action: :accepted}}, {b, %{action: :accepted}}, {c, %{action: :released}}] =
             collect(@queue)

    assert [a.depth, b.depth, c.depth] == [1, 2, 0]

    for m <- [a, b, c] do
      assert m.capacity == 3
      assert m.monotonic_time in before..finished
    end

    assert a.monotonic_time <= b.monotonic_time and b.monotonic_time <= c.monotonic_time

    requests = collect(@request)
    assert length(requests) == 2

    for {m, meta} <- requests do
      assert meta == %{writer: :metric_writer, operation: :write, status: :ok, reason: nil}
      assert m.count == 1
      assert m.queue_duration >= flushing - published
      assert m.queue_duration + batch.duration <= m.duration
      assert m.duration <= finished - before
    end

    assert :ok = Writer.await(t2)
    assert :ok = Writer.await(t1)
    assert :ok = Writer.flush(w)
    assert %{pending: 0, commits: 1} = Writer.stats(w)
    refute_received {:metric, _, _, _}
  end

  test "direct and batched durations include a held disk sync in native units", %{tmp_dir: dir} do
    {:ok, {db, ctrl}} = Native.fault_open(Path.join(dir, "sync.redb"))
    w = start(db, capacity: 1, flush_interval: 1)

    for mode <- [:direct, :writer] do
      :ok = Native.fault_arm(ctrl, :pause_sync)
      before = System.monotonic_time()

      task =
        Task.async(fn ->
          case mode do
            :direct -> Redb.put(db, "D", "k", "v")
            :writer -> Writer.put(w, "D", "k", "v2")
          end
        end)

      held =
        try do
          assert Enum.any?(1..1_000, fn _ ->
                   Process.sleep(1)
                   Native.fault_hit(ctrl)
                 end)

          paused = System.monotonic_time()

          if mode == :writer do
            assert %{pending: 1} = Writer.stats(w)
            assert_receive {:metric, @queue, %{depth: 1}, %{action: :accepted}}, 1000
            assert {:error, :overloaded} = Writer.delete(w, "D", "k")
            assert [{%{depth: 1, capacity: 1}, _}] = collect(@overload)
            assert [{_, %{operation: :delete, reason: :overloaded}}] = collect(@request)
          end

          Process.sleep(5)
          refute_received {:metric, _, _, _}
          System.monotonic_time() - paused
        after
          :ok = Native.resume_sync(ctrl)
        end

      :ok = Task.await(task)
      elapsed = System.monotonic_time() - before

      case mode do
        :direct ->
          assert [{m, %{operation: :put, status: :ok}}] = collect(@operation)
          assert m.duration in held..elapsed

        :writer ->
          assert [{batch, _}] = collect(@batch)
          assert [{req, %{operation: :put, status: :ok}}] = collect(@request)
          assert batch.duration in held..elapsed
          assert req.duration in (batch.duration + req.queue_duration)..elapsed
          assert [{%{depth: 0}, %{action: :released}}] = collect(@queue)
      end
    end

    :ok = Writer.stop(w)
    :ok = Redb.close(db)
  end

  test "conditional failures isolate their counts and include expected bytes", %{db: db} do
    w = start(db)
    {:ok, a} = Writer.submit(w, [@put])
    {:ok, b} = Writer.submit(w, [{:check, "Docs", "key", "bad"}, @put])
    {:ok, c} = Writer.submit(w, [{:delete, "D", ""}])
    :ok = Writer.flush(w)
    assert [:ok, {:error, :conflict}, :ok] == Enum.map([a, b, c], &Writer.await/1)

    assert [
             {%{requests: 1, bytes: 13}, %{conditional: false, status: :ok}},
             {%{requests: 1, operations: 2, bytes: 23},
              %{conditional: true, status: :error, reason: :conflict}},
             {%{requests: 1, bytes: 1}, %{conditional: false, status: :ok}}
           ] = collect(@batch)

    assert [nil, :conflict, nil] == Enum.map(collect(@request), fn {_, m} -> m.reason end)
    assert %{commits: 2, failed: 1} = Writer.stats(w)
    assert [1, 2, 3, 2, 1, 0] == Enum.map(collect(@queue), fn {m, _} -> m.depth end)
    refute_received {:metric, _, _, _}
  end

  test "concurrent overload totals agree with live counters and drained batches", %{db: db} do
    w = start(db, capacity: 8, batch_size: 3)
    tasks = for _ <- 1..64, do: Task.async(fn -> Writer.submit(w, [@put]) end)
    results = Task.await_many(tasks)
    assert Enum.count(results, &match?({:ok, _}, &1)) == 8
    assert Enum.count(results, &(&1 == {:error, :overloaded})) == 56
    stats = Writer.stats(w)
    assert %{pending: 8, overloaded: 56} = stats
    overloads = collect(@overload)
    assert length(overloads) == stats.overloaded

    for {m, meta} <- overloads do
      assert %{count: 1, depth: 8, capacity: 8, monotonic_time: time} = m
      assert is_integer(time)
      assert meta == %{writer: nil, reason: :overloaded}
    end

    errors = collect(@request)
    assert length(errors) == stats.overloaded

    for {m, meta} <- errors do
      assert m == %{count: 1, duration: m.duration}
      assert meta == %{writer: nil, operation: :write, status: :error, reason: :overloaded}
    end

    # Submitters have exited. The writer still reports every accepted request.
    :ok = Writer.flush(w)
    assert %{pending: 0, commits: commits} = Writer.stats(w)
    batches = collect(@batch)
    assert length(batches) == commits
    assert [3, 3, 2] == Enum.map(batches, fn {m, _} -> m.requests end)
    assert 8 == length(collect(@request))
    queue = collect(@queue)
    assert length(queue) == 8 + commits
    assert Enum.all?(queue, fn {m, _} -> m.depth in 0..8 end)
    assert {%{depth: 0}, %{action: :released}} = List.last(queue)
    refute_received {:metric, _, _, _}
  end

  test "rejected inputs and closed writers do not count as batches or overload", %{db: db} do
    w = start(db)
    assert {:error, :invalid_argument} = Writer.write(w, [])
    assert {:error, :too_large} = Writer.put(w, "D", :binary.copy("x", 4097), "")
    :ok = Writer.stop(w)
    assert {:error, :closed} = Writer.delete(w, "Docs", "key")

    assert [
             {_, %{operation: :write, reason: :invalid_argument}},
             {_, %{operation: :put, reason: :too_large}},
             {_, %{operation: :delete, reason: :closed}}
           ] = collect(@request)

    refute_received {:metric, _, _, _}
  end

  test "a single I/O failure can affect multiple requests and quarantine later writes", %{
    tmp_dir: dir
  } do
    {:ok, {db, ctrl}} = Native.fault_open(Path.join(dir, "fault.redb"))
    :ok = Redb.write(db, [@put])
    w = start(db)
    {:ok, a} = Writer.submit(w, [@put])
    {:ok, b} = Writer.submit(w, [@put])
    :ok = Native.fault_arm(ctrl, :write)
    :ok = Writer.flush(w)
    assert Native.fault_hit(ctrl)
    for t <- [a, b], do: assert({:error, :commit_unknown} == Writer.await(t))
    assert {:error, :unavailable} = Writer.submit(w, [@put])

    assert [{%{count: 1, requests: 2}, %{status: :error, reason: :commit_unknown}}] =
             collect(@batch)

    assert [
             {%{queue_duration: _}, %{reason: :commit_unknown}},
             {%{queue_duration: _}, %{reason: :commit_unknown}},
             {rejected, %{reason: :unavailable}}
           ] = collect(@request)

    refute Map.has_key?(rejected, :queue_duration)
    assert %{failed: 2, overloaded: 0} = Writer.stats(w)
    assert [] == collect(@lost_reply)
    :ok = Writer.stop(w)
    assert {:error, :io} = Redb.close(db)
  end

  @tag capture_log: true
  test "lost reply is distinct from a reported transaction failure", %{db: db} do
    w = start(db)
    {:ok, ticket} = Writer.submit(w, [@put])
    assert {:error, :timeout} = Writer.await(ticket, 0)
    assert [] == collect(@lost_reply)
    Process.exit(w, :kill)
    assert {:error, :commit_unknown} = Writer.await(ticket)
    assert {:error, :invalid_argument} = Writer.await(ticket, 0)
    assert [{%{count: 1}, %{reason: :commit_unknown}}] = collect(@lost_reply)
    assert [] == collect(@request)
    assert [] == collect(@batch)
  end

  @tag capture_log: true
  test "a crashing handler detaches without changing the shutdown commit", %{db: db} do
    id = make_ref()
    :ok = :telemetry.attach(id, @batch, &__MODULE__.fail_handler/4, nil)
    on_exit(fn -> :telemetry.detach(id) end)
    w = start(db)
    {:ok, ticket} = Writer.submit(w, [@put])
    assert :ok = Writer.stop(w)
    assert :ok = Writer.await(ticket)
    assert [{%{requests: 1}, %{status: :ok}}] = collect(@batch)
    assert [{_, %{status: :ok}}] = collect(@request)
    assert [{%{depth: 1}, _}, {%{depth: 0}, _}] = collect(@queue)
    refute Enum.any?(:telemetry.list_handlers(@batch), &(&1.id == id))
    assert {:ok, "secret"} = Redb.get(db, "Docs", "key")
  end
end
