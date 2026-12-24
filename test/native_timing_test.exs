defmodule Redb.NativeTimingTest do
  use ExUnit.Case, async: false
  import ExUnit.CaptureLog
  alias Redb.{Native, NativeTiming}
  @moduletag :tmp_dir

  setup do
    id = make_ref()
    :ok = :telemetry.attach(id, NativeTiming.event(), &__MODULE__.handle/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
  end

  def handle(_, measurements, metadata, pid), do: send(pid, {:sample, measurements, metadata})
  def fail(_, _, _, _), do: raise("observer failed")

  test "signed clock, ties and reversed marks" do
    assert NativeTiming.phases(-12, -8, -8, 2) ==
             %{dispatch_ns: 4, native_ns: 0, return_ns: 10, total_ns: 14}

    assert NativeTiming.phases(1, 0, 2, 3) == %{invalid: 1}
    assert NativeTiming.phases(0, 2, 1, 3) == %{invalid: 1}
    assert NativeTiming.phases(0, 1, 3, 2) == %{invalid: 1}
  end

  test "both dirty scheduler classes report one payload-free measurement per call", %{
    tmp_dir: dir
  } do
    NativeTiming.with_timing(1, fn ->
      started = System.monotonic_time(:nanosecond)
      assert {:ok, db} = Redb.open(Path.join(dir, "test.redb"), create: true)
      assert {:ok, {1, 3, false}} = NativeTiming.batch_info([{:put, "D", "k", "v"}])
      assert :ok = Redb.put(db, "D", "k", "v")
      assert {:ok, "v"} = Redb.get(db, "D", "k")
      assert {:ok, [{"k", "v"}], :done} = Redb.scan(db, "D")

      assert {:error, :conflict} =
               Redb.write(db, [{:check, "D", "k", :missing}, {:delete, "D", "k"}])

      assert :ok = Redb.close(db)
      assert {:error, :closed} = Redb.get_many(db, [])
      assert {:error, :invalid_argument} = Redb.get_many(nil, [])
      elapsed = System.monotonic_time(:nanosecond) - started

      totals =
        for {op, status} <- [
              open: :ok,
              batch_info: :ok,
              write: :ok,
              get_many: :ok,
              scan: :ok,
              write: :error,
              close: :ok,
              get_many: :error,
              get_many: :error
            ] do
          assert_received {:sample, m, meta}
          assert meta == %{operation: op, status: status}
          assert map_size(m) == if(op == :write, do: 5, else: 4)
          assert min(m.dispatch_ns, min(m.native_ns, m.return_ns)) >= 0
          assert m.dispatch_ns + m.native_ns + m.return_ns == m.total_ns
          m.total_ns
        end

      assert Enum.sum(totals) <= elapsed
      refute_received {:sample, _, _}
    end)
  end

  test "sampling is opt-in, local to each reader and disabled again after exceptions" do
    call = fn -> assert {:error, :invalid_argument} = Redb.get_many(nil, []) end
    call.()
    refute_received {:sample, _, _}

    assert_raise RuntimeError, "abort", fn ->
      NativeTiming.with_timing(3, fn ->
        for _ <- 1..2 do
          Task.async(fn -> for _ <- 1..5, do: call.() end) |> Task.await()
        end

        raise "abort"
      end)
    end

    for _ <- 1..3, do: call.()
    assert_received {:sample, _, %{operation: :get_many}}
    assert_received {:sample, _, %{operation: :get_many}}
    refute_received {:sample, _, _}
  end

  test "a failing observer cannot replay a conditional commit", %{tmp_dir: dir} do
    {:ok, db} = Redb.open(Path.join(dir, "once.redb"), create: true)

    capture_log(fn ->
      :ok = :telemetry.attach(make_ref(), NativeTiming.event(), &__MODULE__.fail/4, nil)

      NativeTiming.with_timing(1, fn ->
        assert :ok = Redb.write(db, [{:check, "D", "k", :missing}, {:put, "D", "k", "v"}])
      end)
    end)

    assert_received {:sample, _, %{operation: :write, status: :ok}}
    refute_received {:sample, _, _}
    assert {:ok, "v"} = Redb.get(db, "D", "k")
    :ok = Redb.close(db)
  end

  test "instrumented opens preserve file existence, locking, data and empty-file behavior", %{
    tmp_dir: dir
  } do
    path = Path.join(dir, "timed.redb")
    empty = Path.join(dir, "empty.redb")
    File.write!(empty, "")
    expected = Redb.open(empty)

    NativeTiming.with_timing(1, fn ->
      assert {:error, :not_found} = Redb.open(path)
      refute File.exists?(path)
      assert {:error, _} = ^expected = Redb.open(empty)
      assert File.stat!(empty).size == 0
      assert {:ok, db} = Redb.open(path, create: true)
      assert {:error, :locked} = Redb.open(path)
      assert :ok = Redb.put(db, "D", "k", "v")
      assert :ok = Redb.close(db)
      assert {:ok, db} = Redb.open(path)
      assert {:ok, "v"} = Redb.get(db, "D", "k")
      assert :ok = Redb.put(db, "D", "k", "second")
      assert :ok = Redb.close(db)
    end)

    for _ <- 1..2 do
      assert_received {:sample, %{native_ns: native, write: w}, %{operation: :write, status: :ok}}
      assert w.commit_attempted and w.commit_syncs > 0
      assert w.transaction_sync_ns <= w.transaction_ns
      assert w.commit_sync_ns <= w.commit_ns
      assert w.transaction_ns + w.commit_ns <= native
    end

    {:ok, db} = Redb.open(path)
    assert {:ok, "second"} = Redb.get(db, "D", "k")
    :ok = Redb.close(db)
  end

  test "validation, conflict and failed sync produce different stage records", %{tmp_dir: dir} do
    {:ok, {db, ctrl}} = Native.fault_open(Path.join(dir, "fail.redb"))
    :ok = Redb.put(db, "D", "k", "initial")

    NativeTiming.with_timing(1, fn ->
      assert {:error, :invalid_argument} = Redb.write(db, [:bad])
      assert_received {:sample, %{write: %{transaction_ns: 0, commit_attempted: false}}, _}

      assert {:error, :conflict} =
               Redb.write(db, [{:check, "D", "k", :missing}, {:delete, "D", "k"}])

      assert_received {:sample, %{write: w}, %{status: :error}}
      refute w.commit_attempted
      assert w.commit_ns == 0 and w.commit_syncs == 0

      :ok = Native.fault_arm(ctrl, :sync)
      assert {:error, :commit_unknown} = Redb.put(db, "D", "k", "update")
      assert Native.fault_hit(ctrl)
      assert_received {:sample, %{write: failed}, %{status: :error}}
      assert failed.commit_attempted and failed.commit_syncs == 1
      assert failed.commit_sync_ns <= failed.commit_ns

      assert {:error, :unavailable} = Redb.put(db, "D", "k", "retry")
      assert_received {:sample, %{write: %{commit_syncs: 0, commit_attempted: false}}, _}
      assert {:error, :io} = Redb.close(db)
    end)
  end

  test "concurrent databases keep backend waits on the triggering dirty worker", %{tmp_dir: dir} do
    {:ok, {db, ctrl}} = Native.fault_open(Path.join(dir, "paused.redb"))
    {:ok, {other, _}} = Native.fault_open(Path.join(dir, "independent.redb"))
    :ok = Redb.put(db, "D", "k", "initial")
    :ok = Redb.put(other, "D", "k", "initial")
    :ok = Native.fault_arm(ctrl, :pause_sync)

    NativeTiming.with_timing(1, fn ->
      task = Task.async(fn -> Redb.put(db, "D", "k", "new") end)

      held =
        try do
          assert Enum.any?(1..1000, fn _ ->
                   Process.sleep(1)
                   Native.fault_hit(ctrl)
                 end)

          start = System.monotonic_time(:nanosecond)

          if :erlang.system_info(:dirty_io_schedulers) > 1 do
            assert :ok = Redb.put(other, "D", "k", "separate")
            assert_received {:sample, %{write: %{commit_syncs: 1}}, %{status: :ok}}
          end

          Process.sleep(5)
          System.monotonic_time(:nanosecond) - start
        after
          :ok = Native.resume_sync(ctrl)
        end

      assert :ok = Task.await(task)
      assert_received {:sample, %{write: w}, %{status: :ok}}
      assert w.commit_syncs == 1 and w.commit_sync_ns >= held
      assert w.commit_ns >= w.commit_sync_ns
    end)

    :ok = Redb.close(db)
    :ok = Redb.close(other)
  end

  test "stage validation rejects impossible nesting" do
    outer = NativeTiming.phases(0, 1, 11, 12)

    for stages <- [
          {8, 3, 0, 0, 0, 0, true},
          {5, 5, 6, 0, 1, 0, true},
          {5, 5, 0, 6, 0, 1, true},
          {5, 5, 0, 1, 0, 0, true},
          {2, 1, 0, 0, 0, 0, false}
        ] do
      assert NativeTiming.write_phases(outer, stages) == %{invalid: 1}
    end
  end

  test "a queued read, stalled commit and suspended caller affect distinct phases", %{
    tmp_dir: dir
  } do
    {out, code} =
      System.cmd(
        System.find_executable("elixir"),
        [
          "--erl",
          "+S 2 +SDio 1",
          "-pa",
          Application.app_dir(:redb, "ebin"),
          "-pa",
          Application.app_dir(:telemetry, "ebin"),
          Path.join(__DIR__, "support/nif_timing_child_helper.exs"),
          Path.join(dir, "paused.redb")
        ],
        stderr_to_stdout: true
      )

    assert code == 0, out
  end
end
