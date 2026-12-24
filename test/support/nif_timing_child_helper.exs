# In this disposable VM the paused commit owns the only dirty I/O thread.
defmodule NifTimingChild do
  alias Redb.{Native, NativeTiming}

  def handle(_, phases, %{operation: op}, parent), do: send(parent, {op, phases})

  def run(path) do
    1 = :erlang.system_info(:dirty_io_schedulers)
    {:ok, _} = Application.ensure_all_started(:redb)
    {:ok, {db, ctrl}} = Native.fault_open(path)
    :ok = :telemetry.attach(make_ref(), NativeTiming.event(), &__MODULE__.handle/4, self())

    NativeTiming.with_timing(1, fn ->
      :ok = Native.fault_arm(ctrl, :pause_sync)
      writer = Task.async(fn -> Redb.put(db, "docs", "k", "v") end)

      true =
        Enum.any?(1..1000, fn _ ->
          Process.sleep(1)
          Native.fault_hit(ctrl)
        end)

      # Delay the writer's BEAM continuation independently of the disk pause.
      true = :erlang.suspend_process(writer.pid, [:asynchronous])
      paused = System.monotonic_time(:nanosecond)

      release =
        Task.async(fn ->
          Process.sleep(50)
          true = Native.fault_hit(ctrl)
          :ok = Native.resume_sync(ctrl)
        end)

      # Even a rejected handle must wait for the only dirty I/O scheduler.
      {:error, :invalid_argument} = Redb.get_many(nil, [])
      :ok = Task.await(release)
      true = phases(:get_many).dispatch_ns >= 10_000_000

      # The second call completed, so the writer's Rust body has returned.
      returned = System.monotonic_time(:nanosecond)
      Process.sleep(10)
      held = System.monotonic_time(:nanosecond) - returned
      true = :erlang.resume_process(writer.pid)
      :ok = Task.await(writer)
      write = phases(:write)
      true = write.native_ns >= 50_000_000
      true = returned - paused >= 50_000_000
      true = write.return_ns >= held
    end)

    :ok = Redb.close(db)
  end

  defp phases(operation) do
    receive do
      {^operation, sample} -> sample
    after
      1000 -> raise "missing sample"
    end
  end
end

[path] = System.argv()
NifTimingChild.run(path)
