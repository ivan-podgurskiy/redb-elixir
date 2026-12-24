defmodule RedbTest do
  use ExUnit.Case, async: false
  alias Redb.Native
  @moduletag :tmp_dir
  @opts [create: true, cache_bytes: 4_194_304]

  setup %{tmp_dir: dir} do
    %{path: Path.join(dir, "db.redb")}
  end

  test "open validates before touching disk", %{path: path} do
    assert {:error, :not_found} = Redb.open(path)

    for opts <- [
          [create: true, create: false],
          [other: true],
          [create: 1],
          [cache_bytes: 4_194_303],
          [cache_bytes: 1_073_741_825],
          [cache_bytes: -1],
          [cache_bytes: 1.0],
          [{:create, true} | :bad],
          nil
        ] do
      assert {:error, :invalid_argument} = Redb.open(path, opts)
    end

    for bad <- [nil, "", <<255>>, <<1::1>>, "oops\0"] do
      assert {:error, :invalid_argument} = Redb.open(bad, @opts)
    end

    assert {:error, :invalid_argument} = Native.open("relative", true, 4_194_304)
    assert {:error, :invalid_argument} = Redb.close(make_ref())
    refute File.exists?(path)
  end

  test "aliases share state across processes and successful close releases immediately", %{
    path: path
  } do
    db =
      Task.async(fn ->
        {:ok, db} = Redb.open(path, @opts)
        db
      end)
      |> Task.await()

    assert {:error, :locked} = Redb.open(path)
    assert :ok = Task.async(fn -> Redb.close(db) end) |> Task.await()
    assert :ok = Redb.close(db)
    assert {:error, :closed} = Native.probe(db, 0, :ok)
    assert {:ok, fresh} = Redb.open(path)
    assert :ok = Redb.close(fresh)
  end

  test "closing excludes operations and preserves a simulated close failure", %{path: path} do
    {:ok, db} = Redb.open(path, @opts)
    task = Task.async(fn -> Native.probe(db, 300, :io) end)
    eventually(fn -> Native.active(db) == {:error, :busy} end)
    assert {:error, :busy} = Redb.close(db)
    assert {:error, :busy} = Native.probe(db, 0, :ok)
    assert {:error, :io} = Task.await(task)
    assert {:error, :io} = Redb.close(db)
    assert {:error, :closed} = Native.probe(db, 0, :ok)
  end

  test "ambiguous commit quarantines while allowing drain and close", %{path: path} do
    {:ok, db} = Redb.open(path, @opts)
    task = Task.async(fn -> Native.probe(db, 300, :ok) end)
    eventually(fn -> Native.active(db) == {:ok, 1} end)
    assert {:error, :commit_unknown} = Native.probe(db, 0, :commit_unknown)
    assert {:error, :unavailable} = Native.probe(db, 0, :ok)
    assert {:error, :busy} = Redb.close(db)
    assert :ok = Task.await(task)
    assert :ok = Redb.close(db)
  end

  test "eight operations saturate admission", %{path: path} do
    assert :erlang.system_info(:dirty_io_schedulers) >= 9, "run with +SDio 10"
    {:ok, db} = Redb.open(path, @opts)
    tasks = for _ <- 1..8, do: Task.async(fn -> Native.probe(db, 400, :ok) end)
    eventually(fn -> Native.active(db) == {:ok, 8} end)
    assert {:error, :busy} = Native.probe(db, 0, :ok)
    assert {:error, :busy} = Redb.close(db)
    for task <- tasks, do: assert(:ok == Task.await(task))
    assert :ok = Redb.close(db)
  end

  test "killing a dirty caller leaves another alias usable", %{path: path} do
    {:ok, db} = Redb.open(path, @opts)
    {pid, ref} = spawn_monitor(fn -> Native.probe(db, 500, :write) end)
    eventually(fn -> Native.active(db) == {:ok, 1} end)
    assert :ok = Native.probe(db, 0, :ok)
    assert {:error, :busy} = Native.probe(db, 0, :write)
    assert {:error, :busy} = Redb.close(db)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, _, ^pid, :killed}, 2000
    eventually(fn -> Native.active(db) == {:ok, 0} end)
    assert :ok = Native.probe(db, 0, :ok)
    assert :ok = Redb.close(db)
  end

  test "last reference released by live GC, normal exit or kill", %{path: path} do
    for mode <- [:gc, :exit, :kill] do
      parent = self()

      {pid, ref} =
        spawn_monitor(fn ->
          open_and_wait(path, parent)
          :erlang.garbage_collect()
          send(parent, :collected)

          receive do
            :stop -> :ok
          end
        end)

      assert_receive :opened, 2000
      assert {:error, :locked} = Redb.open(path)

      case mode do
        :gc ->
          send(pid, :drop)
          assert_receive :collected, 2000

        :exit ->
          send(pid, :exit)

        :kill ->
          Process.exit(pid, :kill)
      end

      eventually(fn ->
        case Redb.open(path) do
          {:error, :locked} ->
            false

          {:ok, db} ->
            :ok = Redb.close(db)
            true
        end
      end)

      if mode == :gc do
        assert Process.alive?(pid)
        send(pid, :stop)
      end

      assert_receive {:DOWN, ^ref, _, ^pid, _}, 2000
    end
  end

  test "reservation failure precedes file creation and the worker restarts", %{path: path} do
    eventually(fn -> Native.cleanup_stats() == {0, false} end)
    for _ <- 1..70, do: assert({:error, :not_found} == Redb.open(path))

    handles =
      for i <- 1..64 do
        {:ok, db} = Redb.open(path <> "#{i}", @opts)
        db
      end

    assert {64, true} = Native.cleanup_stats()
    assert {:error, :busy} = Redb.open(path, @opts)
    refute File.exists?(path)
    [first | rest] = handles
    :ok = Redb.close(first)
    {:ok, extra} = Redb.open(path, @opts)
    for db <- [extra | rest], do: assert(:ok == Redb.close(db))
    eventually(fn -> Native.cleanup_stats() == {0, false} end)
    {:ok, db} = Redb.open(path)
    assert :ok = Redb.close(db)
  end

  test "purge keeps cleanup executable and releases the lock while the other VM lives", %{
    path: path
  } do
    port =
      Port.open({:spawn_executable, System.find_executable("elixir")}, [
        :binary,
        :exit_status,
        {:line, 1024},
        args: [
          "--erl",
          "+S 2",
          "-pa",
          Application.app_dir(:redb, "ebin"),
          "-pa",
          Application.app_dir(:telemetry, "ebin"),
          Path.join(__DIR__, "support/purge_helper.exs"),
          path
        ]
      ])

    # Allow for VM startup before testing the lock. The purge and file
    # release deadlines below begin only after the child has opened the file.
    assert_receive {^port, {:data, {:eol, "ready"}}}, 15_000
    assert {:error, :locked} = Redb.open(path)
    Port.command(port, "purge\n")
    assert_receive {^port, {:data, {:eol, "purged"}}}, 5000

    eventually(fn ->
      case Redb.open(path) do
        {:error, :locked} ->
          false

        {:ok, db} ->
          :ok = Redb.close(db)
          true
      end
    end)

    Port.command(port, "stop\n")
    assert_receive {^port, {:exit_status, 0}}, 5000
  end

  test "operation unwinding restores admission", %{path: path} do
    {:ok, db} = Redb.open(path, @opts)
    assert {:error, :storage} = Native.unwind_probe(db)
    assert {:ok, 0} = Native.active(db)
    assert :ok = Redb.close(db)
  end

  defp open_and_wait(path, parent) do
    {:ok, db} = Redb.open(path, @opts)
    send(parent, :opened)

    receive do
      :drop -> :ok
      :exit -> exit(:normal)
      :close -> Redb.close(db)
    end
  end

  defp eventually(f, n \\ 300)
  defp eventually(_, 0), do: flunk("timed out")

  defp eventually(f, n) do
    unless f.() do
      Process.sleep(5)
      eventually(f, n - 1)
    end
  end
end
