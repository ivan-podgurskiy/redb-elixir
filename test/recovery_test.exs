defmodule Redb.RecoveryTest do
  use ExUnit.Case, async: false
  alias Redb.Native
  @moduletag :tmp_dir

  for phase <-
        ~w(before_commit partial_write before_sync after_sync lost_reply acknowledged writer_acknowledged) do
    @tag phase: phase, timeout: 90_000
    test "SIGKILL at #{phase} preserves acknowledged batches", %{tmp_dir: dir, phase: phase} do
      for trial <- 1..3 do
        path = Path.join(dir, "trial-#{trial}.redb")
        acknowledgements = crash(path, phase)

        assert acknowledgements ==
                 if(phase in ["acknowledged", "writer_acknowledged"],
                   do: [1, 2, 3, 4, 5],
                   else: [1, 2, 3, 4]
                 )

        recovered = verify(path, acknowledgements)

        case phase do
          "before_commit" ->
            assert recovered == [1, 2, 3, 4]

          phase when phase in ["lost_reply", "acknowledged", "writer_acknowledged"] ->
            assert recovered == [1, 2, 3, 4, 5]

          _ ->
            assert recovered in [[1, 2, 3, 4], [1, 2, 3, 4, 5]]
        end

        trace(phase, trial, acknowledgements, recovered)
      end
    end
  end

  defp trace(phase, trial, acks, recovered) do
    if System.get_env("REDB_RECOVERY_TRACE") == "1" do
      IO.puts("recovery,#{phase},#{trial},#{Enum.join(acks, "|")},#{Enum.join(recovered, "|")}")
    end
  end

  defp crash(path, phase) do
    port =
      Port.open({:spawn_executable, System.find_executable("elixir")}, [
        :binary,
        :exit_status,
        {:line, 1024},
        args: [
          "--erl",
          "+S 2 +SDio 4",
          "-pa",
          Application.app_dir(:redb, "ebin"),
          "-pa",
          Application.app_dir(:telemetry, "ebin"),
          Path.join(__DIR__, "support/crash_child_helper.exs"),
          path,
          phase
        ]
      ])

    try do
      acks = collect(port, "ready " <> phase, [])
      assert {:error, :locked} = Redb.open(path)
      assert Port.command(port, "crash\n")
      assert_receive {^port, {:exit_status, 137}}, 5000
      acks
    after
      if Port.info(port), do: Port.close(port)
    end
  end

  defp collect(port, ready, acks) do
    receive do
      {^port, {:data, {:eol, ^ready}}} ->
        Enum.reverse(acks)

      {^port, {:data, {:eol, "ack " <> id}}} ->
        collect(port, ready, [String.to_integer(id) | acks])

      {^port, other} ->
        flunk("unexpected child event #{inspect(other)}")
    after
      10000 -> flunk("timeout waiting for #{ready}")
    end
  end

  defp batch(id) do
    [
      {:put, "Docs", <<id::32>>, :binary.copy(<<id>>, 16_384)},
      {:put, "Index", <<id::32>>, <<255, id>>}
    ]
  end

  defp with_db(path, fun) do
    {:ok, db} = Redb.open(path)

    try do
      fun.(db)
    after
      assert :ok = Redb.close(db)
    end
  end

  # Build the oracle from the parent's log. The only allowed extra key
  # belongs to batch five, whose commit may have raced the interruption.
  defp verify(path, acks) do
    ids =
      with_db(path, fn db ->
        ids =
          case Redb.get(db, "Index", <<5::32>>) do
            :missing -> acks
            {:ok, <<255, 5>>} -> Enum.uniq(acks ++ [5])
          end

        check_tables(db, ids)
        assert :ok = Redb.write(db, batch(6))
        ids
      end)

    with_db(path, fn db -> check_tables(db, ids ++ [6]) end)
    ids
  end

  defp check_tables(db, ids) do
    docs = for i <- ids, do: {<<i::32>>, :binary.copy(<<i>>, 16_384)}
    index = for i <- ids, do: {<<i::32>>, <<255, i>>}
    assert {:ok, ^docs, :done} = Redb.scan(db, "Docs")
    assert {:ok, ^index, :done} = Redb.scan(db, "Index")
  end

  test "ENOSPC while growing the file aborts before commit", %{tmp_dir: dir} do
    path = Path.join(dir, "growth.redb")
    {:ok, {db, control}} = Native.fault_open(path)
    :ok = Redb.write(db, batch(1))
    :ok = Native.fault_arm(control, :growth)
    assert {:error, :io} = Redb.write(db, batch(5))
    assert Native.fault_hit(control)
    assert {:error, :io} = Redb.close(db)
    assert [1] = verify(path, [1])
  end

  for fault <- [:write, :partial_write, :disk_full, :sync, :after_sync] do
    @tag fault: fault
    test "#{fault} during commit quarantines aliases and preserves atomicity", %{
      tmp_dir: dir,
      fault: fault
    } do
      path = Path.join(dir, "db.redb")
      {:ok, {db, control}} = Native.fault_open(path)
      :ok = Redb.write(db, batch(1))
      assert {:error, :commit_unknown} = Native.fault_write(db, batch(5), control, fault)
      assert Native.fault_hit(control)
      assert {:error, :unavailable} = Task.async(fn -> Redb.get_many(db, []) end) |> Task.await()
      assert {:error, :unavailable} = Redb.scan(db, "Docs")
      assert {:error, :unavailable} = Redb.write(db, batch(2))
      assert {:error, :io} = Redb.close(db)
      assert {:error, :io} = Redb.close(db)
      assert {:error, :closed} = Redb.get(db, "Index", "")
      recovered = verify(path, [1])
      assert recovered in [[1], [1, 5]]
      trace("fault_#{fault}", 1, [1], recovered)
    end
  end

  test "cold read failure returns io without misclassifying corruption", %{tmp_dir: dir} do
    path = Path.join(dir, "read.redb")
    {:ok, db} = Redb.open(path, create: true)
    :ok = Redb.write(db, batch(1))
    :ok = Redb.close(db)
    {:ok, {db, control}} = Native.fault_open(path)
    :ok = Native.fault_arm(control, :read)
    assert {:error, :io} = Redb.get(db, "Docs", <<1::32>>)
    assert Native.fault_hit(control)
    assert {:error, :io} = Redb.close(db)
    assert [1] = verify(path, [1])
  end

  test "close failure is sticky and the released file can be reopened", %{tmp_dir: dir} do
    path = Path.join(dir, "close.redb")
    {:ok, {db, control}} = Native.fault_open(path)
    :ok = Redb.write(db, batch(1))
    :ok = Native.fault_arm(control, :close)
    assert {:error, :io} = Redb.close(db)
    assert Native.fault_hit(control)
    assert {:error, :io} = Redb.close(db)
    assert {:error, :closed} = Redb.write(db, batch(5))
    assert [1] = verify(path, [1])
  end

  test "missing file and read-only directory do not create a database", %{tmp_dir: dir} do
    path = Path.join(dir, "missing.redb")
    assert {:error, :not_found} = Redb.open(path)
    File.chmod!(dir, 0o555)

    try do
      assert {:error, :permission_denied} = Redb.open(path, create: true)
      refute File.exists?(path)
    after
      File.chmod!(dir, 0o755)
    end
  end
end
