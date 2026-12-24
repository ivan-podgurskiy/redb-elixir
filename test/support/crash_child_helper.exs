# Disposable BEAM only. The parent authorizes the kill through this port's
# stdin. The target PID is always this VM, never supplied by the parent.
defmodule CrashChild do
  alias Redb.Native

  def run(path, phase) do
    {db, control} =
      if phase in ["lost_reply", "acknowledged", "writer_acknowledged"] do
        {:ok, db} = Redb.open(path, create: true)
        {db, nil}
      else
        {:ok, pair} = Native.fault_open(path)
        pair
      end

    for id <- 1..if(phase == "writer_acknowledged", do: 2, else: 4) do
      :ok = Redb.write(db, batch(id))
      IO.puts("ack #{id}")
    end

    case phase do
      "writer_acknowledged" ->
        {:ok, _} = Application.ensure_all_started(:redb)
        {:ok, writer} = Redb.Writer.start_link(db: db, capacity: 4, flush_interval: 60_000)

        tickets =
          for id <- 3..5 do
            # Remove the check so three independent requests can share a commit.
            {:ok, ticket} = Redb.Writer.submit(writer, tl(batch(id)))
            {id, ticket}
          end

        :ok = Redb.Writer.flush(writer)

        for {id, ticket} <- tickets do
          :ok = Redb.Writer.await(ticket)
          IO.puts("ack #{id}")
        end

        %{commits: 1, pending: 0} = Redb.Writer.stats(writer)

      "lost_reply" ->
        :ok = Redb.write(db, batch(5))

      "acknowledged" ->
        :ok = Redb.write(db, batch(5))
        IO.puts("ack 5")

      _ ->
        action =
          case phase do
            "before_commit" -> :pause_before_commit
            "partial_write" -> :pause_partial_write
            "before_sync" -> :pause_sync
            "after_sync" -> :pause_after_sync
          end

        task = Task.async(fn -> Native.fault_write(db, batch(5), control, action) end)
        wait_for_barrier(task, control, 2000)
    end

    IO.puts("ready #{phase}")

    case IO.gets("") do
      "crash\n" ->
        if control && !Native.fault_hit(control), do: raise("expired storage barrier")
        System.cmd("/bin/kill", ["-KILL", System.pid()])
        raise "SIGKILL failed"

      _ ->
        Redb.close(db)
    end
  end

  defp batch(id) do
    key = <<id::32>>

    [
      {:check, "Docs", key, :missing},
      {:put, "Docs", key, :binary.copy(<<id>>, 16_384)},
      {:put, "Index", key, <<255, id>>}
    ]
  end

  defp wait_for_barrier(_, _, 0), do: raise("storage barrier timeout")

  defp wait_for_barrier(task, control, n) do
    unless Native.fault_hit(control) do
      case Task.yield(task, 2) do
        nil -> wait_for_barrier(task, control, n - 1)
        result -> raise "writer returned before barrier: #{inspect(result)}"
      end
    end
  end
end

[path, phase] = System.argv()
CrashChild.run(path, phase)
