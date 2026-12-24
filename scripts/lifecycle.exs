# Run in a fresh, otherwise idle VM after mix test.
defmodule LifecycleStress do
  @opts [create: true, cache_bytes: 4_194_304]
  def run(dir) do
    paths = for i <- 1..20, do: Path.join(dir, "#{i}.redb")

    IO.puts(
      "cycles,rss_kib,beam_bytes,malloc_bytes,descriptors,db_descriptors,rust_live_bytes,heap_bytes"
    )

    _ = sample(dir, -1)
    batch(paths)

    samples =
      for n <- 0..10 do
        if n > 0, do: Enum.each(1..10, fn _ -> batch(paths) end)
        sample(dir, n * 1000)
      end

    {rss, _, heap, fds, live} = hd(samples)

    for {r, _, m, f, l} <- samples do
      if l > live + 1_048_576, do: raise("Rust live allocations grew by more than 1 MiB")
      if f > fds, do: raise("descriptor count grew")
      if m && m > heap + 1_048_576, do: raise("live heap grew by more than 1 MiB")
      if r > rss + 32 * 1024, do: raise("RSS exceeded warm baseline by 32 MiB")
    end
  end

  defp batch(paths) do
    paths
    |> Task.async_stream(
      fn path ->
        for _ <- 1..2 do
          {:ok, db} = Redb.open(path, @opts)
          :ok = Redb.close(db)
        end
      end,
      max_concurrency: 8
    )
    |> Enum.each(fn {:ok, [:ok, :ok]} -> :ok end)

    {pid, ref} = spawn_monitor(fn -> Enum.each(paths, &abandon/1) end)

    receive do
      {:DOWN, ^ref, _, ^pid, :normal} -> :ok
      {:DOWN, ^ref, _, ^pid, reason} -> raise inspect(reason)
    after
      5000 -> raise "owner timeout"
    end

    Enum.each(paths, &abandon_retry/1)
    :erlang.garbage_collect()

    Enum.each(paths, fn path ->
      {:ok, db} = retry(path, 500)
      :ok = Redb.close(db)
    end)
  end

  defp abandon(path) do
    {:ok, _} = Redb.open(path, @opts)
  end

  defp abandon_retry(path) do
    {:ok, _} = retry(path, 500)
  end

  defp retry(path, n) do
    case Redb.open(path, @opts) do
      {:error, :locked} when n > 0 ->
        Process.sleep(2)
        retry(path, n - 1)

      result ->
        result
    end
  end

  defp wait_for_cleanup(attempts) do
    case Redb.Native.cleanup_stats() do
      {0, false} ->
        :ok

      _ when attempts > 0 ->
        Process.sleep(10)
        wait_for_cleanup(attempts - 1)

      state ->
        raise "cleanup did not drain: #{inspect(state)}"
    end
  end

  # Darwin zone statistics can drift even when the live block census is
  # unchanged. Retain both readings and fail on missing census data.
  defp heap_bytes(pid) do
    if :os.type() == {:unix, :darwin} do
      {summary, 0} = System.cmd("heap", ["-q", "-s", "--noContent", pid])

      [bytes] =
        Regex.run(~r/All zones:\s+\d+ nodes \((\d+) bytes\)/, summary, capture: :all_but_first)

      String.to_integer(bytes)
    end
  end

  defp sample(dir, n) do
    :erlang.garbage_collect()
    wait_for_cleanup(200)
    pid = System.pid()
    {out, 0} = System.cmd("lsof", ["-nP", "-a", "-p", pid, "-Ffn"])
    lines = String.split(out, "\n")
    fds = Enum.count(lines, &Regex.match?(~r/^f\d/, &1))
    db = Enum.count(lines, &String.contains?(&1, Path.basename(dir) <> "/"))
    {out, 0} = System.cmd("ps", ["-o", "rss=", "-p", pid])
    rss = String.to_integer(String.trim(out))
    beam = :erlang.memory(:total)
    malloc = Redb.Native.malloc_bytes()
    live = Redb.Native.rust_live_bytes()
    heap = heap_bytes(pid)
    IO.puts("#{n},#{rss},#{beam},#{malloc},#{fds},#{db},#{live},#{heap}")
    if db != 0 or fds == 0, do: raise("invalid descriptor count or database still open")
    {rss, beam, heap, fds, live}
  end
end

dir = Path.join(System.tmp_dir!(), "redb-stress-#{System.pid()}")
File.mkdir!(dir)

try do
  LifecycleStress.run(dir)
after
  File.rm_rf!(dir)
end
