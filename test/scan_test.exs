defmodule Redb.ScanTest do
  use ExUnit.Case, async: false
  @moduletag :tmp_dir
  @mib 1_048_576

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "scan.redb")
    {:ok, db} = Redb.open(path, create: true, cache_bytes: 4 * @mib)
    on_exit(fn -> :ok = Redb.close(db) end)
    %{db: db, path: path}
  end

  defp seed(db, rows) do
    rows
    |> Enum.chunk_every(1024)
    |> Enum.each(fn chunk ->
      assert :ok = Redb.write(db, Enum.map(chunk, fn {k, v} -> {:put, "T", k, v} end))
    end)
  end

  test "adjacent large values preserve late differences and consume the full budget", %{
    db: db
  } do
    a = :binary.copy("x", 4096)
    b = :binary.copy("x", 4095) <> "y"
    values = [a, a, b, b, binary_part(a, 0, 4095), "", a, a]
    rows = for {v, i} <- Enum.with_index(values), do: {<<i>>, v}
    seed(db, rows)

    assert {:ok, [{_, first}, {_, second} | _] = ^rows, :done} = Redb.scan(db, "T")
    assert {:ok, [{<<0>>, ^a}], {:after, <<0>>}} = Redb.scan(db, "T", max_bytes: 8193)

    assert {:ok, [{<<0>>, ^a}, {<<1>>, ^a}], {:after, <<1>>}} =
             Redb.scan(db, "T", max_bytes: 8194)

    expected = Enum.drop(rows, 2)
    assert {{:ok, ^expected, :done}, _, _} = Redb.Native.timed_scan(db, "T", after: <<1>>)
    assert :ok = Redb.put(db, "T", <<1>>, b)
    assert {:ok, [{<<0>>, ^a}, {<<1>>, ^b}], :done} = Redb.scan(db, "T", before: <<2>>)
    assert first == a and second == a
  end

  test "identical large values paginate by key even after a late byte difference", %{db: db} do
    prefix = :binary.copy("p", 4095)
    rows = for i <- 0..100, do: {<<i>>, prefix <> <<min(i, 2)>>}
    seed(db, rows)

    assert {:ok, page, {:after, <<99>>}} = Redb.scan(db, "T")
    assert page == Enum.take(rows, 100)
    assert {:ok, [last], :done} = Redb.scan(db, "T", after: <<99>>)
    assert page ++ [last] == rows
    assert {:ok, tail, :done} = Redb.scan(db, "T", after: <<1>>)
    assert tail == Enum.drop(rows, 2)
  end

  test "only small values are unpacked on the caller scheduler", %{db: db} do
    for {size, encoding} <- [
          {64, :direct},
          {65, :packed},
          {256, :packed},
          {257, :direct},
          {4096, :direct}
        ] do
      rows = for i <- 1..16, do: {<<i>>, :binary.copy(<<i>>, size)}
      seed(db, rows)
      assert ^encoding = Redb.Native.scan_encoding(db, "T", limit: 16)
      assert {:ok, ^rows, :done} = Redb.scan(db, "T", limit: 16)
    end
  end

  test "upper bound excludes the lookahead key at both page limits", %{db: db} do
    rows = for k <- ["", "k", "k\0", "k\0\0", "k\x01"], do: {k, :binary.copy(k, 4096)}
    seed(db, rows)
    page = Enum.slice(rows, 1, 2)
    bytes = 3 * 4097

    for start <- [[from: "k"], [after: ""]], cap <- [[limit: 2], [max_bytes: bytes]] do
      opts = start ++ cap
      assert {:ok, ^page, :done} = Redb.scan(db, "T", [before: "k\0\0"] ++ opts)
      assert {:ok, ^page, {:after, "k\0"}} = Redb.scan(db, "T", [before: "k\x01"] ++ opts)
    end
  end

  test "binary order and bounded pages match a sorted model", %{db: db} do
    keys = [
      "",
      <<0>>,
      <<0, 0>>,
      <<0, 255>>,
      "a",
      "a\0",
      "a/b",
      "aa",
      <<127>>,
      <<128>>,
      <<255>>,
      <<255, 0>>,
      <<255, 255>>
    ]

    rows = for {k, i} <- Enum.with_index(keys), do: {k, :binary.copy(<<i>>, rem(i, 4))}
    seed(db, Enum.reverse(rows))
    assert {:ok, ^rows, :done} = Redb.scan(db, "T")

    endpoints = [
      nil,
      "",
      <<0>>,
      <<0, 1>>,
      "a",
      "a/",
      "b",
      <<128>>,
      <<254>>,
      <<255>>,
      <<255, 255, 0>>
    ]

    for mode <- [:from, :after],
        lo <- endpoints,
        hi <- endpoints,
        is_nil(lo) or is_nil(hi) or lo <= hi,
        {limit, bytes} <- [{1, 12}, {3, 8}, {100, 11}, {1024, 1024}] do
      opts = [limit: limit, max_bytes: bytes]
      opts = if lo, do: [{mode, lo} | opts], else: opts
      opts = if hi, do: [{:before, hi} | opts], else: opts

      expected =
        rows
        |> Enum.filter(fn {k, _} ->
          (is_nil(lo) or k > lo or (mode == :from and k == lo)) and (is_nil(hi) or k < hi)
        end)
        |> Enum.sort()

      assert pages(db, opts, length(rows)) == expected
    end
  end

  defp pages(db, opts, fuel) do
    assert fuel > 0
    assert {:ok, rows, continuation} = Redb.scan(db, "T", opts)
    assert length(rows) <= opts[:limit]
    assert Enum.sum(for {k, v} <- rows, do: byte_size(k) + byte_size(v)) <= opts[:max_bytes]

    case continuation do
      :done ->
        rows

      {:after, cursor} ->
        assert {^cursor, _} = List.last(rows)
        if opts[:after], do: assert(cursor > opts[:after])
        next = opts |> Keyword.delete(:from) |> Keyword.put(:after, cursor)
        rest = pages(db, next, fuel - 1)
        assert rest != []
        rows ++ rest
    end
  end

  test "missing and emptied tables, closed and quarantined handles", %{db: db} do
    assert {:ok, [], :done} = Redb.scan(db, "T")
    seed(db, [{"a", "1"}])
    :ok = Redb.delete(db, "T", "a")
    assert {:ok, [], :done} = Redb.scan(db, "T", from: "")
    assert {:error, :commit_unknown} = Redb.Native.probe(db, 0, :commit_unknown)
    assert {:error, :unavailable} = Redb.scan(db, "T")
    :ok = Redb.close(db)
    assert {:error, :closed} = Redb.scan(db, "T", after: "", before: "")
  end

  test "row defaults, maximum and lookahead bounded by before", %{db: db} do
    rows = for i <- 0..1024, do: {<<i::16>>, <<>>}
    seed(db, rows)
    assert {:ok, Enum.take(rows, 100), {:after, <<99::16>>}} == Redb.scan(db, "T")

    for n <- [1, 99, 100, 101, 1023, 1024] do
      assert {:ok, Enum.take(rows, n), :done} == Redb.scan(db, "T", limit: n, before: <<n::16>>)
      assert {:ok, Enum.take(rows, n), {:after, <<n - 1::16>>}} == Redb.scan(db, "T", limit: n)
    end

    assert {:ok, [{<<1024::16>>, ""}], :done} = Redb.scan(db, "T", after: <<1023::16>>, limit: 1)
  end

  test "zero bytes, first row overflow, exact budget and resuming with a larger budget", %{db: db} do
    seed(db, [{"", ""}, {"a", ""}, {"bb", "xx"}, {"c", "1"}])
    assert {:ok, [{"", ""}], {:after, ""}} = Redb.scan(db, "T", limit: 1)
    assert {:ok, [{"", ""}, {"a", ""}], {:after, "a"}} = Redb.scan(db, "T", max_bytes: 1)
    assert {:error, :too_large} = Redb.scan(db, "T", after: "a", max_bytes: 3)
    assert {:ok, [{"bb", "xx"}], {:after, "bb"}} = Redb.scan(db, "T", after: "a", max_bytes: 4)

    assert {:ok, [{"bb", "xx"}], :done} =
             Redb.scan(db, "T", after: "a", before: "c", max_bytes: 4)

    assert {:ok, [{"bb", "xx"}, {"c", "1"}], :done} = Redb.scan(db, "T", after: "a", max_bytes: 6)
  end

  test "2 MiB default and 8 MiB maximum count key and value bytes", %{db: db} do
    value = :binary.copy(<<255>>, @mib - 1)
    rows = for n <- 1..8, do: {<<n>>, value}
    for chunk <- Enum.chunk_every(rows, 4), do: seed(db, chunk)
    assert {:ok, Enum.take(rows, 2), {:after, <<2>>}} == Redb.scan(db, "T")

    assert {:ok, Enum.take(rows, 7), {:after, <<7>>}} ==
             Redb.scan(db, "T", max_bytes: 8 * @mib - 1)

    assert {:ok, ^rows, :done} = Redb.scan(db, "T", max_bytes: 8 * @mib)
    seed(db, [{<<9>>, ""}])
    assert {:ok, ^rows, {:after, <<8>>}} = Redb.scan(db, "T", max_bytes: 8 * @mib)
  end

  test "invalid options, malformed inputs, reversed and oversized bounds", %{db: db} do
    for opts <- [
          nil,
          %{},
          [:bad],
          [{:limit, 1} | nil],
          [unknown: true],
          [from: nil],
          [from: <<1::1>>],
          [after: 1],
          [before: []],
          [from: "", after: ""],
          [after: "", from: ""],
          [from: "b", before: "a"],
          [after: "z", before: "a"],
          [limit: 0],
          [limit: 1025],
          [limit: -1],
          [limit: 1.0],
          [max_bytes: 0],
          [max_bytes: 8 * @mib + 1],
          [max_bytes: :infinity]
        ] do
      assert {:error, :invalid_argument} = Redb.scan(db, "T", opts)
    end

    for opt <- [from: "", after: "", before: "", limit: 1, max_bytes: 1] do
      assert {:error, :invalid_argument} = Redb.scan(db, "T", [opt, opt])
    end

    assert {:error, :invalid_argument} = Redb.scan(db, "1bad")
    assert {:error, :invalid_argument} = Redb.scan(make_ref(), "T")
    key = :binary.copy("k", 4096)
    seed(db, [{key, "v"}])
    assert {:ok, [{^key, "v"}], :done} = Redb.scan(db, "T", from: key)

    for tag <- [:from, :after, :before] do
      assert {:error, :too_large} = Redb.scan(db, "T", [{tag, key <> "x"}])
    end
  end

  test "cursor survives deletion, inserts on both sides, updates and reopen", %{
    db: db,
    path: path
  } do
    seed(db, [{"a", "1"}, {"c", "1"}, {"e", "1"}, {"g", "1"}, {"i", "1"}])

    assert {:ok, [{"a", "1"}, {"c", "1"}], {:after, cursor}} =
             Redb.scan(db, "T", from: "a", before: "i", limit: 2)

    assert :ok =
             Task.async(fn ->
               Redb.write(db, [
                 {:delete, "T", cursor},
                 {:put, "T", "b", "2"},
                 {:put, "T", "d", "2"},
                 {:put, "T", "e", "2"},
                 {:delete, "T", "g"}
               ])
             end)
             |> Task.await()

    opts = [after: cursor, before: "i", limit: 2]
    expected = {:ok, [{"d", "2"}, {"e", "2"}], :done}
    assert expected == Redb.scan(db, "T", opts)
    :ok = Redb.close(db)
    {:ok, fresh} = Redb.open(path)

    try do
      assert expected == Redb.scan(fresh, "T", opts)
    after
      :ok = Redb.close(fresh)
    end
  end

  test "scan controls agree on the last emitted row and the bytes charged", %{db: db} do
    rows = for i <- 1..101, do: {<<i::256>>, :binary.copy(<<i>>, 128)}
    seed(db, rows)

    for {opts, count, more} <- [
          {[limit: 100], 100, true},
          {[limit: 100, before: <<101::256>>], 100, false},
          {[max_bytes: 1599], 9, true},
          {[max_bytes: 1600], 10, true},
          {[after: <<101::256>>], 0, false},
          {[from: <<10::256>>, before: <<10::256>>], 0, false}
        ] do
      reply = Redb.scan(db, "T", opts)
      assert {:ok, returned, _} = reply
      assert length(returned) == count
      assert {^reply, _, _} = Redb.Native.timed_scan(db, "T", opts)
      assert {^reply, _, _} = Redb.Native.scan_probe(db, "T", opts, :legacy)

      for mode <- [:traverse, :scratch, :binaries] do
        assert {{:ok, ^count, bytes, ^more}, start, stop} =
                 Redb.Native.scan_probe(db, "T", opts, mode)

        assert stop >= start
        assert bytes == count * 160
      end
    end

    for mode <- [:traverse, :scratch, :binaries, :legacy] do
      assert {{:error, :too_large}, _, _} =
               Redb.Native.scan_probe(db, "T", [max_bytes: 159], mode)

      assert {{:error, :invalid_argument}, _, _} =
               Redb.Native.scan_probe(db, "T", [limit: 0], mode)
    end

    assert {{:error, :invalid_argument}, _, _} = Redb.Native.scan_probe(db, "T", [], :unknown)
  end

  test "returned binaries and a large cursor survive replacement, close and caller GC", %{db: db} do
    # Exercise both sides of the small binary boundary and a key at the schema limit.
    sizes = [0, 1, 63, 64, 65, 128, 4096, 1_048_576]

    rows =
      for {n, i} <- Enum.with_index(sizes, 1) do
        {<<i>> <> :binary.copy(<<255>>, min(4095, n)), :binary.copy(<<i>>, n)}
      end

    seed(db, rows ++ [{<<255>>, "tail"}])
    bytes = Enum.sum(for {k, v} <- rows, do: byte_size(k) + byte_size(v))
    task = Task.async(fn -> Redb.scan(db, "T", max_bytes: bytes) end)
    assert {:ok, page, {:after, cursor}} = Task.await(task)
    assert {:ok, [{<<255>>, "tail"}], :done} = Redb.scan(db, "T", after: cursor)
    seed(db, for({k, _} <- rows, do: {k, "replacement"}))
    :ok = Redb.close(db)
    :erlang.garbage_collect()
    assert page == rows
    assert cursor == elem(List.last(rows), 0)
    assert :binary.referenced_byte_size(cursor) == 4096

    for {k, v} <- page, bin <- [k, v] do
      # OTP 27 and 29 report different sizes for small heap binaries. Compare
      # with independently owned storage of the same size on this runtime.
      assert :binary.referenced_byte_size(bin) == :binary.referenced_byte_size(:binary.copy(bin))
    end
  end

  if :erlang.system_info(:dirty_io_schedulers) > 1 do
    # Hold another operation open throughout each scan using the test backend.
    defp with_shared_handle(dir, rows, fun) do
      alias Redb.Native
      {:ok, {db, control}} = Native.fault_open(Path.join(dir, "shared.redb"))

      try do
        seed(db, rows)
        :ok = Native.fault_arm(control, :pause_sync)
        writer = Task.async(fn -> Redb.put(db, "other", "k", "v") end)

        try do
          assert Enum.any?(1..1000, fn _ ->
                   Process.sleep(1)
                   Native.fault_hit(control)
                 end)

          fun.(db)
        after
          :ok = Native.resume_sync(control)
          assert :ok = Task.await(writer)
        end
      after
        :ok = Redb.close(db)
      end
    end

    test "shared scans preserve packed prefixes, direct tails and exact cursors", %{tmp_dir: dir} do
      prefix =
        for i <- 1..32 do
          width = Enum.at([65, 127, 128, 256], rem(i, 4))
          {<<i>> <> :binary.copy(<<0>>, rem(i, 2) * 63), :binary.copy(<<i>>, width)}
        end

      rows =
        [{"", :binary.copy("a", 65)} | prefix] ++
          [
            {<<33>>, :binary.copy("b", 257)},
            {<<34>>, ""},
            {:binary.copy("z", 65), :binary.copy("c", 128)},
            {<<255>>, "end"}
          ]

      with_shared_handle(dir, rows, fn db ->
        assert {:error, :too_large} = Redb.scan(db, "T", max_bytes: 64)
        assert {:ok, ^rows, :done} = Redb.scan(db, "T")

        assert {:ok, ^rows, :done} =
                 Redb.NativeTiming.with_timing(1, fn -> Redb.scan(db, "T") end)

        assert {:ok, [], :done} = Redb.scan(db, "T", before: "")

        for n <- [1, 15, 16, 32, 33, 34, 35, 36] do
          page = Enum.take(rows, n)
          {cursor, _} = List.last(page)
          reply = {:ok, page, {:after, cursor}}
          bytes = Enum.sum(for {k, v} <- page, do: byte_size(k) + byte_size(v))

          for opts <- [[limit: n], [max_bytes: bytes]] do
            assert ^reply = Redb.scan(db, "T", opts)
            assert {^reply, _, _} = Redb.Native.timed_scan(db, "T", opts)
            assert {^reply, _, _} = Redb.Native.scan_probe(db, "T", opts, :legacy)
          end

          assert {:ok, Enum.drop(rows, n), :done} == Redb.scan(db, "T", after: cursor)
        end
      end)
    end

    test "shared direct pages charge each repeated row", %{tmp_dir: dir} do
      v = :binary.copy("z", 4096)
      rows = for i <- 1..100, do: {<<i>>, v}

      with_shared_handle(dir, rows, fn db ->
        assert {:ok, ^rows, :done} = Redb.scan(db, "T")
        assert {{:ok, ^rows, :done}, _, _} = Redb.Native.timed_scan(db, "T", [])
        assert {:ok, [{<<1>>, ^v}], {:after, <<1>>}} = Redb.scan(db, "T", max_bytes: 8193)
      end)
    end

    test "shared scans copy large pages directly on dirty I/O schedulers", %{tmp_dir: dir} do
      rows = for i <- 1..101, do: {<<i::256>>, :binary.copy(<<i>>, 4096)}

      with_shared_handle(dir, rows, fn db ->
        assert :direct = Redb.Native.scan_encoding(db, "T", [])
        assert :direct = Redb.Native.scan_encoding(db, "T", limit: 16)
        assert {:ok, page, {:after, <<100::256>>}} = Redb.scan(db, "T")
        assert page == Enum.take(rows, 100)
        assert Enum.all?(page, fn {_, v} -> :binary.referenced_byte_size(v) == 4096 end)
      end)
    end

    if :erlang.system_info(:dirty_io_schedulers) > 8 do
      test "scans resume immediately after saturation without changing encoding", %{
        tmp_dir: dir
      } do
        alias Redb.Native
        rows = for i <- 1..16, do: {<<i>>, :binary.copy(<<i>>, 512)}

        with_shared_handle(dir, rows, fn db ->
          assert :direct = Native.scan_encoding(db, "T", [])
          tasks = for _ <- 1..7, do: Task.async(fn -> Native.probe(db, 500, :ok) end)

          assert Enum.any?(1..100, fn _ ->
                   Process.sleep(1)
                   Native.active(db) == {:ok, 8}
                 end)

          assert {:error, :busy} = Redb.scan(db, "T")
          assert List.duplicate(:ok, 7) == Task.await_many(tasks)

          assert :direct = Native.scan_encoding(db, "T", [])
          assert {:ok, ^rows, :done} = Redb.scan(db, "T")
        end)
      end
    end

    test "large packets stop at capacity and never expose an unused suffix", %{tmp_dir: dir} do
      # Start with small rows, then force the packed prefix to end mid-page.
      widths =
        List.duplicate(128, 32) ++
          List.duplicate(4093, 108) ++
          [8192, 8193, 0, 65, 1024, 4096, 1_048_576]

      rows =
        for {size, i} <- Enum.with_index(widths, 1), do: {<<i::256>>, :binary.copy(<<i>>, size)}

      with_shared_handle(dir, rows, fn db ->
        for n <- [1, 15, 16, 99, 100, 126, 127, 128, 140, 141, 142, 146] do
          page = Enum.take(rows, n)
          bytes = Enum.sum(for {k, v} <- page, do: byte_size(k) + byte_size(v))
          expected = {:ok, page, {:after, <<n::256>>}}

          for opts <- [
                [limit: n],
                [limit: 1024, max_bytes: bytes],
                [limit: 1024, before: <<n + 2::256>>, max_bytes: bytes + 1]
              ] do
            assert ^expected = Redb.scan(db, "T", opts)
            assert {^expected, _, _} = Redb.Native.timed_scan(db, "T", opts)
            assert {^expected, _, _} = Redb.Native.scan_probe(db, "T", opts, :legacy)
          end

          assert {:ok, ^page, :done} = Redb.scan(db, "T", limit: 1024, before: <<n + 1::256>>)
        end

        for start <- [1, 141, 142, 144, 146] do
          assert {:ok, page, :done} = Redb.scan(db, "T", from: <<start::256>>, limit: 1024)
          assert page == Enum.drop(rows, start - 1)

          for {_, value} <- page, byte_size(value) > 64 do
            assert :binary.referenced_byte_size(value) == byte_size(value)
          end
        end

        assert {:error, :too_large} = Redb.scan(db, "T", max_bytes: 159)
      end)
    end

    test "maximum row count owns each binary after caller exit, close and GC", %{tmp_dir: dir} do
      rows = for i <- 1..1025, do: {<<i::512>>, :binary.copy(<<i::16>>, 128)}

      page =
        with_shared_handle(dir, rows, fn db ->
          Task.async(fn ->
            assert {:ok, page, {:after, <<1024::512>>}} = Redb.scan(db, "T", limit: 1024)

            for {k, v} <- page, bin <- [k, v] do
              assert :binary.referenced_byte_size(bin) ==
                       :binary.referenced_byte_size(:binary.copy(bin))
            end

            page
          end)
          |> Task.await()
        end)

      :erlang.garbage_collect()
      assert page == Enum.take(rows, 1024)
    end
  end

  test "concurrent atomic replacements never mix versions within one page", %{db: db} do
    seed(db, version(0))
    parent = self()

    readers =
      for _ <- 1..3 do
        Task.async(fn ->
          assert {:ok, version(0), :done} == Redb.scan(db, "T", limit: 256)
          send(parent, :ready)
          snapshots(db, 0, 0)
        end)
      end

    for _ <- readers, do: assert_receive(:ready, 2000)
    for n <- 1..12, do: seed(db, version(n))
    for reader <- readers, do: send(reader.pid, :stop)

    for {count, last} <- Task.await_many(readers) do
      assert count > 1
      assert last > 0
    end

    assert {:ok, version(12), :done} == Redb.scan(db, "T", limit: 256)
  end

  defp version(n), do: for(i <- 1..256, do: {<<i::16>>, <<n, i::16, 0::32744>>})

  defp snapshots(db, last, count) do
    assert {:ok, [{_, <<n, _::16, _::binary>>} | _] = rows, :done} =
             Redb.scan(db, "T", limit: 256)

    assert n >= last
    assert rows == version(n)

    receive do
      :stop -> {count + 1, n}
    after
      1 -> snapshots(db, n, count + 1)
    end
  end
end
