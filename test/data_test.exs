defmodule Redb.DataTest do
  use ExUnit.Case, async: false
  alias Redb.{Native, Writer}
  @moduletag :tmp_dir
  @mib 1_048_576
  @put {:put, "D", "", "v"}

  setup %{tmp_dir: dir} = context do
    path = Path.join(dir, "data.redb")
    if context[:fixture], do: fixture("seed", path)
    {:ok, db} = Redb.open(path, create: true, cache_bytes: 4 * @mib)
    on_exit(fn -> :ok = Redb.close(db) end)
    %{db: db, path: path}
  end

  test "empty bytes, prefixes, ordering, duplicates, overwrite and delete", %{db: db} do
    assert {:ok, []} = Redb.get_many(db, [])
    assert :missing = Redb.get(db, "D", "")
    assert :ok = Redb.put(db, "D", "", "")
    assert {:ok, ""} = Redb.get(db, "D", "")
    assert :ok = Redb.put(db, "D", "", <<255>>)
    assert :ok = Redb.put(db, "D", <<0>>, <<>>)
    assert :ok = Redb.put(db, "D", <<0, 255>>, <<0>>)

    assert {:ok, [<<0>>, :missing, <<>>, <<255>>, <<0>>]} =
             Redb.get_many(db, [
               {"D", <<0, 255>>},
               {"d", ""},
               {"D", <<0>>},
               {"D", ""},
               {"D", <<0, 255>>}
             ])

    for _ <- 1..2, do: assert(:ok == Redb.delete(db, "D", ""))
    assert :missing = Redb.get(db, "D", "")
    assert :ok = Redb.close(db)
    assert {:error, :closed} = Redb.get_many(db, [])
    assert {:error, :closed} = Redb.write(db, [@put])
  end

  test "checks see original values and mutations follow list order", %{db: db} do
    assert :ok =
             Redb.write(db, [
               {:check, "D", "", :missing},
               @put,
               {:delete, "D", ""},
               {:put, "D", "", ""}
             ])

    assert {:error, :conflict} = Redb.write(db, [{:check, "D", "", :missing}, @put])

    assert {:error, :conflict} =
             Redb.write(db, [{:check, "D", "", ""}, {:check, "E", "", ""}, @put])

    assert {:ok, ""} = Redb.get(db, "D", "")
    assert :ok = Redb.write(db, [{:check, "D", "", ""}, @put, {:delete, "D", ""}])
    assert :missing = Redb.get(db, "D", "")
  end

  test "failure after one mutation rolls back both tables across reopen", %{db: db, path: path} do
    assert :ok = Redb.write(db, version(1))
    assert {:error, :storage} = Native.fail_write(db, version(2))
    assert {:ok, [<<1>>, <<1>>]} = pair(db)
    assert :ok = Redb.close(db)
    {:ok, fresh} = Redb.open(path)
    assert {:ok, [<<1>>, <<1>>]} = pair(fresh)
    assert :ok = Redb.close(fresh)
  end

  @tag fixture: true
  test "Rust file round trip, no implicit table creation and late schema rollback", %{
    db: db,
    path: path
  } do
    key = <<0, 255>>
    assert {:ok, [{^key, "rust"}], :done} = Redb.scan(db, "Data", before: "large")
    assert {:error, :too_large} = Redb.scan(db, "Data")
    assert {:ok, "rust"} = Redb.get(db, "Data", key)
    assert {:error, :too_large} = Redb.get_many(db, [{"Data", key}, {"Data", "large"}])
    assert {:error, :too_large} = Redb.write(db, [{:check, "Data", "large", ""}, @put])

    assert {:error, :too_large} = Redb.put(db, "Data", "large", "new")
    assert {:error, :too_large} = Redb.delete(db, "Data", "large")
    assert {:error, :too_large} = Redb.get(db, "Data", "large")

    for table <- ["Wrong", "Multi"] do
      assert {:error, :schema_mismatch} = Redb.scan(db, table)
      assert {:error, :schema_mismatch} = Redb.get(db, table, "")
      assert {:error, :schema_mismatch} = Redb.delete(db, table, "")

      assert {:error, :schema_mismatch} =
               Redb.write(db, [
                 {:put, "Data", key, "bad"},
                 {:put, "RolledBack", "", ""},
                 {:put, table, "", ""}
               ])

      assert {:ok, "rust"} = Redb.get(db, "Data", key)
    end

    assert :ok =
             Redb.write(db, [
               {:check, "Checked", key, :missing},
               {:delete, "Absent", key},
               {:put, "Data", key, "elixir"}
             ])

    assert :ok = Redb.close(db)
    fixture("verify", path)
  end

  @tag fixture: true
  test "a late schema error rolls back all requests in a writer commit", %{db: db} do
    w = start_supervised!({Writer, db: db, flush_interval: 60_000})
    {:ok, first} = Writer.submit(w, [@put])
    {:ok, second} = Writer.submit(w, [{:put, "Wrong", "", "bad"}])
    assert :ok = Writer.flush(w)
    assert {:error, :schema_mismatch} = Writer.await(first)
    assert {:error, :schema_mismatch} = Writer.await(second)
    assert :missing = Redb.get(db, "D", "")
    assert %{pending: 0, commits: 0, failed: 2} = Writer.stats(w)
    {:ok, next} = Writer.submit(w, [@put])
    :ok = Writer.flush(w)
    assert :ok = Writer.await(next)
    assert {:ok, "v"} = Redb.get(db, "D", "")
  end

  defp fixture(mode, path) do
    {out, status} =
      System.cmd(
        "cargo",
        ["run", "--offline", "--locked", "--release", "--example", "fixture", "--", mode, path],
        cd: "native/redb_nif",
        stderr_to_stdout: true
      )

    assert status == 0, out
  end

  test "invalid input is rejected before any mutation", %{db: db} do
    deep = Enum.reduce(1..10000, nil, fn _, a -> [a] end)

    for ops <- [
          [],
          nil,
          deep,
          [@put | :bad],
          [{:check, "D", "", :missing}],
          [@put, {:check, "D", "", "v"}],
          [@put, {:put, "D", ""}],
          [@put, {:delete, "D", "", ""}],
          [@put, {:bad, "D", ""}],
          [@put, {:put, "D", "", <<1::1>>}],
          [{:check, "D", "", nil}, @put]
        ] do
      assert {:error, :invalid_argument} = Redb.write(db, ops)
    end

    for input <- [nil, deep, [{"D", ""} | :bad], [{"D", <<1::1>>}], [{"D", 1}], [@put]] do
      assert {:error, :invalid_argument} = Redb.get_many(db, input)
    end

    for name <- ["", "1x", "_x", "a\n", "a\0", "я", :atom, <<255>>] do
      assert {:error, :invalid_argument} = Redb.get(db, name, "")
      assert {:error, :invalid_argument} = Redb.put(db, name, "", "")
    end

    assert {:error, :invalid_argument} = Redb.write(make_ref(), [@put])
    assert {:error, :invalid_argument} = Redb.get(nil, "D", "")
    assert :missing = Redb.get(db, "D", "")
  end

  test "field lengths and count at minus one, exact and plus one", %{db: db} do
    for delta <- [-1, 0, 1] do
      name = String.duplicate("A", 63 + delta)
      key = :binary.copy(<<0>>, 4096 + delta)
      value = :binary.copy(<<255>>, @mib + delta)
      result = if delta == 1, do: {:error, :too_large}, else: :ok
      assert result == Redb.put(db, name, "", "")
      assert result == Redb.put(db, "D", key, "")
      assert result == Redb.put(db, "D", "", value)
      assert result == Redb.write(db, [{:check, "D", "", value}, @put])
      assert result == Redb.write(db, List.duplicate(@put, 1024 + delta))
      pairs = List.duplicate({"D", ""}, 1024 + delta)

      if delta == 1 do
        assert {:error, :too_large} = Redb.get_many(db, pairs)
      else
        assert {:ok, List.duplicate("v", 1024 + delta)} == Redb.get_many(db, pairs)
      end
    end
  end

  test "input and repeated output have independent 8 MiB budgets", %{db: db} do
    full = :binary.copy("x", @mib)
    prefix = List.duplicate({:put, "T", "", full}, 7)

    for delta <- [-1, 0, 1] do
      last = :binary.copy("y", @mib - 8 + delta)
      result = if delta == 1, do: {:error, :too_large}, else: :ok
      assert result == Redb.write(db, prefix ++ [{:put, "U", "", last}])
      assert :ok = Redb.put(db, "V", "", :binary.copy("z", @mib - 1 + delta))
      pairs = List.duplicate({"T", ""}, 7) ++ [{"V", ""}, {"W", ""}]
      assert :ok = Redb.put(db, "W", "", "0")

      case Redb.get_many(db, pairs) do
        {:ok, values} ->
          assert delta <= 0 and Enum.sum(Enum.map(values, &byte_size/1)) == 8 * @mib + delta

        {:error, :too_large} ->
          assert delta == 1
      end
    end
  end

  defp version(n), do: [{:put, "A", "", <<n>>}, {:put, "B", "", <<n>>}]
  defp pair(db), do: Redb.get_many(db, [{"A", ""}, {"B", ""}])

  test "32 conditional creators elect exactly one winner", %{db: db} do
    parent = self()

    tasks =
      for n <- 1..32 do
        Task.async(fn ->
          send(parent, :ready)

          receive do
            :go -> :ok
          end

          ops = [{:check, "A", "", :missing} | version(n)]
          {n, retry(fn -> Redb.write(db, ops) end)}
        end)
      end

    for _ <- tasks, do: assert_receive(:ready, 2000)
    for task <- tasks, do: send(task.pid, :go)
    results = Task.await_many(tasks, 15000)
    assert [{winner, :ok}] = Enum.filter(results, fn {_, r} -> r == :ok end)
    assert 31 == Enum.count(results, fn {_, r} -> r == {:error, :conflict} end)
    assert {:ok, [<<winner>>, <<winner>>]} == pair(db)
  end

  defp retry(f, n \\ 500) do
    case f.() do
      {:error, :busy} when n > 0 ->
        Process.sleep(2)
        retry(f, n - 1)

      result ->
        result
    end
  end

  test "four readers never see torn versions during cross-table writes", %{db: db} do
    :ok = Redb.write(db, version(0))
    parent = self()

    readers =
      for _ <- 1..4 do
        Task.async(fn ->
          assert {:ok, [<<0>>, <<0>>]} = pair(db)
          send(parent, :reading)
          read_versions(db, 0, 0)
        end)
      end

    for _ <- readers, do: assert_receive(:reading, 2000)

    for n <- 1..24 do
      assert :ok = Redb.write(db, version(n))
    end

    for reader <- readers, do: send(reader.pid, :stop)

    for {samples, last} <- Task.await_many(readers) do
      assert samples > 1
      assert last > 0
    end

    assert {:ok, [<<24>>, <<24>>]} = pair(db)
  end

  defp read_versions(db, count, last) do
    assert {:ok, [<<n>>, <<n>>]} = pair(db)
    assert n >= last

    receive do
      :stop -> {count + 1, n}
    after
      1 -> read_versions(db, count + 1, n)
    end
  end

  test "a held writer permits reads, rejects writes and blocks close", %{db: db} do
    :ok = Redb.write(db, version(1))
    writer = Task.async(fn -> Native.probe(db, 500, :write) end)
    wait_active(db, 200)
    assert {:ok, [<<1>>, <<1>>]} = pair(db)
    assert {:error, :busy} = Redb.write(db, version(2))
    assert {:error, :busy} = Redb.close(db)
    assert {:error, :invalid_argument} = Redb.write(db, [@put, :invalid])
    assert :ok = Task.await(writer)
    assert :ok = Redb.write(db, version(2))
    assert {:error, :commit_unknown} = Native.probe(db, 0, :commit_unknown)
    assert {:error, :unavailable} = pair(db)
    assert {:error, :unavailable} = Redb.write(db, version(3))
  end

  test "the writer reports competing direct writes without retrying", %{db: db} do
    w = start_supervised!({Writer, db: db})
    holder = Task.async(fn -> Native.probe(db, 500, :write) end)
    wait_active(db, 200)
    assert {:error, :busy} = Writer.write(w, [@put])
    :ok = Task.await(holder)
    :ok = Writer.flush(w)
    assert :missing = Redb.get(db, "D", "")
    assert %{pending: 0, commits: 0, failed: 1} = Writer.stats(w)
    assert :ok = Writer.write(w, [@put])
  end

  defp wait_active(_, 0), do: flunk("writer did not start")

  defp wait_active(db, n) do
    if Native.active(db) != {:ok, 1} do
      Process.sleep(1)
      wait_active(db, n - 1)
    end
  end

  test "random batches agree with a model before and after reopen", %{db: db, path: path} do
    :rand.seed(:exsss, {32, 12, 9})
    pairs = for t <- ["D", "Idx_2"], k <- ["", <<0>>, <<0, 255>>, <<255>>], do: {t, k}

    model =
      Enum.reduce(1..32, %{}, fn i, model ->
        {t, k} = Enum.random(pairs)
        actual = Map.get(model, {t, k}, :missing)
        conflict = rem(i, 4) == 0
        expected = if conflict, do: "impossible", else: actual

        ops =
          for _ <- 1..10 do
            {name, key} = Enum.random(pairs)
            if :rand.uniform(3) == 1, do: {:delete, name, key}, else: {:put, name, key, <<i>>}
          end

        result = Redb.write(db, [{:check, t, k, expected} | ops])

        updated =
          if conflict do
            assert {:error, :conflict} = result
            model
          else
            assert :ok = result

            Enum.reduce(ops, model, fn
              {:put, t, k, v}, acc -> Map.put(acc, {t, k}, v)
              {:delete, t, k}, acc -> Map.delete(acc, {t, k})
            end)
          end

        assert {:ok, Enum.map(pairs, &Map.get(updated, &1, :missing))} == Redb.get_many(db, pairs)
        updated
      end)

    :ok = Redb.close(db)
    {:ok, fresh} = Redb.open(path)
    assert {:ok, Enum.map(pairs, &Map.get(model, &1, :missing))} == Redb.get_many(fresh, pairs)
    :ok = Redb.close(fresh)
  end
end
