# Run the public API in a fresh VM against each frozen release binary.
[app, path] = System.argv()
{:ok, _} = Application.ensure_all_started(:redb)
false = function_exported?(Code.ensure_loaded!(Redb.Native), :scan_probe, 4)
expected_priv = Path.expand("priv", app)
^expected_priv = :code.priv_dir(:redb) |> to_string() |> Path.expand()
false = File.exists?(path)
{:ok, db} = Redb.open(path, create: true)

# Vary lengths and contents so skipping a row or reusing a wrong value is visible.
rows =
  for n <- 0..1024 do
    length = Enum.at([0, 1, 63, 64, 65, 128, 4096], rem(n, 7))
    value = binary_part(:binary.copy(<<n::16>>, div(length + 1, 2)), 0, length)
    {<<n::256>>, value}
  end

try do
  for chunk <- Enum.chunk_every(rows, 512) do
    :ok = Redb.write(db, for({k, v} <- chunk, do: {:put, "docs", k, v}))
  end

  cases =
    for limit <- [1, 2, 99, 100, 101, 1024],
        cap <- [1, 32, 33, 97, 160, 8000, 16000, 412_800, 8_388_608],
        lo <- [0, 5, 924, 1024],
        hi <- [lo, 1025],
        bound <- [:from, :after] do
      selected =
        for {<<i::256>>, _} = row <- rows, i < hi, i > lo or (i == lo and bound == :from), do: row

      {page, _} =
        Enum.reduce_while(Enum.take(selected, limit), {[], cap}, fn {k, v} = row, {acc, left} ->
          rest = left - byte_size(k) - byte_size(v)
          if rest < 0, do: {:halt, {acc, left}}, else: {:cont, {[row | acc], rest}}
        end)

      expected =
        cond do
          page == [] and selected != [] -> {:error, :too_large}
          length(page) == length(selected) -> {:ok, selected, :done}
          true -> {:ok, Enum.reverse(page), {:after, elem(hd(page), 0)}}
        end

      opts = [{bound, <<lo::256>>}, before: <<hi::256>>, limit: limit, max_bytes: cap]
      ^expected = Redb.scan(db, "docs", opts)
      :ok
    end

  IO.puts("#{length(cases)} production scan cases passed")
after
  :ok = Redb.close(db)
  File.rm!(path)
end
