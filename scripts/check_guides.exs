# Run the literal guide blocks. Each phase uses a separate BEAM instance.
[phase, directory] = System.argv()
guides = Path.expand("../guides", __DIR__)

blocks = fn name ->
  path = Path.join(guides, name <> ".md")
  source = File.read!(path)
  code = Regex.scan(~r/^```elixir\n(.*?)^```$/ms, source, capture: :all_but_first)
  true = code != [] and length(code) * 2 == length(Regex.scan(~r/^```/m, source))

  for {[snippet], index} <- Enum.with_index(code, 1) do
    fn ->
      Code.eval_string(snippet, [], file: path)
      IO.puts("Passed #{name} example #{index}")
    end
  end
end

[seed, upgrade] = blocks.("upgrading")

File.cd!(directory, fn ->
  case phase do
    "previous" ->
      seed.()

    "candidate" ->
      for name <- ~w(getting-started supervision errors), run <- blocks.(name), do: run.()
      original = File.read!("previous.redb")
      upgrade.()
      ^original = File.read!("previous.redb")

      # Also exercise the snippets embedded in the public API reference.
      {:docs_v1, _, _, _, %{"en" => writer}, _, _} = Code.fetch_docs(Redb.Writer)
      {:docs_v1, _, _, _, _, _, functions} = Code.fetch_docs(Redb)

      {_, _, _, %{"en" => scan}, _} =
        Enum.find(functions, &match?({{:function, :scan, 3}, _, _, _, _}, &1))

      {:ok, db} = Redb.open("api.redb", create: true)

      [{:ok, _}] =
        for [example] <- Regex.scan(~r/^(?:    .+\n)+/m, writer),
            do: Code.eval_string(example, db: db)

      {:ok, db} = Redb.open("api.redb")

      try do
        [line] = Regex.run(~r/^    Redb.scan.*$/m, scan)
        {{:ok, [{"42", "draft"}], :done}, _} = Code.eval_string(line, db: db, key: "41")
      after
        :ok = Redb.close(db)
      end

      IO.puts("Passed API examples")

    "rollback" ->
      {:ok, db} = Redb.open("previous.redb")

      try do
        {:ok, "draft"} = Redb.get(db, "docs", "42")
      after
        :ok = Redb.close(db)
      end

      IO.puts("Passed rollback with the previous build")
  end
end)
