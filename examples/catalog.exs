defmodule CatalogExample do
  @moduledoc """
  Exercise the public API on a fresh file. Run with `mix run examples/catalog.exs`.
  """

  def run do
    dir =
      Path.join(
        System.tmp_dir!(),
        "redb-catalog-#{System.pid()}-#{System.unique_integer([:positive])}"
      )

    File.mkdir!(dir)
    path = Path.join(dir, "catalog.redb")

    try do
      {:error, :not_found} = Redb.open(path)
      {:ok, db} = Redb.open(path, create: true)

      try do
        {:ok, writer} = Redb.Writer.start_link(db: db, capacity: 8)

        try do
          {:ok, ticket} = Redb.Writer.submit(writer, create("42", "draft"))
          :ok = Redb.Writer.await(ticket)
          :ok = Redb.Writer.write(writer, create("43", "draft"))

          # A stale creator cannot overwrite the document or add a second index entry.
          {:error, :conflict} = Redb.Writer.write(writer, create("42", "published"))
          :ok = Redb.Writer.flush(writer)

          {:ok, ["draft", <<>>, :missing]} =
            Redb.get_many(db, [
              {"docs", "42"},
              {"by_state", "draft/42"},
              {"by_state", "published/42"}
            ])
        after
          :ok = Redb.Writer.stop(writer)
        end
      after
        :ok = Redb.close(db)
      end

      {:ok, reopened} = Redb.open(path)

      try do
        {:ok, "draft"} = Redb.get(reopened, "docs", "42")
        # The byte following slash is '0'. Keep the upper bound on every page.
        {:ok, [{"draft/42", <<>>}], {:after, cursor}} =
          Redb.scan(reopened, "by_state", from: "draft/", before: "draft0", limit: 1)

        {:ok, [{"draft/43", <<>>}], :done} =
          Redb.scan(reopened, "by_state", after: cursor, before: "draft0", limit: 1)

        :ok
      after
        :ok = Redb.close(reopened)
      end
    after
      File.rm_rf!(dir)
    end
  end

  defp create(id, state) do
    [
      {:check, "docs", id, :missing},
      {:put, "docs", id, state},
      {:put, "by_state", state <> "/" <> id, <<>>}
    ]
  end
end

:ok = CatalogExample.run()
