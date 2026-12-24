defmodule Redb.PublicContractTest do
  use ExUnit.Case, async: false

  test "the catalog example works through public calls alone" do
    assert {:ok, _} = Code.eval_file("../examples/catalog.exs", __DIR__)
  end

  @tag :tmp_dir
  test "absence, rejection, conflict and close remain distinguishable", %{tmp_dir: dir} do
    path = Path.join(dir, "records.redb")
    assert {:error, :not_found} = Redb.open(path)
    assert {:ok, db} = Redb.open(path, create: true)

    try do
      assert :missing = Redb.get(db, "docs", "")
      assert {:ok, [:missing]} = Redb.get_many(db, [{"docs", ""}])
      expected = Redb.get(db, "docs", "")
      assert :ok = Redb.write(db, [{:check, "docs", "", expected}, {:put, "docs", "", ""}])
      assert :missing = Redb.get(db, "docs", "absent")

      assert {:ok, ["", :missing, ""]} =
               Redb.get_many(db, [{"docs", ""}, {"docs", "absent"}, {"docs", ""}])

      assert {:error, :invalid_argument} = Redb.scan(db, "docs", from: "", after: "")
      assert {:error, :too_large} = Redb.put(db, "docs", "", :binary.copy("x", 1_048_577))

      assert {:error, :conflict} =
               Redb.write(db, [{:check, "docs", "", :missing}, {:delete, "docs", ""}])

      assert {:ok, ""} = Redb.get(db, "docs", "")
    after
      assert :ok = Redb.close(db)
    end

    assert :ok = Redb.close(db)
    assert {:error, :closed} = Redb.get(db, "docs", "")
  end
end
