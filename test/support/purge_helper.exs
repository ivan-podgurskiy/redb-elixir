# Executed in a disposable VM by RedbTest.
[path] = System.argv()
parent = self()

owner =
  spawn(fn ->
    {:ok, db} = Redb.open(path, create: true, cache_bytes: 4_194_304)
    send(parent, :ready)

    receive do
      :abandon -> :ok
      :retain -> send(parent, db)
    end
  end)

receive do
  :ready -> IO.puts("ready")
end

"purge\n" = IO.gets("")
true = :code.delete(Redb.Native)
:code.purge(Redb.Native)
false = :code.is_loaded(Redb.Native)
send(owner, :abandon)
IO.puts("purged")
"stop\n" = IO.gets("")
