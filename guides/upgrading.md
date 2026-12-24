# Upgrading and rolling back

Use a cold deployment for a native library change. Keep the old release, lockfile and a verified backup together. The Elixir package version, NIF build and Rust database format can change independently.

## Prepare the candidate

1. Record the running package digest, Elixir/OTP pair, architecture, libc and Rust redb version. Review the candidate's changelog and engine compatibility before opening data. Verify the package checksum against the trusted lockfile.
2. In a separate checkout, pin the intended release in `mix.exs`. For a new published version, run `mix deps.update redb` and inspect the dependency and checksum changes in `mix.lock`. Build with `MIX_ENV=prod mix compile --warnings-as-errors`. Keep this lockfile with the release. Check [target support and source builds](getting-started.md).
3. Stop incoming work, [drain, stop and close](supervision.md). Check the close result. Copy only a closed database. Retain an untouched backup outside the working directory. Opening a file can run recovery and change its contents.

## Rehearse on a copy

Under the **old** build, create this small fixture in an empty scratch directory. For a real migration, choose known records and invariants from your own application.

```elixir
{:ok, old} = Redb.open("previous.redb", create: true)
try do
  :ok = Redb.put(old, "docs", "42", "draft")
after
  :ok = Redb.close(old)
end
```

Exit the old VM. Start the **candidate** in the same scratch directory. Use a fresh destination. Leave the original closed. Opening without `create: true` ensures a missing file cannot pass as a new database.

```elixir
false = File.exists?("candidate.redb")
File.cp!("previous.redb", "candidate.redb")
{:ok, db} = Redb.open("candidate.redb")

try do
  {:ok, "draft"} = Redb.get(db, "docs", "42")
  :ok = Redb.write(db, [
    {:check, "docs", "42", "draft"},
    {:put, "docs", "42", "approved"}
  ])
after
  :ok = Redb.close(db)
end

{:ok, check} = Redb.open("candidate.redb")
try do
  {:ok, [{"42", "approved"}], :done} = Redb.scan(check, "docs")
after
  :ok = Redb.close(check)
end
```

## Cut over or roll back

Discard the probe copy. Start the candidate against a fresh copy of the final closed file. Verify expected counts, key ranges, secondary indexes and a normal application request before enabling writes. Keep only one live owner. On `:upgrade_required` or unexpected data, stop and investigate the engine-specific migration procedure.

Before accepting new writes, rollback means stopping the candidate and restarting the previous release with its original closed file or a verified restore. Never assume an older engine can open a file touched by a newer one. After new writes have been accepted, restoring a snapshot alone loses those writes. Freeze intake and reconcile the intervening changes before resuming service.
