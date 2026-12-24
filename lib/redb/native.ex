defmodule Redb.Native do
  @moduledoc false
  # A checkout must always compile the current sources. Only Hex consumers
  # have the package metadata and the two frozen release archives.
  @checkout not File.regular?("hex_metadata.config")
  @test_hooks @checkout and Mix.env() == :test
  @source_build @checkout or
                  Application.compile_env(:rustler_precompiled, [:force_build, :redb], false) or
                  Application.compile_env(:rustler_precompiled, :force_build_all, false) or
                  System.get_env("RUSTLER_PRECOMPILED_FORCE_BUILD_ALL") in ["1", "true"]

  if @source_build do
    use Rustler,
      otp_app: :redb,
      path: "native/redb_nif",
      crate: if(@test_hooks, do: "redb_nif_test", else: "redb_nif")
  else
    defmodule Bundled do
      @moduledoc false
      def missing!(name) do
        raise "Missing bundled NIF #{name}. Restore the package or build redb from source."
      end
    end

    @external_resource "checksum-Elixir.Redb.Native.exs"
    use RustlerPrecompiled,
      otp_app: :redb,
      crate: "redb_nif",
      version: "0.1.0",
      targets: ~w(aarch64-apple-darwin x86_64-unknown-linux-gnu),
      nif_versions: ["2.15"],
      base_cache_dir: Path.expand("native"),
      base_url: {Bundled, :missing!}
  end

  def open(_path, _create, _cache), do: :erlang.nif_error(:nif_not_loaded)
  def close(_handle), do: :erlang.nif_error(:nif_not_loaded)

  def get_many(_db, _pairs), do: :erlang.nif_error(:nif_not_loaded)
  defp scan_raw(_db, _table, _opts), do: :erlang.nif_error(:nif_not_loaded)
  def batch_info(_ops), do: :erlang.nif_error(:nif_not_loaded)
  def write(_db, _ops), do: :erlang.nif_error(:nif_not_loaded)

  def timed_open(_path, _create, _cache), do: :erlang.nif_error(:nif_not_loaded)
  def timed_close(_handle), do: :erlang.nif_error(:nif_not_loaded)

  def timed_get_many(_db, _pairs), do: :erlang.nif_error(:nif_not_loaded)
  defp timed_scan_raw(_db, _table, _opts), do: :erlang.nif_error(:nif_not_loaded)
  def timed_batch_info(_ops), do: :erlang.nif_error(:nif_not_loaded)
  def timed_write(_db, _ops), do: :erlang.nif_error(:nif_not_loaded)

  def scan(db, table, opts), do: decode(scan_raw(db, table, opts))

  def timed_scan(db, table, opts) do
    {page, entered, finished} = timed_scan_raw(db, table, opts)
    {decode(page), entered, finished}
  end

  defp decode({:packed, bytes, tail, more}) do
    rows = unpack(bytes, [], tail)
    cursor = if more, do: {:after, elem(List.last(rows), 0)}, else: :done
    {:ok, rows, cursor}
  end

  defp decode(reply), do: reply

  # BEAM extracts keys up to 64 B on the heap. Detach each larger value
  # on the caller's scheduler so no returned field pins the packet.
  defp unpack(<<ks, vs::16, k::binary-size(ks), v::binary-size(vs), rest::binary>>, acc, tail) do
    unpack(rest, [{k, :binary.copy(v)} | acc], tail)
  end

  defp unpack(<<>>, acc, tail), do: :lists.reverse(acc, tail)

  if @test_hooks do
    def scan_encoding(db, table, opts) do
      case scan_raw(db, table, opts) do
        {:packed, _, _, _} -> :packed
        {:ok, _, _} -> :direct
        error -> error
      end
    end

    def scan_probe(_db, _table, _opts, _mode), do: :erlang.nif_error(:nif_not_loaded)
    def fault_open(_path), do: :erlang.nif_error(:nif_not_loaded)
    def fault_arm(_control, _action), do: :erlang.nif_error(:nif_not_loaded)
    def fault_hit(_control), do: :erlang.nif_error(:nif_not_loaded)
    def resume_sync(_control), do: :erlang.nif_error(:nif_not_loaded)
    def fault_write(_db, _ops, _control, _action), do: :erlang.nif_error(:nif_not_loaded)
    def fail_write(_db, _ops), do: :erlang.nif_error(:nif_not_loaded)
    def cleanup_stats, do: :erlang.nif_error(:nif_not_loaded)
    def rust_live_bytes, do: :erlang.nif_error(:nif_not_loaded)
    def malloc_bytes, do: :erlang.nif_error(:nif_not_loaded)
    def unwind_probe(_db), do: :erlang.nif_error(:nif_not_loaded)
    def active(_handle), do: :erlang.nif_error(:nif_not_loaded)
    def probe(_handle, _ms, _mode), do: :erlang.nif_error(:nif_not_loaded)
  end
end
