"""Install this checkout's Hex archive through a disposable, signed loopback registry."""
import argparse
import hashlib
import io
import os
import platform
import shutil
import subprocess
import tarfile
import tempfile
import threading
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from package_nifs import DIRECTORY, MANIFEST, TARGETS, VERSION, basename, checksum_map, validate

ROOT = Path(__file__).resolve().parents[1]
FILES = set("""
mix.exs README.md CHANGELOG.md LICENSE examples/catalog.exs THIRD_PARTY.md
native/redb_nif/Cargo.toml native/redb_nif/Cargo.lock native/redb_nif/test/Cargo.toml
native/redb_nif/src/lib.rs native/redb_nif/src/data.rs native/redb_nif/src/data/scan.rs
native/redb_nif/src/cleanup.rs native/redb_nif/src/timing.rs
""".split()) | {str(p.relative_to(ROOT)) for p in (ROOT / "lib").rglob("*.ex")}

FILES.add(str(MANIFEST))
FILES.update(str(DIRECTORY / (basename(target) + ".tar.gz")) for target in TARGETS)


def libraries():
    archives, binaries = {}, {}
    for target in TARGETS:
        name = basename(target)
        path = ROOT / DIRECTORY / (name + ".tar.gz")
        archives[path.name] = path.read_bytes()
        with tarfile.open(path, "r:gz") as archive:
            binaries[target] = members(archive, {name})[name]
        validate(binaries[target], target)
    if checksum_map(archives) != (ROOT / MANIFEST).read_bytes():
        raise ValueError("NIF checksums differ from the package manifest")
    return binaries


def members(archive, expected):
    entries = archive.getmembers()
    names = {m.name for m in entries}
    if len(entries) != len(names) or names != expected or any(not m.isfile() for m in entries):
        raise ValueError(f"unexpected archive structure, differing files {names ^ expected}")
    return {m.name: archive.extractfile(m).read() for m in entries}


def inspect_package(path):
    with tarfile.open(path, "r:") as archive:
        outer = members(archive, {"VERSION", "CHECKSUM", "metadata.config", "contents.tar.gz"})
    payload = outer["contents.tar.gz"]
    digest = hashlib.sha256(outer["VERSION"] + outer["metadata.config"] + payload)
    if outer["VERSION"] != b"3" or digest.hexdigest().upper().encode() != outer["CHECKSUM"]:
        raise ValueError("unexpected Hex format or checksum mismatch")
    with tarfile.open(fileobj=io.BytesIO(payload), mode="r:gz") as archive:
        for name, content in members(archive, FILES).items():
            if content != (ROOT / name).read_bytes():
                raise ValueError(f"stale file {name}")
    print(f"Verified {len(FILES)} package files and the Hex checksum", flush=True)


CHECK = """
version = System.fetch_env!("PACKAGE_VERSION")
checksum = System.fetch_env!("PACKAGE_SHA256")
{:hex, :redb, ^version, _, [:mix], _, "test_registry", ^checksum} = Mix.Dep.Lock.read()[:redb]
{:ok, terms} = :file.consult(~c"deps/redb/hex_metadata.config")
meta = Map.new(terms)
%{"name" => "redb", "app" => "redb", "version" => ^version, "licenses" => ["MIT"],
  "build_tools" => ["mix"], "elixir" => "~> 1.18"} = meta
true = Enum.sort(meta["files"]) == String.split(System.fetch_env!("PACKAGE_FILES"))
true = Map.new(meta["links"]) == %{"Storage engine" => "https://crates.io/crates/redb"}
deps = Map.new(meta["requirements"], fn requirement ->
  %{"name" => name, "requirement" => constraint, "optional" => false} = Map.new(requirement)
  {name, constraint}
end)
true = deps == %{"rustler" => "0.38.0", "rustler_precompiled" => "0.10.1", "telemetry" => ">= 1.4.3 and < 2.0.0"}
^version = to_string(Application.spec(:redb, :vsn))
true = :telemetry in Application.spec(:redb, :applications)
false = :rustler in Application.spec(:redb, :applications)
false = :rustler_precompiled in Application.spec(:redb, :applications)
Code.ensure_loaded!(Redb.Native)
precompiled = System.fetch_env!("CHECK_MODE") == "precompiled"
^precompiled = function_exported?(Redb.Native, :load_rustler_precompiled, 0)
if precompiled do
  nil = System.find_executable("cargo")
  nil = System.find_executable("rustc")
end
for {name, _} <- Redb.Native.__info__(:functions) do
  false = name in [:fault_open, :fault_arm, :fault_hit, :fault_write, :resume_sync,
                    :probe, :scan_probe, :scan_encoding, :unwind_probe, :fail_write,
                    :cleanup_stats, :malloc_bytes, :rust_live_bytes, :active]
end
{:ok, _} = Code.eval_file("deps/redb/examples/catalog.exs")
{:ok, db} = Redb.open("registration.redb", create: true)
{:ok, writer} = Redb.Writer.start_link(db: db, flush_interval: 60_000)
:missing = Redb.get(db, "docs", "new")
{:ok, [:missing]} = Redb.get_many(db, [{"docs", "new"}])
{:ok, ticket} = Redb.Writer.submit(writer, [{:check, "docs", "new", :missing}, {:put, "docs", "new", ""}])
{:error, :timeout} = Redb.Writer.await(ticket, 0)
:ok = Redb.Writer.flush(writer)
:ok = Redb.Writer.await(ticket, 1000)
{:error, :invalid_argument} = Redb.Writer.await(ticket, 0)
{:ok, ""} = Redb.get(db, "docs", "new")
{:error, {:already_registered, ^writer}} = Redb.Writer.start_link(db: db)
:ok = Redb.Writer.stop(writer)
:ok = Redb.close(db)
IO.puts("Verified Mix lock, metadata, production NIF and catalog example")
"""


def check(path, work, mode, guides=None):
    binaries = libraries()
    arch = (platform.system(), platform.machine())
    target = {("Darwin", "arm64"): TARGETS[0], ("Linux", "x86_64"): TARGETS[1]}[arch]
    if mode != "source" and any(shutil.which(t) for t in ("cargo", "rustc")):
        raise ValueError("run without cargo or rustc on PATH for this check")
    inspect_package(path)
    if not path.name.startswith("redb-") or path.suffix != ".tar":
        raise ValueError("expected redb-VERSION.tar")
    version = path.stem.removeprefix("redb-")
    if version != VERSION:
        raise ValueError("Hex and NIF versions differ")
    public = work / "public"
    tarballs = public / "tarballs"
    tarballs.mkdir(parents=True)
    package = tarballs / f"redb-{version}.tar"
    shutil.copyfile(path, package)
    client = work / "client"
    client.mkdir()
    shutil.copyfile(ROOT / ".tool-versions", client / ".tool-versions")
    (client / "mix.exs").write_text("""defmodule Consumer.MixProject do
  use Mix.Project
  def project do
    [app: :consumer, version: "0.1.0", deps: [{:redb, System.fetch_env!("PACKAGE_VERSION"), repo: "test_registry"}]]
  end
end
""")
    if mode == "source":
        (client / "config").mkdir()
        (client / "config/config.exs").write_text(
            "import Config\nconfig :rustler_precompiled, :force_build, redb: true\n")
    env = {k: v for k, v in os.environ.items() if not k.startswith(("HEX_", "RUSTLER_PRECOMPILED_"))}
    for key in ("MIX_BUILD_PATH", "MIX_BUILD_ROOT", "MIX_DEPS_PATH", "MIX_LOCKFILE",
                "MIX_EXS", "ERL_LIBS", "CARGO_TARGET_DIR"):
        env.pop(key, None)
    env.update(CHECK_MODE=mode, RUSTLER_PRECOMPILED_GLOBAL_CACHE_PATH=str(work / "cache"),
               HEX_HOME=str(work / "hex"), MIX_ENV="prod", NO_PROXY="127.0.0.1",
               no_proxy="127.0.0.1", PACKAGE_VERSION=version,
               PACKAGE_FILES=" ".join(sorted(FILES)),
               PACKAGE_SHA256=hashlib.sha256(package.read_bytes()).hexdigest())

    def mix(*args):
        subprocess.run(["mix", *args], cwd=client, env=env, check=True)

    key = work / "signing.pem"
    subprocess.run(["openssl", "genrsa", "-out", key, "2048"], check=True)
    mix("hex.registry", "build", public, "--name", "test_registry", "--private-key", key)
    key.unlink()
    handler = partial(SimpleHTTPRequestHandler, directory=str(public))
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            url = f"http://127.0.0.1:{server.server_port}"
            mix("hex.repo", "add", "test_registry", url, "--public-key", public / "public_key")
            mix("deps.get")
        finally:
            server.shutdown()
    cached = work / "hex/packages/test_registry" / package.name
    if cached.read_bytes() != package.read_bytes():
        raise ValueError("downloaded Hex package differs from input")
    dep = client / "deps/redb"
    if mode in ("corrupt", "missing"):
        # Only damage the temporary extracted copy. The outer Hex checks passed.
        archive = dep / DIRECTORY / (basename(target) + ".tar.gz")
        if mode == "missing":
            archive.unlink()
            expected = "Missing bundled NIF"
        else:
            with archive.open("ab") as out:
                out.write(b"changed")
            expected = "checksum of files does not match"
        result = subprocess.run(["mix", "compile"], cwd=client, env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        if not result.returncode or expected not in result.stdout:
            raise RuntimeError(result.stdout)
        print(f"{target}: {mode} archive rejected")
        return
    mix("compile", "--warnings-as-errors")
    native = client / "_build/prod/lib/redb/priv/native"
    if mode == "precompiled":
        if (native / basename(target)).read_bytes() != binaries[target] or (dep / "native/redb_nif/target").exists():
            raise ValueError("did not install the expected precompiled NIF")
    elif not (native / "redb_nif.so").is_file() or not (dep / "native/redb_nif/target").is_dir():
        raise ValueError("missing source build output")
    print(f"{target}: {mode} installation verified")
    lock = Path("native/redb_nif/Cargo.lock")
    if (client / "deps/redb" / lock).read_bytes() != (ROOT / lock).read_bytes():
        raise ValueError("Cargo rewrote the packaged lockfile")
    mix("run", "--no-compile", "-e", CHECK)
    mix("run", "--no-compile", ROOT / "scripts/scan_verify.exs",
        client.resolve() / "_build/prod/lib/redb", work / "scan.redb")
    if guides:
        mix("run", "--no-compile", ROOT / "scripts/check_guides.exs", "candidate", guides)
    print(f"SHA256 {env['PACKAGE_SHA256']}  {package.name}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--mode", choices=["precompiled", "source", "corrupt", "missing"], default="precompiled")
    parser.add_argument("--guides", type=Path, help="scratch directory containing the upgrade fixture")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="redb-hex-") as directory:
        check(args.archive.resolve(), Path(directory), args.mode, args.guides.resolve() if args.guides else None)
