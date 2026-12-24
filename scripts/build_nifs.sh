#!/usr/bin/env bash
# Run at the repository root on Apple Silicon with Docker and a warm Cargo cache.
set -euo pipefail
mkdir -p tmp/nif-build/{vendorroot/.cargo,linux}
cargo vendor --locked --offline --manifest-path native/redb_nif/Cargo.toml tmp/nif-build/vendorroot/vendor > tmp/nif-build/vendorroot/.cargo/config.toml
export RUSTFLAGS="--remap-path-prefix=$HOME=/build"
cargo rustc --manifest-path native/redb_nif/Cargo.toml --locked --offline --release --target aarch64-apple-darwin --target-dir tmp/nif-build/mac -p redb_nif -- -C link-arg=-Wl,-install_name,@rpath/libredb_nif.dylib -C strip=symbols
lib=tmp/nif-build/mac/aarch64-apple-darwin/release/libredb_nif.dylib
file "$lib"
nm -gU "$lib" | grep nif_init
otool -D "$lib"
codesign -v "$lib"
if strings "$lib" | grep -F "$HOME"; then exit 1; fi
docker run --rm --platform linux/amd64 --network none \
  -v "$PWD/native/redb_nif:/source:ro" -v "$PWD/tmp/nif-build/vendorroot/vendor:/vendor:ro" \
  -v "$PWD/tmp/nif-build/linux:/out" rust:1.96.1-bookworm sh -ec '
    mkdir -p /work/.cargo; cd /work
    cp -R /source/Cargo.toml /source/Cargo.lock /source/src /source/test .
    printf "[source.crates-io]\\nreplace-with = \"vendor\"\\n[source.vendor]\\ndirectory = \"/vendor\"\\n" > .cargo/config.toml
    rustc -Vv; ldd --version | head -1
    cargo build --release --locked --offline --target x86_64-unknown-linux-gnu -p redb_nif
    so=target/x86_64-unknown-linux-gnu/release/libredb_nif.so
    readelf -h "$so" | grep Machine
    readelf -Ws "$so" | grep " nif_init$"
    readelf --version-info "$so" | grep -oE "GLIBC_[.0-9]+" | sort -Vu | tail -1
    cp "$so" /out/
'
python3 scripts/package_nifs.py "$lib" tmp/nif-build/linux/libredb_nif.so
