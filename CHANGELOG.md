# Changelog

## 0.1.0

Initial 0.x version. Review the changelog before upgrading across minor versions. The on-disk engine is redb 5.0.1.

- Open a local redb file and share one handle across Elixir processes.
- Read ordered binary keys, scan bounded pages and commit conditional batches across tables.
- Queue writes with bounded admission and observe operations through Telemetry.
- Represent absent records with `:missing` in point reads, multi-reads and conditional checks. Opening a missing file returns `{:error, :not_found}`.
- Poll or wait with a deadline using `Redb.Writer.await/2`. A timeout preserves the ticket for a later wait.
- Bundle SHA-256 checked NIFs for macOS arm64 and Linux x86_64 glibc in the Hex package. Allow explicit builds from source.
