defmodule Redb.MixProject do
  use Mix.Project

  def application do
    extras = if Mix.env() == :test, do: [:runtime_tools], else: []
    [mod: {Redb.Application, []}, extra_applications: extras]
  end

  def project do
    [
      app: :redb,
      version: "0.1.0",
      elixir: "~> 1.18",
      description: "Embedded transactional key-value storage for Elixir using redb.",
      package: package(),
      docs: [
        main: "getting-started",
        extras:
          ~w(guides/getting-started.md guides/supervision.md guides/errors.md guides/upgrading.md)
      ],
      deps: [
        {:ex_doc, "0.40.5", only: :dev, runtime: false},
        {:rustler, "0.38.0", runtime: false},
        {:rustler_precompiled, "0.10.1", runtime: false},
        {:telemetry, ">= 1.4.3 and < 2.0.0"}
      ]
    ]
  end

  defp package do
    [
      licenses: ["MIT"],
      links: %{"Storage engine" => "https://crates.io/crates/redb"},
      build_tools: ["mix"],
      # Cargo resolves all workspace members even when Rustler builds only redb_nif.
      files: ~w(
        mix.exs README.md LICENSE THIRD_PARTY.md CHANGELOG.md examples/catalog.exs
        lib/**/*.ex
        checksum-Elixir.Redb.Native.exs native/precompiled_nifs/libredb_nif-v0.1.0-nif-2.15-*.so.tar.gz
        native/redb_nif/Cargo.toml native/redb_nif/Cargo.lock
        native/redb_nif/test/Cargo.toml
        native/redb_nif/src/lib.rs native/redb_nif/src/cleanup.rs
        native/redb_nif/src/data.rs native/redb_nif/src/data/scan.rs
        native/redb_nif/src/timing.rs
      )
    ]
  end
end
