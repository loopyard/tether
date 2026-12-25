defmodule Tether.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/loopyard/tether"

  def project do
    [
      app: :tether,
      version: @version,
      # What the code needs: OTP 27 (`:ssl.export_key_materials/4`, which
      # binds the handshake to its TLS session), and so Elixir 1.17, the
      # first that runs on OTP 27. CI runs the packaged examples on both runtimes.
      elixir: "~> 1.17",
      description:
        "Call, cast and watch a connection between two Elixir or Erlang applications that " <>
          "don't trust each other. It reconnects by itself and tells you whether a call ever left.",
      package: package(),
      source_url: @source_url,
      homepage_url: @source_url,
      elixirc_paths: if(Mix.env() == :test, do: ["lib", "test/support"], else: ["lib"]),
      # The laws Lean checks (laws/) are an environment of their own:
      # Lynx needs Lean to compile, and `mix test` must not.
      # `MIX_ENV=laws mix test` runs them.
      test_paths: if(Mix.env() == :laws, do: ["laws"], else: ["test"]),
      deps: deps(),
      dialyzer: [
        plt_add_apps: [:mix, :ex_unit],
        flags: [:error_handling, :unknown],
        # Inside _build (already ignored), in one directory CI can cache.
        plt_core_path: "_build/plts",
        plt_local_path: "_build/plts"
      ],
      docs: [
        main: "readme",
        source_ref: "v#{@version}",
        extras: ["README.md", "CHANGELOG.md" | Path.wildcard("docs/*.md")],
        # Only what an application calls or configures is published; every
        # other module is `@moduledoc false`.
        groups_for_modules: [
          Talking: [Tether, Tether.Handler, Tether.Stream, Tether.Stream.Error, :tether],
          Processes: [Tether.Client, Tether.Listener],
          Links: [
            Tether.Transport,
            Tether.Transport.TLS,
            Tether.Transport.TCP,
            Tether.Transport.Local,
            Tether.Transport.InMemory,
            Tether.Transport.Options
          ],
          Operations: [Tether.Authority, Tether.Telemetry]
        ],
        # Internal modules the docs name on purpose, without a page to link to.
        skip_code_autolink_to: [
          "Tether.Ahead",
          "Tether.Backoff",
          "Tether.Callback",
          "Tether.Calls",
          "Tether.Canonical",
          "Tether.Canonical.encode/1",
          "Tether.Casts",
          "Tether.Codec",
          "Tether.Frame",
          "Tether.Handshake",
          "Tether.Listener.Acceptor",
          "Tether.Listener.Admission",
          "Tether.Listener.Registrar",
          "Tether.Listener.Registry",
          "Tether.Outbox",
          "Tether.Peer",
          "Tether.Peer.Core",
          "Tether.Resume",
          "Tether.Running",
          "Tether.Stream.Keeper",
          "Tether.Stream.Keepers",
          "Tether.Streams",
          "Tether.Transport.Memory",
          "Tether.Watch"
        ]
      ]
    ]
  end

  # What Hex is given: the library and what it needs to be read, not the
  # tests, the models (formal/), the laws (laws/) or their caches.
  defp package do
    [
      licenses: ["MIT"],
      links: %{"GitHub" => @source_url, "Changelog" => "#{@source_url}/blob/main/CHANGELOG.md"},
      files: ~w(lib mix.exs README.md CHANGELOG.md LICENSE .formatter.exs)
    ]
  end

  # Run "mix help compile.app" to learn about applications.
  def application do
    [
      mod: {Tether.Application, []},
      extra_applications: [:logger, :ssl, :crypto]
    ]
  end

  # Run "mix help deps" to learn about dependencies.
  defp deps do
    [
      {:telemetry, "~> 1.2"},
      {:stream_data, "~> 1.1", only: :test},
      {:lynx, "~> 0.3.1", only: :laws},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false}
    ]
  end
end
