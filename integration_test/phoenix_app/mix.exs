defmodule TestServer.MixProject do
  use Mix.Project

  def project do
    [app: :test_server, version: "0.1.0", elixir: "~> 1.17", start_permanent: true, deps: deps()]
  end

  def application do
    [mod: {TestServer.Application, []}, extra_applications: [:logger]]
  end

  defp deps do
    [
      {:phoenix, "1.8.16"},
      {:phoenix_pubsub, "~> 2.4"},
      {:plug_cowboy, "2.7.5"},
      {:cowboy, "2.10.0", override: true},
      {:websock_adapter, "0.5.9"},
      {:jason, "~> 1.4"},
      {:phoenix_durable_channel, path: "../.."},
      {:req, "~> 0.5"},
      {:mongodb_driver, "~> 1.5"},
      {:mongodb_ecto,
       github: "elixir-mongo/mongodb_ecto", ref: "a702669f0d154f4cf996f0d2d9403aecac2c6b55"},
      {:s2_client,
       git: "https://github.com/commoncurriculum/s2-elixir-client.git",
       ref: "4bb78776df63f15fe59367d3c2eb12b62ce4dce1"}
    ]
  end
end
