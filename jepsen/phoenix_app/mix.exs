defmodule JepsenServer.MixProject do
  use Mix.Project

  def project do
    [app: :jepsen_server, version: "0.1.0", elixir: "~> 1.17", deps: deps()]
  end

  def application do
    [mod: {JepsenServer.Application, []}, extra_applications: [:logger]]
  end

  defp deps do
    [
      {:phoenix, "1.8.16"},
      {:phoenix_pubsub, "~> 2.4"},
      {:plug_cowboy, "2.7.5"},
      {:cowboy, "2.10.0", override: true},
      {:websock_adapter, "0.5.9"},
      {:jason, "~> 1.4"},
      {:mongodb_driver, "~> 1.5"},
      {:req, "~> 0.5"},
      {:phoenix_durable_channel, path: "../.."},
      {:s2_client,
       git: "https://github.com/commoncurriculum/s2-elixir-client.git",
       ref: "4bb78776df63f15fe59367d3c2eb12b62ce4dce1"}
    ]
  end
end
