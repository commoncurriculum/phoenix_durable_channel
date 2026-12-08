import Config

config :jepsen_server, JepsenServer.Endpoint,
  http: [ip: {0, 0, 0, 0}, port: String.to_integer(System.fetch_env!("PORT"))]

config :phoenix_durable_channel,
  stream:
    Map.fetch!(
      %{
        "mongo" => PhoenixDurableChannel.Stream.Mongo,
        "s2" => PhoenixDurableChannel.Stream.S2,
        "durable-streams" => PhoenixDurableChannel.Stream.DurableStreams
      },
      System.fetch_env!("STORE")
    )

config :jepsen_server,
  peers:
    "PEERS" |> System.fetch_env!() |> String.split(",", trim: true) |> Enum.map(&String.to_atom/1)
