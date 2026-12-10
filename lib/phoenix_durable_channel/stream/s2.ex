if Code.ensure_loaded?(S2) do
  defmodule PhoenixDurableChannel.Stream.S2 do
    @behaviour PhoenixDurableChannel.Stream

    @largest_record 1_048_576
    @envelope 65_536

    @impl PhoenixDurableChannel.Stream
    def child_spec([]),
      do:
        Supervisor.child_spec(
          {S2, Keyword.put(config(), :name, __MODULE__)},
          id: __MODULE__
        )

    @impl PhoenixDurableChannel.Stream
    def max_payload_bytes, do: @largest_record - @envelope

    @impl PhoenixDurableChannel.Stream
    def append(socket, event, payload) do
      record = %S2.V1.AppendRecord{body: Jason.encode!(%{event: event, payload: payload})}

      case S2.append(__MODULE__, socket.topic, [record], fencing(socket)) do
        {:ok, %S2.V1.AppendAck{end: %S2.V1.StreamPosition{seq_num: number}}} ->
          number

        {:error, error} ->
          raise "S2 refused an append to #{socket.topic}: #{inspect(error)}"
      end
    end

    defp fencing(%{assigns: %{phx_fence: fence}}), do: [fencing_token: fence]
    defp fencing(_socket), do: []

    @impl PhoenixDurableChannel.Stream
    def fence(socket) do
      record = %S2.V1.AppendRecord{
        headers: [%S2.V1.Header{name: "", value: "fence"}],
        body: socket.assigns.phx_fence
      }

      case S2.append(__MODULE__, socket.topic, [record]) do
        {:ok, %S2.V1.AppendAck{}} -> :ok
        {:error, error} -> raise "S2 refused the fence of #{socket.topic}: #{inspect(error)}"
      end
    end

    @impl PhoenixDurableChannel.Stream
    def delivery, do: :store

    @impl PhoenixDurableChannel.Stream
    def reader(socket) do
      %{
        type: "s2",
        endpoint: config()[:basin_endpoint],
        basin: config()[:basin],
        stream: socket.topic,
        last: last(socket.topic)
      }
    end

    @impl PhoenixDurableChannel.Stream
    def read_token(socket), do: read_token(config()[:account_endpoint], socket.topic)

    defp read_token(nil, _stream), do: nil

    defp read_token(account_endpoint, stream) do
      client = S2.Client.new(S2.Config.new(base_url: account_endpoint, token: config()[:token]))

      info = %S2.AccessTokenInfo{
        id: "#{stream}/#{System.unique_integer([:positive])}-#{System.system_time(:millisecond)}",
        expires_at: DateTime.add(DateTime.utc_now(), 1, :day),
        scope: %S2.AccessTokenScope{
          basins: %{exact: config()[:basin]},
          streams: %{exact: stream},
          ops: ["read"]
        }
      }

      case S2.AccessTokens.issue_access_token(info, server: client) do
        {:ok, %S2.IssueAccessTokenResponse{access_token: token}} -> token
        {:error, error} -> raise "S2 refused a read token for #{stream}: #{inspect(error)}"
      end
    end

    @doc false
    def last(stream) do
      case S2.check_tail(__MODULE__, stream) do
        {:ok, %S2.V1.StreamPosition{seq_num: last}} -> last
        {:error, error} -> raise "S2 refused the tail of #{stream}: #{inspect(error)}"
      end
    end

    @impl PhoenixDurableChannel.Stream
    def read(topic, number, limit) do
      case S2.read(__MODULE__, topic, seq_num: number, count: limit, clamp: true) do
        {:ok, %S2.V1.ReadBatch{records: []}} ->
          []

        {:ok, %S2.V1.ReadBatch{records: records}} ->
          messages =
            for %{headers: []} = record <- records do
              %{"event" => event, "payload" => payload} = Jason.decode!(record.body)
              {record.seq_num + 1, event, payload}
            end

          missing = limit - length(messages)

          if missing > 0,
            do: messages ++ read(topic, List.last(records).seq_num + 1, missing),
            else: messages

        {:error, %S2.Error{status: 416}} ->
          []

        {:error, error} ->
          raise "S2 refused a read of #{topic}: #{inspect(error)}"
      end
    end

    @doc false
    def config, do: Application.fetch_env!(:phoenix_durable_channel, __MODULE__)
  end
end
