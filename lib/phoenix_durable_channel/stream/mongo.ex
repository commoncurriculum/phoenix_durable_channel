if Code.ensure_loaded?(Mongo) do
  defmodule PhoenixDurableChannel.Stream.Mongo do
    @behaviour PhoenixDurableChannel.Stream
    @behaviour PhoenixDurableChannel.Stream.ThroughChannel

    @epoch "mongo"
    @largest_document 16_777_216
    @envelope 65_536

    @impl PhoenixDurableChannel.Stream
    def child_spec([]),
      do: %{id: __MODULE__, start: {__MODULE__, :start_link, []}, type: :supervisor}

    @doc false
    def start_link do
      started =
        case connection() do
          {:repo, _repo} ->
            []

          {:url, url} ->
            options = Keyword.drop(config(), [:url, :messages, :name])
            [{Mongo, [name: __MODULE__, url: url] ++ options}]
        end

      Supervisor.start_link(
        started ++ [%{id: :indexes, start: {__MODULE__, :create_indexes, []}}],
        strategy: :rest_for_one
      )
    end

    @doc false
    def create_indexes do
      indexes = [[key: [topic: 1, number: 1], name: "topic_number", unique: true]]

      case Mongo.create_indexes(topology(), collection(), indexes) do
        :ok -> :ignore
        {:error, error} -> {:error, error}
      end
    end

    @impl PhoenixDurableChannel.Stream
    def max_payload_bytes, do: @largest_document - @envelope

    @impl PhoenixDurableChannel.Stream
    def fence(socket) do
      token = %{fence: socket.assigns.phx_fence}

      written =
        case tail(socket.topic) do
          {number, :fence, _latest} -> fill(socket.topic, number, %{}, token, "the fence of")
          {number, :message, _latest} -> insert(socket.topic, number + 1, token, "the fence of")
        end

      if written == :taken, do: fence(socket), else: :ok
    end

    @impl PhoenixDurableChannel.Stream
    def append(socket, event, payload) do
      {number, kind, latest} = tail(socket.topic)
      held!(socket, latest)
      message = %{event: event, payload: Jason.encode!(payload), fence: latest}

      written =
        case kind do
          :fence -> fill(socket.topic, number, %{fence: latest}, message, "an append to")
          :message -> insert(socket.topic, number + 1, message, "an append to")
        end

      case written do
        {:ok, number} -> number
        :taken -> append(socket, event, payload)
      end
    end

    defp held!(%{assigns: %{phx_fence: fence}} = socket, latest) when fence != latest,
      do: raise("Mongo refused an append to #{socket.topic}: a later join replaced this channel")

    defp held!(_socket, _latest), do: :ok

    defp fill(topic, number, match, fields, what) do
      filter = Map.merge(match, %{topic: topic, number: number, event: %{"$exists" => false}})

      case Mongo.update_one(topology(), collection(), filter, %{"$set" => fields}) do
        {:ok, %Mongo.UpdateResult{matched_count: 1}} ->
          {:ok, number}

        {:ok, %Mongo.UpdateResult{matched_count: 0}} ->
          :taken

        {:error, error} ->
          raise "Mongo refused #{what} #{topic}: #{Exception.message(error)}"
      end
    end

    defp tail(topic) do
      case Mongo.find_one(topology(), collection(), %{topic: topic},
             sort: [number: -1],
             projection: %{number: 1, event: 1, fence: 1}
           ) do
        %{"number" => number, "event" => _event} = tail -> {number, :message, tail["fence"]}
        %{"number" => number, "fence" => latest} -> {number, :fence, latest}
        nil -> {0, :message, nil}
      end
    end

    defp insert(topic, number, fields, what) do
      case Mongo.insert_one(
             topology(),
             collection(),
             Map.merge(fields, %{topic: topic, number: number})
           ) do
        {:ok, _result} ->
          {:ok, number}

        {:error, %Mongo.WriteError{write_errors: [%{"code" => 11_000}]}} ->
          :taken

        {:error, %Mongo.Error{code: 11_000}} ->
          :taken

        {:error, error} ->
          raise "Mongo refused #{what} #{topic}: #{Exception.message(error)}"
      end
    end

    @impl PhoenixDurableChannel.Stream
    def read(topic, number, limit) do
      topology()
      |> Mongo.find(
        collection(),
        %{topic: topic, number: %{"$gt" => number}, event: %{"$exists" => true}},
        sort: [number: 1],
        limit: limit
      )
      |> Enum.map(fn document ->
        {document["number"], document["event"], Jason.decode!(document["payload"])}
      end)
    end

    @impl PhoenixDurableChannel.Stream.ThroughChannel
    def epoch(_socket), do: @epoch

    @impl PhoenixDurableChannel.Stream
    def delivery, do: :channel

    @impl PhoenixDurableChannel.Stream
    def reader(socket), do: %{type: "phoenix", last: last(socket.topic), epoch: @epoch}

    defp last(topic) do
      case Mongo.find_one(topology(), collection(), %{topic: topic, event: %{"$exists" => true}},
             sort: [number: -1],
             projection: %{number: 1}
           ) do
        %{"number" => number} -> number
        nil -> 0
      end
    end

    defp topology do
      case connection() do
        {:repo, repo} -> Ecto.Adapter.lookup_meta(repo.get_dynamic_repo()).pid
        {:url, _url} -> __MODULE__
      end
    end

    defp connection do
      case Keyword.take(config(), [:repo, :url]) do
        [repo: repo] -> {:repo, repo}
        [url: url] -> {:url, url}
        _neither_or_both -> raise ArgumentError, "give the Mongo store either a repo or a url"
      end
    end

    defp collection, do: config()[:messages]

    defp config, do: Application.fetch_env!(:phoenix_durable_channel, __MODULE__)
  end
end
