if Code.ensure_loaded?(Req) do
  defmodule PhoenixDurableChannel.Stream.DurableStreams do
    @behaviour PhoenixDurableChannel.Stream
    use GenServer

    @table __MODULE__
    @largest_tested 1_048_576
    @envelope 65_536

    def start_link([]), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)

    @impl GenServer
    def init([]) do
      :ets.new(@table, [:named_table, :public, write_concurrency: true])

      {:ok,
       %{
         channels: %{},
         topics: %{},
         keep_offsets_for:
           config()
           |> Keyword.validate!([
             :url,
             :reader_url,
             :project,
             :signing_secret,
             keep_offsets_for: :timer.minutes(5)
           ])
           |> Keyword.fetch!(:keep_offsets_for)
       }}
    end

    @impl GenServer
    def handle_cast({:watch, topic, channel}, state) do
      if Map.has_key?(state.channels, channel) do
        {:noreply, state}
      else
        Process.monitor(channel)

        watched =
          case state.topics do
            %{^topic => {:watched, count}} -> {:watched, count + 1}
            _unwatched_or_forgetting -> {:watched, 1}
          end

        {:noreply,
         %{
           state
           | channels: Map.put(state.channels, channel, topic),
             topics: Map.put(state.topics, topic, watched)
         }}
      end
    end

    @impl GenServer
    def handle_info({:DOWN, _reference, :process, channel, _reason}, state) do
      {topic, channels} = Map.pop!(state.channels, channel)
      state = %{state | channels: channels}

      case Map.fetch!(state.topics, topic) do
        {:watched, 1} ->
          reference = make_ref()
          Process.send_after(self(), {:forget, topic, reference}, state.keep_offsets_for)
          {:noreply, %{state | topics: Map.put(state.topics, topic, {:forgetting, reference})}}

        {:watched, count} ->
          {:noreply, %{state | topics: Map.put(state.topics, topic, {:watched, count - 1})}}
      end
    end

    def handle_info({:forget, topic, reference}, state) do
      case state.topics do
        %{^topic => {:forgetting, ^reference}} ->
          :ets.delete(@table, topic)
          {:noreply, %{state | topics: Map.delete(state.topics, topic)}}

        _watched_again ->
          {:noreply, state}
      end
    end

    @impl PhoenixDurableChannel.Stream
    def max_payload_bytes, do: @largest_tested - @envelope

    @impl PhoenixDurableChannel.Stream
    def append(socket, event, payload, received) do
      topic = socket.topic
      kept = kept(topic) || refresh(topic)
      number = kept.given + 1

      case post(topic, number, event, payload, received) do
        :taken ->
          refresh(topic)
          append(socket, event, payload, received)

        :posted ->
          :ets.insert(@table, {topic, %{kept | given: number}})
          number
      end
    end

    @impl PhoenixDurableChannel.Stream
    def count(socket, last, received) do
      topic = socket.topic

      case post(topic, last + 1, "phx_reply", %{received: received}, received) do
        :taken ->
          refresh(topic)
          :moved

        :posted ->
          kept = kept(topic)
          :ets.insert(@table, {topic, %{kept | given: max(kept.given, last + 1)}})
          last + 1
      end
    end

    defp post(topic, number, event, payload, received) do
      response =
        Req.post!(url(topic),
          json: %{number: number, event: event, payload: payload, received: received},
          headers: [
            authorization: "Bearer " <> token("write", topic),
            stream_seq: String.pad_leading(Integer.to_string(number), 20, "0")
          ]
        )

      case response.status do
        status when status in 200..299 -> :posted
        409 -> :taken
        status -> raise "Durable Streams refused an append to #{topic}: HTTP #{status}"
      end
    end

    defp kept(topic) do
      case :ets.lookup(@table, topic) do
        [{^topic, kept}] -> kept
        [] -> nil
      end
    end

    defp refresh(topic) do
      known =
        case kept(topic) do
          nil ->
            response =
              Req.put!(url(topic),
                headers: [
                  authorization: "Bearer " <> token("write", topic),
                  content_type: "application/json"
                ]
              )

            if response.status not in 200..299,
              do: raise("Durable Streams refused to create #{topic}: HTTP #{response.status}")

            %{given: 0, offset: "-1", last: 0, received: 0}

          kept ->
            kept
        end

      kept = read_to_end(topic, known)
      :ets.insert(@table, {topic, kept})
      kept
    end

    defp read_to_end(topic, kept) do
      read =
        topic
        |> pages(kept.offset)
        |> Enum.reduce(kept, fn {messages, next}, kept ->
          messages
          |> Enum.filter(fn message -> message["number"] > kept.last end)
          |> Enum.reduce(%{kept | offset: next}, fn message, kept ->
            %{kept | last: message["number"], received: message["received"] || kept.received}
          end)
        end)

      case read do
        %{offset: "-1"} -> raise "Durable Streams has no stream #{topic}"
        read -> %{read | given: read.last}
      end
    end

    @impl PhoenixDurableChannel.Stream
    def read(topic, number, limit) do
      topic
      |> pages("-1")
      |> Stream.flat_map(fn {messages, _next} -> messages end)
      |> Stream.drop_while(fn message -> message["number"] <= number end)
      |> Enum.take(limit)
      |> Enum.map(fn message -> {message["number"], message["event"], message["payload"]} end)
    end

    defp pages(topic, offset) do
      Stream.unfold(offset, fn
        :up_to_date ->
          nil

        offset ->
          response = get(topic, offset)

          case response.status do
            status when status in 200..299 ->
              next = hd(Req.Response.get_header(response, "stream-next-offset"))

              up_to_date =
                Req.Response.get_header(response, "stream-up-to-date") == ["true"]

              {{Jason.decode!(response.body), next}, if(up_to_date, do: :up_to_date, else: next)}

            404 when offset == "-1" ->
              nil

            status ->
              raise "Durable Streams refused a read of #{topic}: HTTP #{status}"
          end
      end)
    end

    defp get(topic, offset),
      do:
        Req.get!(url(topic),
          params: [offset: offset],
          headers: [authorization: "Bearer " <> token("read", topic)],
          decode_body: false
        )

    @impl PhoenixDurableChannel.Stream
    def received(socket) do
      GenServer.cast(__MODULE__, {:watch, socket.topic, self()})
      refresh(socket.topic).received
    end

    @impl PhoenixDurableChannel.Stream
    def delivery, do: :store

    @impl PhoenixDurableChannel.Stream
    def reader(socket) do
      GenServer.cast(__MODULE__, {:watch, socket.topic, self()})
      config = config()
      path = "/v1/stream/#{config[:project]}/#{URI.encode_www_form(socket.topic)}"
      kept = refresh(socket.topic)

      %{
        type: "durable-streams",
        url: Keyword.get(config, :reader_url, config[:url]) <> path,
        last: kept.last,
        offset: kept.offset
      }
    end

    @impl PhoenixDurableChannel.Stream
    def read_token(socket), do: token("read", socket.topic)

    @doc false
    def token(scope, topic, seconds \\ 86_400) do
      config = config()
      header = Base.url_encode64(Jason.encode!(%{alg: "HS256", typ: "JWT"}), padding: false)

      claims =
        %{
          sub: config[:project],
          scope: scope,
          stream_id: topic,
          exp: System.os_time(:second) + seconds
        }
        |> Jason.encode!()
        |> Base.url_encode64(padding: false)

      signature =
        :hmac
        |> :crypto.mac(:sha256, config[:signing_secret], header <> "." <> claims)
        |> Base.url_encode64(padding: false)

      header <> "." <> claims <> "." <> signature
    end

    defp url(topic),
      do: config()[:url] <> "/v1/stream/#{config()[:project]}/#{URI.encode_www_form(topic)}"

    defp config, do: Application.fetch_env!(:phoenix_durable_channel, __MODULE__)
  end
end
