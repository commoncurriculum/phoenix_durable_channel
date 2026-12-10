defmodule PhoenixDurableChannel.Channel do
  require Logger

  alias Phoenix.Socket

  @replace_timeout 5_000
  @page 500
  @protocol ["phx_read", "phx_reader"]
  @invalid {:error, %{reason: "invalid"}}

  defmacro __using__(options) do
    stream = Keyword.get(options, :stream, quote(do: PhoenixDurableChannel.Stream.configured()))

    quote do
      @before_compile PhoenixDurableChannel.Channel

      @spec durable_stream(Phoenix.Socket.t()) :: module()
      def durable_stream(_socket), do: unquote(stream)

      defoverridable durable_stream: 1

      @spec push_durable(Phoenix.Socket.t(), String.t(), map()) :: :ok
      def push_durable(socket, event, payload) when is_map(payload),
        do:
          PhoenixDurableChannel.Channel.push_durable(
            durable_stream(socket),
            socket,
            event,
            payload
          )
    end
  end

  defmacro __before_compile__(env) do
    defines_handle_in = Module.defines?(env.module, {:handle_in, 3})
    defines_handle_info = Module.defines?(env.module, {:handle_info, 2})

    app_handle_in =
      if defines_handle_in,
        do: quote(do: fn event, payload, socket -> super(event, payload, socket) end),
        else: nil

    app_handle_info =
      if defines_handle_info,
        do: quote(do: fn message, socket -> super(message, socket) end),
        else: quote(do: &PhoenixDurableChannel.Channel.unexpected_message/2)

    overridable =
      for callback <- [join: 3, handle_in: 3, handle_info: 2],
          Module.defines?(env.module, callback),
          do: callback

    quote do
      defoverridable unquote(overridable)

      def join(topic, params, socket),
        do: PhoenixDurableChannel.Channel.join(params, &super(topic, &1, socket))

      def handle_in(event, payload, socket),
        do:
          PhoenixDurableChannel.Channel.handle_in(
            __MODULE__,
            event,
            payload,
            socket,
            unquote(app_handle_in)
          )

      def handle_info(message, socket),
        do:
          PhoenixDurableChannel.Channel.handle_info(
            __MODULE__,
            message,
            socket,
            unquote(app_handle_info)
          )
    end
  end

  @doc false
  def handle_in(
        channel,
        "phx_read",
        %{"after" => last},
        %{assigns: %{phx_durable: true}} = socket,
        _app
      )
      when is_integer(last) and last >= 0,
      do: read(channel.durable_stream(socket), last, socket)

  def handle_in(channel, "phx_reader", _payload, %{assigns: %{phx_durable: true}} = socket, _app),
    do: {:reply, {:ok, issued_reader(channel.durable_stream(socket), socket)}, socket}

  def handle_in(
        channel,
        event,
        {:durable, number, payload},
        %{assigns: %{phx_durable: true}} = socket,
        app
      )
      when is_integer(number) and number > 0 do
    if number == socket.assigns.phx_next do
      case run(channel, app, event, payload, socket) do
        {:retry, reason, socket} ->
          numbered(socket, number, socket.assigns.phx_next, :retry, not_taken(reason, socket))

        answered ->
          numbered(socket, number, number + 1, :ran, took(answered))
      end
    else
      numbered(
        socket,
        number,
        socket.assigns.phx_next,
        :out_of_order,
        not_taken("out_of_order", socket)
      )
    end
  end

  def handle_in(_channel, event, _payload, socket, _app) when event in @protocol,
    do: {:reply, @invalid, socket}

  def handle_in(_channel, _event, {:durable, _number, _payload}, socket, _app),
    do: {:reply, @invalid, socket}

  def handle_in(channel, _event, _payload, _socket, nil), do: missing_handle_in(channel)

  def handle_in(_channel, event, payload, socket, app) do
    case app.(event, payload, socket) do
      {:retry, reason, socket} -> not_taken(reason, socket)
      answered -> answered
    end
  end

  defp missing_handle_in(channel),
    do: raise(UndefinedFunctionError, module: channel, function: :handle_in, arity: 3)

  defp run(channel, nil, _event, _payload, _socket), do: missing_handle_in(channel)

  defp run(_channel, app, event, payload, socket) do
    app.(event, payload, socket)
  catch
    kind, reason ->
      Logger.error(Exception.format(kind, reason, __STACKTRACE__))
      {:reply, {:error, %{reason: "crashed"}}, socket}
  end

  defp took({:reply, reply, socket}), do: {:reply, reply, next(socket)}
  defp took({:noreply, socket}), do: {:reply, :ok, next(socket)}
  defp took({:noreply, socket, timeout}), do: {:noreply, ok(socket), timeout}
  defp took({:stop, reason, socket}), do: {:stop, reason, :ok, next(socket)}
  defp took({:stop, reason, reply, socket}), do: {:stop, reason, reply, next(socket)}

  defp ok(socket) do
    Phoenix.Channel.reply(Phoenix.Channel.socket_ref(socket), :ok)
    next(socket)
  end

  defp next(socket), do: Socket.assign(socket, :phx_next, socket.assigns.phx_next + 1)

  defp not_taken(reason, socket), do: {:reply, {:error, %{phx_not_taken: reason}}, socket}

  defp numbered(socket, number, next, outcome, answered) do
    emit(:push, socket, %{number: number, next: next, outcome: outcome})
    answered
  end

  @doc false
  def handle_info(_channel, :phx_replaced, socket, _app), do: replaced(socket)

  def handle_info(
        channel,
        {:phx_durable_joined, token_held},
        %{assigns: %{phx_durable: true}} = socket,
        _app
      ),
      do: joined(channel, socket, token_held)

  def handle_info(_channel, {:phx_durable_joined, _token_held}, socket, _app),
    do: {:noreply, socket}

  def handle_info(_channel, message, socket, app), do: app.(message, socket)

  @doc false
  def join(%{"phx_durable" => true} = params, join) do
    send(self(), {:phx_durable_joined, Map.get(params, "phx_token_held") == true})

    case join.(Map.drop(params, ["phx_durable", "phx_token_held"])) do
      {:ok, socket} -> durable_join(%{}, socket)
      {:ok, reply, socket} when is_map(reply) -> durable_join(reply, socket)
      result -> result
    end
  end

  def join(params, join), do: join.(params)

  defp durable_join(reply, socket) do
    emit(:join, socket)

    {:ok, Map.put(reply, :phx_durable, true),
     Socket.assign(socket, phx_durable: true, phx_next: 1)}
  end

  defp exports?(module, function, arity),
    do: Code.ensure_loaded?(module) and function_exported?(module, function, arity)

  defp issued_reader(stream, socket, token_held \\ false) do
    reader = stream.reader(socket)

    if not token_held and exports?(stream, :read_token, 1),
      do: Map.put(reader, :token, stream.read_token(socket)),
      else: reader
  end

  defp joined(channel, socket, token_held) do
    take_over(socket)
    emit(:register, socket)

    socket = Socket.assign(socket, :phx_fence, fence())
    stream = channel.durable_stream(socket)
    reader = issued_reader(stream, socket, token_held)
    emit(:reader, socket, %{last: reader.last})

    if exports?(stream, :fence, 1),
      do: :ok = stream.fence(socket)

    Phoenix.Channel.push(socket, "phx_reader", reader)
    {:noreply, socket}
  end

  defp take_over(socket) do
    name = {__MODULE__, socket.topic}

    :global.trans({name, self()}, fn ->
      case :global.whereis_name(name) do
        :undefined -> :ok
        replaced -> replace(replaced, socket)
      end

      :yes = :global.re_register_name(name, self())
    end)
  end

  defp replace(replaced, socket) do
    monitor = Process.monitor(replaced)
    emit(:replace, socket)
    send(replaced, :phx_replaced)

    receive do
      {:DOWN, ^monitor, :process, _process, _reason} -> :ok
    after
      @replace_timeout ->
        emit(:kill, socket)
        Process.exit(replaced, :kill)

        receive do
          {:DOWN, ^monitor, :process, _process, _reason} -> :ok
        end
    end
  end

  defp fence, do: Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)

  defp replaced(socket) do
    emit(:replaced, socket)
    Phoenix.Channel.push(socket, "phx_error", %{})
    {:stop, {:shutdown, :replaced}, socket}
  end

  @doc false
  def unexpected_message(message, socket) do
    process =
      case Process.info(self(), :registered_name) do
        {:registered_name, []} -> self()
        {:registered_name, name} -> name
      end

    :error_logger.warning_msg(
      ~c"~p ~p received unexpected message in handle_info/2: ~p~n",
      [socket.channel, process, message]
    )

    {:noreply, socket}
  end

  @doc false
  def push_durable(_stream, _socket, "phx_reply", _payload),
    do: raise(ArgumentError, "push_durable/3 can't push \"phx_reply\", the event of a reply")

  def push_durable(stream, socket, event, payload) do
    number = stream.append(socket, event, payload)
    emit(:append, socket, %{number: number})
    push(socket, stream, number, event, payload)
  end

  defp push(%{assigns: %{phx_durable: true}} = socket, stream, number, event, payload) do
    case stream.delivery() do
      :channel ->
        Phoenix.Channel.push(socket, event, {:durable, number, stream.epoch(socket), payload})

      :store ->
        :ok
    end
  end

  defp push(socket, _stream, _number, event, payload),
    do: Phoenix.Channel.push(socket, event, payload)

  defp read(stream, last, socket) do
    case stream.delivery() do
      :channel ->
        %{last: latest, epoch: epoch} = stream.reader(socket)
        read_pages(stream, last, latest, epoch, socket)

      :store ->
        {:reply, @invalid, socket}
    end
  end

  defp read_pages(stream, last, latest, epoch, socket) do
    sent = min(latest, last + @page)

    for {number, event, payload} <- stream.read(socket.topic, last, @page), number <= sent do
      Phoenix.Channel.push(socket, event, {:durable, number, epoch, payload})
    end

    if sent < latest,
      do: read_pages(stream, sent, latest, epoch, socket),
      else: {:reply, {:ok, %{sent: sent, epoch: epoch}}, socket}
  end

  defp emit(event, socket, metadata \\ %{}),
    do:
      :telemetry.execute(
        [:phoenix_durable_channel, event],
        %{},
        Map.merge(%{topic: socket.topic, join_ref: socket.join_ref}, metadata)
      )
end
