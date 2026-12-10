defmodule PhoenixDurableChannel.ChannelTest do
  use ExUnit.Case, async: true

  @moduletag :capture_log
  @endpoint PhoenixDurableChannel.Test.Endpoint

  import ExUnit.CaptureLog
  import Phoenix.ChannelTest
  import PhoenixDurableChannel.Test

  alias PhoenixDurableChannel.Test.ClientChannel

  setup do
    topic = topic()
    %{socket: durable_join(topic), topic: topic}
  end

  test "a numbered push is answered with a plain reply the stream doesn't keep", %{socket: socket} do
    ref = push(socket, "run", {:durable, 1, %{"n" => 1}})
    assert_receive {:ran, %{"n" => 1}}
    assert_reply(ref, :ok, %{"n" => 1})
    refute_push("phx_reply", _payload)

    send(socket.channel_pid, {:publish, "news", %{n: 1}})
    assert_push("news", {:durable, 1, _epoch, %{n: 1}})
  end

  test "pushes run in number order, and one out of order is not taken", %{socket: socket} do
    ref = push(socket, "run", {:durable, 2, %{"n" => 2}})
    assert_reply(ref, :error, %{phx_not_taken: "out_of_order"})
    refute_received {:ran, _payload}

    for n <- 1..2 do
      ref = push(socket, "run", {:durable, n, %{"n" => n}})
      assert_reply(ref, :ok, %{"n" => ^n})
    end

    ref = push(socket, "run", {:durable, 2, %{"n" => 2}})
    assert_reply(ref, :error, %{phx_not_taken: "out_of_order"})
  end

  test "a push the handler can't take now doesn't use up its number", %{socket: socket} do
    ref = push(socket, "retry", {:durable, 1, %{}})
    assert_reply(ref, :error, %{phx_not_taken: :busy})

    ref = push(socket, "run", {:durable, 2, %{}})
    assert_reply(ref, :error, %{phx_not_taken: "out_of_order"})

    ref = push(socket, "run", {:durable, 1, %{}})
    assert_reply(ref, :ok, %{})
  end

  test "a rejoin numbers from 1 again", %{socket: first, topic: topic} do
    Process.flag(:trap_exit, true)
    ref = push(first, "run", {:durable, 1, %{}})
    assert_reply(ref, :ok, %{})

    socket = durable_join(topic)
    ref = push(socket, "run", {:durable, 1, %{}})
    assert_reply(ref, :ok, %{})
  end

  test "a push numbered with anything but a positive integer is invalid", %{socket: socket} do
    for number <- [0, -1, "1", 1.0, nil] do
      ref = push(socket, "run", {:durable, number, %{}})
      assert_reply(ref, :error, %{reason: "invalid"})
    end

    refute_received {:ran, _payload}
  end

  test "a handler that raises on a numbered push is answered crashed and the channel stays up",
       %{socket: socket} do
    log =
      capture_log(fn ->
        ref = push(socket, "crash", {:durable, 1, %{}})
        assert_reply(ref, :error, %{reason: "crashed"})
      end)

    assert log =~ "crash requested by the test"
    assert Process.alive?(socket.channel_pid)
    ref = push(socket, "run", {:durable, 2, %{}})
    assert_reply(ref, :ok, %{})
  end

  test "an unnumbered push the handler can't take now is answered with its reason", %{
    socket: socket
  } do
    ref = push(socket, "retry", %{})
    assert_reply(ref, :error, %{phx_not_taken: :busy})
  end

  test "a plain channel's push the handler can't take now is answered with its reason" do
    ref = push(plain_join(), "retry", %{})
    assert_reply(ref, :error, %{phx_not_taken: :busy})
  end

  test "push_durable/3 refuses phx_reply", %{socket: socket} do
    assert_raise ArgumentError, ~r/can't push "phx_reply"/, fn ->
      ClientChannel.push_durable(socket, "phx_reply", %{})
    end
  end

  test "phx_read resends what the stream kept after a number, then replies where it got to", %{
    socket: socket
  } do
    for n <- 1..3, do: send(socket.channel_pid, {:publish, "news", %{n: n}})

    assert_push("news", {:durable, 1, epoch, %{n: 1}})
    assert_push("news", {:durable, 2, ^epoch, %{n: 2}})
    assert_push("news", {:durable, 3, ^epoch, %{n: 3}})

    ref = push(socket, "phx_read", %{"after" => 1})
    assert_push("news", {:durable, 2, ^epoch, %{"n" => 2}})
    assert_push("news", {:durable, 3, ^epoch, %{"n" => 3}})
    assert_reply(ref, :ok, %{sent: 3, epoch: ^epoch})
  end

  test "a second durable join on the topic replaces the first", %{socket: first, topic: topic} do
    Process.flag(:trap_exit, true)
    replaced = first.channel_pid
    send(replaced, {:publish, "news", %{n: 1}})
    assert_push("news", {:durable, 1, _epoch, %{n: 1}})

    {:ok, _reply, _second} = client_join(topic, %{"phx_durable" => true})

    assert_push("phx_error", %{})
    assert_receive {:EXIT, ^replaced, {:shutdown, :replaced}}
    assert_push("phx_reader", %{last: 1})
  end

  test "a channel joined without phx_durable refuses numbered pushes and the durable events" do
    plain = plain_join()

    for {event, payload} <- [
          {"run", {:durable, 1, %{}}},
          {"phx_read", %{"after" => 0}},
          {"phx_reader", %{}}
        ] do
      ref = push(plain, event, payload)
      assert_reply(ref, :error, %{reason: "invalid"})
    end

    refute_received {:ran, _payload}
  end

  test "a durable join strips phx_durable and phx_token_held from the app's join params" do
    {:ok, reply, _socket} =
      client_join(topic(), %{
        "echo_params" => true,
        "room" => "lobby",
        "phx_durable" => true,
        "phx_token_held" => true
      })

    assert reply == %{params: %{"echo_params" => true, "room" => "lobby"}, phx_durable: true}

    {:ok, plain_reply, _plain} =
      client_join(topic(), %{
        "echo_params" => true,
        "room" => "lobby",
        "phx_token_held" => true
      })

    assert plain_reply == %{
             params: %{"echo_params" => true, "room" => "lobby", "phx_token_held" => true}
           }
  end

  test "a channel without handle_in/3 answers invalid for protocol and invalid durable frames" do
    alias PhoenixDurableChannel.Test.{NoHandleInChannel, UserSocket}

    {:ok, _reply, durable} =
      UserSocket
      |> socket(nil, %{})
      |> subscribe_and_join(NoHandleInChannel, "empty:#{System.unique_integer([:positive])}", %{
        "phx_durable" => true
      })

    assert_push("phx_reader", %{type: "phoenix"})

    ref = push(durable, "run", {:durable, 0, %{}})
    assert_reply(ref, :error, %{reason: "invalid"})

    {:ok, _reply, plain} =
      UserSocket
      |> socket(nil, %{})
      |> subscribe_and_join(NoHandleInChannel, "empty:#{System.unique_integer([:positive])}", %{})

    for {event, payload} <- [
          {"run", {:durable, 1, %{}}},
          {"phx_read", %{"after" => 0}},
          {"phx_reader", %{}}
        ] do
      ref = push(plain, event, payload)
      assert_reply(ref, :error, %{reason: "invalid"})
    end
  end

  test "a non-map join reply stays plain and does not start a durable reader" do
    {:ok, reply, socket} =
      client_join(topic(), %{"phx_durable" => true, "non_map_reply" => true})

    assert reply == [:plain_list]
    refute_push("phx_reader", _payload)

    ref = push(socket, "run", {:durable, 1, %{}})
    assert_reply(ref, :error, %{reason: "invalid"})
  end

  test "push telemetry reports updated next after a push runs and current next after retry or out_of_order",
       %{socket: socket, topic: topic} do
    parent = self()
    handler_id = {:push_telemetry, System.unique_integer([:positive])}

    :telemetry.attach(
      handler_id,
      [:phoenix_durable_channel, :push],
      fn _event, _measurements, metadata, _config ->
        if metadata.topic == topic, do: send(parent, {:push_telemetry, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    ref = push(socket, "run", {:durable, 1, %{"n" => 1}})
    assert_reply(ref, :ok, %{"n" => 1})
    assert_receive {:push_telemetry, %{number: 1, next: 2, outcome: :ran}}

    ref = push(socket, "retry", {:durable, 2, %{}})
    assert_reply(ref, :error, %{phx_not_taken: :busy})
    assert_receive {:push_telemetry, %{number: 2, next: 2, outcome: :retry}}

    ref = push(socket, "run", {:durable, 3, %{"n" => 3}})
    assert_reply(ref, :error, %{phx_not_taken: "out_of_order"})
    assert_receive {:push_telemetry, %{number: 3, next: 2, outcome: :out_of_order}}
  end
end
