defmodule PhoenixDurableChannel.FramesTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  @moduletag :capture_log

  import Phoenix.ChannelTest
  import PhoenixDurableChannel.Test

  alias Phoenix.Socket.Message
  alias Phoenix.Socket.V2.JSONSerializer
  alias PhoenixDurableChannel.Serializer

  property "a durable push is Phoenix's V2 frame with its number and epoch after the payload" do
    check all(
            payload <- map_of(string(:alphanumeric, max_length: 4), json(), max_length: 3),
            number <- positive_integer(),
            epoch <- string(:alphanumeric, min_length: 1, max_length: 12),
            max_runs: 300
          ) do
      message = %Message{join_ref: "1", ref: nil, topic: "t", event: "news", payload: payload}

      {:socket_push, :text, plain} = JSONSerializer.encode!(message)

      {:socket_push, :text, durable} =
        Serializer.encode!(%{message | payload: {:durable, number, epoch, payload}})

      assert Jason.decode!(durable) == Jason.decode!(plain) ++ [number, epoch]
    end
  end

  property "a text frame decodes as Phoenix's V2 serializer decodes it, but for a sixth slot's number" do
    check all(frame <- json(), max_runs: 500) do
      raw = Jason.encode!(frame)

      case frame do
        [join_ref, ref, topic, event, payload, number] ->
          assert Serializer.decode!(raw, opcode: :text) == %Message{
                   join_ref: join_ref,
                   ref: ref,
                   topic: topic,
                   event: event,
                   payload: {:durable, number, payload}
                 }

        _other ->
          assert decoded(Serializer, raw) == decoded(JSONSerializer, raw)
      end
    end
  end

  property "the server runs only the next number and answers every other frame" do
    check all(
            numbers <- list_of(one_of([constant(:next), integer(-2..6), json()]), max_length: 12),
            max_runs: 100
          ) do
      socket = durable_join()

      Enum.reduce(numbers, 1, fn number, next ->
        number = if number == :next, do: next, else: number
        raw = Jason.encode!([socket.join_ref, "1", socket.topic, "run", %{}, number])
        message = Serializer.decode!(raw, opcode: :text)
        ref = push(socket, message.event, message.payload)

        case number do
          ^next ->
            assert_receive {:ran, %{}}
            assert_reply(ref, :ok, %{})
            next + 1

          number when is_integer(number) and number > 0 ->
            assert_reply(ref, :error, %{phx_not_taken: "out_of_order"})
            next

          _invalid ->
            assert_reply(ref, :error, %{reason: "invalid"})
            next
        end
      end)

      refute_received {:ran, _payload}
    end
  end

  defp decoded(serializer, raw) do
    serializer.decode!(raw, opcode: :text)
  rescue
    _error -> :raised
  end

  defp json do
    leaf =
      one_of([
        constant(nil),
        boolean(),
        integer(),
        float(),
        string(:printable, max_length: 6)
      ])

    tree(leaf, fn json ->
      one_of([
        list_of(json, max_length: 8),
        map_of(string(:alphanumeric, max_length: 4), json, max_length: 3)
      ])
    end)
  end
end
