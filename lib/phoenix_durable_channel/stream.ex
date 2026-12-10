defmodule PhoenixDurableChannel.Stream do
  @type reader :: %{
          required(:type) => String.t(),
          required(:last) => non_neg_integer(),
          optional(atom()) => term()
        }

  @type message :: {pos_integer(), String.t(), map()}

  @callback child_spec(options :: keyword()) :: Supervisor.child_spec()

  @callback max_payload_bytes() :: pos_integer() | :infinity

  @callback append(
              socket :: Phoenix.Socket.t(),
              event :: String.t(),
              payload :: map(),
              received :: non_neg_integer() | nil
            ) :: pos_integer()

  @callback read(topic :: String.t(), number :: non_neg_integer(), limit :: pos_integer()) ::
              [message()]

  @callback received(socket :: Phoenix.Socket.t()) :: non_neg_integer()

  @callback count(
              socket :: Phoenix.Socket.t(),
              last :: non_neg_integer(),
              received :: non_neg_integer()
            ) :: pos_integer() | :moved

  @callback reader(socket :: Phoenix.Socket.t()) :: reader()

  @callback read_token(socket :: Phoenix.Socket.t()) :: String.t() | nil

  @callback delivery() :: :channel | :store

  @optional_callbacks read_token: 1

  @spec configured() :: module()
  def configured, do: Application.fetch_env!(:phoenix_durable_channel, :stream)
end
