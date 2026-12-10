# phoenix_durable_channel

Phoenix Channels where a message you mark durable is not lost while your store keeps it. Each durable message is numbered, kept in a store you choose (MongoDB, S2 or Durable Objects), and delivered once and in order, in both directions, across reconnects, node failures and deploys. Every other message is plain Phoenix.

- **Why:** Phoenix Channels deliver at most once. A push in flight when a connection drops, a node dies or a deploy restarts a pod is gone, and phoenix.js answers it `"timeout"` with no way to know whether the server ran it. Apps patch around this with their own sequence numbers, resend loops and "request the lost one" events. This library does that once, under the protocol, for the messages that need it.
- **What you change:** the client is a drop-in for phoenix.js (`import { Socket } from "phoenix_durable_channel"` instead of `"phoenix"`). The server is your existing `Phoenix.Channel` with one more `use` line and one serializer in your endpoint. Messages you don't mark durable cost nothing extra.

## The repo

It is laid out like Phoenix's own repo: the Elixir package at the root, the JavaScript client under `assets/js`.

| Path                                | What it is                                                                                                                                                             |
| ----------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mix.exs`, `lib/`                   | The Elixir package `phoenix_durable_channel`: `PhoenixDurableChannel.Channel`, the serializer, the stores                                                              |
| `assets/js/phoenix_durable_channel` | The npm package `phoenix_durable_channel`: `Socket`, `Channel`, `Push`, `Presence`, `LongPoll`, in TypeScript on XState, Effect and supergrain                         |
| `integration_test/`                 | Browser tests: the client in Chromium against `integration_test/phoenix_app`, a real Phoenix app on this library, with real MongoDB, S2 and Durable Streams            |
| `test/`                             | Phoenix's own server channel and serializer tests, copied from Phoenix, run on `PhoenixDurableChannel.Channel` and its serializer, and the library's own channel tests |
| `phoenix_js_test/`                  | Phoenix's own JavaScript client tests, copied from Phoenix, run on this client                                                                                         |
| `jepsen/`                           | A Jepsen test of durable messages under partitions, crashes and pauses                                                                                                 |
| `verification/`                     | TLA+ models of the client and the server channel                                                                                                                       |

## Install

In `mix.exs`, the library and the client for the store you pick (below):

```elixir
{:phoenix_durable_channel, github: "commoncurriculum/phoenix_durable_channel", ref: "<sha>"},
{:mongodb_driver, "~> 1.5"}
```

```sh
pnpm add "phoenix_durable_channel@git+https://github.com/commoncurriculum/phoenix_durable_channel.git#<sha>"
```

## Step 1: swap the client

Change the import. Nothing else changes, and it works against your server as it is, with no server change.

```diff
-import { Socket } from "phoenix"
+import { Socket } from "phoenix_durable_channel"
```

```ts
const socket = new Socket("/socket", { params: { token } })
socket.connect()
const channel = socket.channel("room:lobby", {})
channel.join().receive("ok", (reply) => {})
channel.push("new_msg", { body }).receive("ok", (reply) => {})
channel.on("new_msg", (payload) => {})
```

What behaves differently from phoenix.js 1.7 is listed in [Differences from phoenix.js](#differences-from-phoenixjs-17); each one is a case where phoenix.js loses work or gets stuck.

## Step 2: add durable messages to your Phoenix app

The example is a chat app with a `room:*` channel today. It keeps that channel and adds a durable one: the client sends messages durably and receives the room's messages durably.

### 2a. The endpoint: add the serializer

A durable message carries its number in a sixth slot of Phoenix's V2 JSON frame, and one the server pushes carries its epoch in a seventh. `PhoenixDurableChannel.Serializer` reads and writes it; plain frames are unchanged. Keep Phoenix's V1 serializer for any client that still asks for it. In `lib/my_app_web/endpoint.ex`:

```diff
 socket "/socket", MyAppWeb.UserSocket,
-  websocket: true,
-  longpoll: true
+  websocket: [
+    serializer: [
+      {Phoenix.Socket.V1.JSONSerializer, "~> 1.0.0"},
+      {PhoenixDurableChannel.Serializer, "~> 2.0.0"}
+    ]
+  ],
+  longpoll: [
+    serializer: [
+      {Phoenix.Socket.V1.JSONSerializer, "~> 1.0.0"},
+      {PhoenixDurableChannel.Serializer, "~> 2.0.0"}
+    ]
+  ]
```

### 2b. Pick a store, configure it and start it

The store keeps one list per topic, the **stream**: the server's durable messages and the answers to the client's durable pushes, in one numbering, so the client reads what it missed of both the same way. Every message a durable channel appends also carries how many of the client's pushes the server had handled then, so the last message with that count says where the client's pushes got to. Each durable join also appends a count record, a `phx_reply` `{received}`, at the number after the stream's last, and only if nothing landed since it read that last, reading again when something did: so an answer still on its way from a process the join replaced either lands before it and is counted, or is refused.

Name the store once, in config:

```elixir
config :phoenix_durable_channel, stream: PhoenixDurableChannel.Stream.S2
```

`PhoenixDurableChannel.Stream.configured/0` returns it. Every store takes its settings from `config :phoenix_durable_channel, <store module>, ...` and starts the same way, by its module name alone, so your supervisor starts it by that name, after whatever connection it uses:

```elixir
children = [MyApp.Repo, PhoenixDurableChannel.Stream.configured(), MyAppWeb.Endpoint]
```

`use PhoenixDurableChannel.Channel` reads it too, unless the channel names its own with `stream:`. Swapping stores is changing that line and giving the new store its config; nothing else in your app names a store.

| Store                                         | Add to `deps`                                                                               | Starting it starts                       | `max_payload_bytes/0` | The client reads the server's messages              |
| --------------------------------------------- | ------------------------------------------------------------------------------------------- | ---------------------------------------- | --------------------- | --------------------------------------------------- |
| `PhoenixDurableChannel.Stream.Mongo`          | `mongodb_driver`                                                                            | a `Mongo` connection to its `url`, or none with a `repo`; it creates its indexes, and startup fails if it can't | 16 MiB less 64 KiB    | through the channel                                 |
| `PhoenixDurableChannel.Stream.S2`             | `s2_client`                                                                                 | an `S2` client for the configured basin  | 1 MiB less 64 KiB     | straight from S2; Phoenix never carries them        |
| `PhoenixDurableChannel.Stream.DurableStreams` | `req`, and a Durable Streams server such as `durable-streams-cloudflare` on Durable Objects | the cache of where each stream was read  | 1 MiB less 64 KiB     | straight from the Durable Streams server            |
| `PhoenixDurableChannel.Stream.Memory`         | nothing                                                                                     | the store                                | `:infinity`           | through the channel; one node only, lost on restart |

`Memory` keeps the last `kept` messages of each topic (1000 by default) and forgets a topic no channel has once it goes `forget_after` milliseconds untouched (an hour by default), both set in its config.

`max_payload_bytes/0` is the largest JSON-encoded payload, of a `push_durable/3` or of a durable push's answer, that the store always takes: the store's own limit on one record (a MongoDB document, an S2 record), less 64 KiB for the topic, the event and the rest of the message around the payload. Durable Streams on `wrangler dev` refuses a message of 1.9 MB with a 500, so its limit is the 1 MiB the tests show it takes. A channel that can push more checks against it and sends something smaller instead, such as a page of the payload or a note to fetch it. `Memory` has no limit: `:infinity` sorts above every integer, so `bytes <= max_payload_bytes()` holds for it.

With MongoDB, in `config/runtime.exs`:

```elixir
config :phoenix_durable_channel, PhoenixDurableChannel.Stream.Mongo,
  url: System.fetch_env!("MONGO_URL"),
  messages: "durable_messages"
```

and in `lib/my_app/application.ex`:

```elixir
children = [
  PhoenixDurableChannel.Stream.Mongo,
  MyAppWeb.Endpoint
]
```

Any other key in that config, such as `pool_size`, goes to `Mongo.start_link/1`. The store keeps each payload as JSON text, so the bytes it keeps are the bytes `max_payload_bytes/0` counts; a BSON document of the same payload can be several times larger. Its indexes are unique on `{topic, number}`: two nodes appending at once take the same next number, and the index refuses the second, which takes the one after.

If your app already reaches MongoDB through an Ecto repo on `Mongo.Ecto` (`mongodb_ecto`), give the repo in place of `url`, and start the repo before the store. The store then uses the repo's MongoDB connection pool, though not the repo's default options or its Ecto telemetry:

```elixir
config :phoenix_durable_channel, PhoenixDurableChannel.Stream.Mongo,
  repo: MyApp.Repo,
  messages: "durable_messages"

children = [
  MyApp.Repo,
  PhoenixDurableChannel.Stream.Mongo,
  MyAppWeb.Endpoint
]
```

With S2, in `config/runtime.exs`, where `token` is the one the server appends and reads with, and `account_endpoint` issues each client a token for its own stream:

```elixir
config :phoenix_durable_channel, PhoenixDurableChannel.Stream.S2,
  basin: "my-basin",
  basin_endpoint: "https://{basin}.b.aws.s2.dev",
  account_endpoint: "https://aws.s2.dev",
  token: System.fetch_env!("S2_TOKEN")
```

and in `lib/my_app/application.ex`:

```elixir
children = [
  PhoenixDurableChannel.Stream.S2,
  MyAppWeb.Endpoint
]
```

It starts an `S2` client from this config, named `PhoenixDurableChannel.Stream.S2`, so any other `S2.start_link/1` option, such as `pool_size`, goes in the same config.

The library never creates a stream, so make the basin with `create_stream_on_append` and `create_stream_on_read` on. On a basin without them every durable join fails, because the topic's stream is not found.

With Durable Streams on Durable Objects, in `config/runtime.exs`:

```elixir
config :phoenix_durable_channel, PhoenixDurableChannel.Stream.DurableStreams,
  url: "https://durable-streams.example.workers.dev",
  project: "my-project",
  signing_secret: System.fetch_env!("DURABLE_STREAMS_SECRET")
```

and in `lib/my_app/application.ex`:

```elixir
children = [PhoenixDurableChannel.Stream.DurableStreams, MyAppWeb.Endpoint]
```

Each node keeps where it read each topic's stream to, with its last number and handled count, while a channel has the topic and for `keep_offsets_for` (five minutes by default; set `keep_offsets_for:` in its config, in milliseconds) after the topic's last channel leaves. So a reconnect to the same node does not read the stream again from the start. Forgetting drops only this cache, never the stream.

### 2c. The channel: one `use` line

A durable channel's topic names **one client**, such as one page load: the stream counts that client's pushes, and a durable join makes its process the topic's only one. So the room's messages reach each client on the client's own topic. In `lib/my_app_web/user_socket.ex`:

```elixir
channel "client:*", MyAppWeb.ClientChannel
```

and in `lib/my_app_web/channels/client_channel.ex`:

```elixir
defmodule MyAppWeb.ClientChannel do
  use Phoenix.Channel
  use PhoenixDurableChannel.Channel

  def join("client:" <> _id, %{"room" => room}, socket) do
    MyAppWeb.Endpoint.subscribe("room:" <> room)
    {:ok, assign(socket, :room, room)}
  end

  def handle_in("new_msg", %{"body" => body}, socket) do
    case MyApp.Chat.create_message(socket.assigns.room, body) do
      {:ok, message} ->
        MyAppWeb.Endpoint.broadcast("room:" <> socket.assigns.room, "new_msg", message)
        {:reply, {:ok, %{id: message.id}}, socket}

      {:error, :database_down} ->
        {:retry, :database_down, socket}

      {:error, %Ecto.Changeset{}} ->
        {:reply, {:error, %{reason: "invalid"}}, socket}
    end
  end

  def handle_info(%Phoenix.Socket.Broadcast{event: "new_msg", payload: message}, socket) do
    push_durable(socket, "new_msg", message)
    {:noreply, socket}
  end
end
```

- `handle_in("new_msg", ...)` is the client's durable push. It runs once and in order, and its reply goes to the topic's stream, so the client gets it however often the connection drops. `{:retry, :database_down, socket}` makes the client send it again, in order, after a backoff.
- `handle_info` makes the room's messages durable to this client: numbered, kept, and read again after a drop.
- `use PhoenixDurableChannel.Channel` comes after `use Phoenix.Channel`. It wraps your `join/3`, `handle_in/3` and `handle_info/2`; your functions stay as they are.
- `push/3` stays fire and forget. `push_durable/3` is the durable one.
- `handle_in/3` sees a durable message's plain payload, and `socket.assigns.phx_number` is its number. It answers with what Phoenix allows (`{:reply, reply, socket}`, `{:noreply, socket}` and `{:noreply, socket, timeout | :hibernate}` meaning `:ok`, `{:stop, reason, reply, socket}`, `{:stop, reason, socket}` meaning `:ok`), or `{:retry, reason, socket}` for a message it can't take now; a plain push answered `{:retry, reason, socket}` gets `{:error, %{phx_not_taken: reason}}`, so one handler serves both. A stop's reply goes to the stream before the process stops. A handler that raises answers `{:error, %{reason: "crashed"}}` over the channel and is not counted, so if that answer is lost with the connection the client sends the push again and it runs again.
- **A handler must be safe to run twice.** A message runs once unless its process dies between running it and appending its reply; then the client's resend runs it again. An append still on its way to the store from a process a newer join killed is counted when it lands before the join's count record and refused when it comes after: S2 refuses it by the join's fencing token, Mongo and Durable Streams because the count record took its number. On Mongo and Durable Streams a replaced process that is still running, as one cut off from the cluster can be, can append after the count record, and the next join counts from what it appended.
- `stream:` is read on every call, so it can come from runtime config. Define `durable_stream/1` to pick per socket.
- Only what was appended is kept. Above, a broadcast while no process of the client's channel is subscribed (the client is offline) is not appended, so the client reloads the room after a rejoin, as it would today.

### 2d. The client: open the channel durable

The `id` is one per page load. A durable push is answered `"ok"` or `"error"` exactly once, `channel.on` gets each durable message once and in order, and `channel.log?.status.pending` counts the durable pushes not answered yet (`channel.log` is `null` on a channel opened without `durable`).

```ts
const id = crypto.randomUUID()
const channel = socket.channel(`client:${id}`, { room: "lobby" }, { durable: true })
channel.join()

channel
  .push("new_msg", { body }, { durable: true })
  .receive("ok", ({ id }) => {})
  .receive("error", ({ reason }) => {})

channel.on("new_msg", (message) => {})
channel.log?.status.pending
```

A durable push is answered `"timeout"` only when its channel is closed (`channel.leave()`); a dropped connection is not an answer. It waits, and goes again after the rejoin.

### 2e. Deploying it

- **Pages still on phoenix.js keep working.** They speak V2 frames without a sixth slot, which the serializer reads as before, and channels they join without `phx_durable` behave as plain Phoenix channels: `push_durable/3` still appends to the stream, with no count, and pushes the message to them as a plain push. So do clients on Phoenix's V1 serializer.
- **A new page that reaches an old pod waits.** An old pod answers its durable join without `phx_durable: true`; the client treats that join as not joined, keeps its durable pushes, and joins again after a backoff until a pod with this library answers.
- **Upgrading from a version of this library that answered the durable join with `phx_reader` is a breaking change.** This version answers `phx_durable: true` and pushes `phx_reader` after the join. A page loaded before the deploy treats the new reply as not joined and joins again until it is reloaded, its durable pushes waiting. Deploy it when pages can be reloaded, or reload them.
- **Upgrading from a version of this library whose durable pushes carried no epoch is a breaking change.** A page loaded before the deploy can't decode a push with an epoch, so it gets none of its durable messages from a new pod; a new page reading through the channel from a pod still on that version delivers none of them either, firing `phx_skipped` and logging that the store no longer has them. The old page's client throws a `ParseError` for each push it can't decode. Deploy the server and the client together when pages can be reloaded, or reload them.
- **Upgrading from a version of this library whose joins appended no count record is a breaking change for a store of your own**, which must implement `count/3`. A page loaded before the deploy passes each count record as a `phx_reply` that is not an answer and logs it. A join on a node not yet upgraded appends no count record, so an answer late from a process it replaced can still land after it.
- **Upgrading from a version of this library with a `ledger:` is a breaking change.** Replies are messages in the stream now, and the count of handled pushes is read from the stream's last message with a count, which that version did not write: the first join after the deploy reads back through the topic's whole stream, one read per page on S2, and counts from 0, so a page loaded before the deploy has its pushes run again. With old and new nodes running together it is not once: a join on a new node takes the count a new node last wrote, which has not seen what the old nodes ran, and a join on an old node reads its ledger, which has not seen what the new nodes ran, so a page that moves between them has its pushes run again each time. A page loaded before the deploy gets no answer to any durable push from a new node, since answers are only in the stream, and stops sending them after 32 unanswered. Drop `ledger:` from `use PhoenixDurableChannel.Channel`, then the Mongo `replies` collection and the S2 and Durable Streams `<topic>/replies` streams, which nothing reads. Replace every node at once, not a rolling deploy, when pages can be reloaded, or reload them.
- **Upgrading from a version of this library where the app started the store's client itself is a breaking change.**
  - Supervisor: list `PhoenixDurableChannel.Stream.configured()` in place of `{S2, ...}`, `{Mongo, ...}` and `{Task, &PhoenixDurableChannel.Stream.Mongo.create_indexes/0}`.
  - Config: move `{Memory, kept: ..., forget_after: ...}` and `{DurableStreams, keep_offsets_for: ...}` options into each store's config. Drop `name:` from the S2 config, and give Mongo `url:` or `repo:` in place of `name:`.
  - Mongo storage: Mongo now keeps payloads as JSON text, so it can't read documents an earlier version wrote. Drop them, or empty the collection, before the deploy.
  - Custom stores: a store of your own implements `read/3`, `child_spec/1` and `max_payload_bytes/0` in place of `ThroughChannel.since/3`.

## Differences from phoenix.js 1.7

The calls and their arguments are the same. The behavior differs where phoenix.js loses work or gets stuck:

- Any close the app did not ask for reconnects, including code 1000 (a server idle timeout or a proxy).
- A push already sent when the connection or the channel drops is answered `"timeout"` at once, not after its full timeout.
- A join that times out sends a leave for that join, so the server does not keep a channel process behind.
- A late reply to an old join is ignored, and a newer `socket.channel()` on the same topic closes the older object.
- A lost LongPoll session (HTTP 410) closes the connection, so channels rejoin on the new session. LongPoll fallback is remembered per socket, and WebSocket is retried after `websocketRetryAfterMs`; the `sessionStorage` option is accepted and not used.
- Presence keys such as `"toString"` or `"__proto__"` are ordinary keys.
- `heartbeatTimeoutMs` (default 10 s) is separate from the heartbeat interval.

New socket options: `heartbeatTimeoutMs`, `websocketRetryAfterMs`, `offlineAfterMs`, `activity` (an `ActivityTracker` from `@supergrain/activity`), `disconnectAfterInactiveMs`, and `tracing` ([Tracing](#tracing)). `socket.status` and `channel.status` are reactive supergrain objects (`connectionState`, `transport`, `online`; `state`).

New channel options, the third argument of `socket.channel`: `durable`, `after` (the number of the last server message the app already has, a whole number of 0 or more, or `socket.channel` throws; without it the channel receives what is appended after its first join) and `readers` (below).

## Tracing

The client is instrumented with OpenTelemetry's API, `@opentelemetry/api` as a peer dependency, so it does nothing until the app registers an OpenTelemetry SDK. A socket traces its channels when given the `tracing` option. Phoenix messages have no headers, so its `carrier` names the payload key that carries the W3C trace context:

```ts
const socket = new Socket("/socket", {
  tracing: {
    carrier: "meta",
    shouldTraceMessage: ({ parent }) => parent !== undefined,
    topicPattern: (topic) => topic.replace(/:.*/, ":*"),
  },
})
```

- A push, durable or not, made while a span is active gets that span's context under `meta`, unless its payload already has a `meta` or isn't a plain object. A durable push sent again carries the context it was first made in.
- Each incoming message's handlers run in a `process <topic pattern>` consumer span, named and attributed by OpenTelemetry's messaging conventions, whose parent is the context in the message's `meta`.
- `shouldTraceMessage({ topic, event, payload, parent })` decides whether an incoming message gets that span; `parent` is the span context in its `meta`, if any. Without it, every message does. The one above traces only messages the server sent as part of a trace; `({ event }) => !event.startsWith("presence_")` would leave out presence.
- `context({ topic, pattern, event, payload })` returns the context the handlers of a message `shouldTraceMessage` leaves out run in, such as one holding a span the app starts for the work the message causes. Without it, they run in the active context.
- `topicPattern(topic)` gives the span's name and `messaging.destination.template`, the general form of the topic that many topics share, like the topic pattern a Phoenix socket routes with `channel "room:*", RoomChannel`. Without it, everything after the first `:` becomes `*`, so `room:lobby` gives `process room:*`.
- The library's own pushes (`phx_join`, `phx_sync`, `phx_read`, …) carry no context, and the events the client raises itself (`phx_error`, `phx_close`, `phx_skipped`) run outside any span and never reach `shouldTraceMessage`.

On the server, a wrapper that reads the context from `handle_in/3`'s payload, such as a channel instrumentation, goes before `use PhoenixDurableChannel.Channel`. The `use` that comes last wraps the others, so the durable channel then hands the wrapper a durable message's plain payload.

## How durable messages work

On the wire, a durable message's number is a sixth element of the V2 frame, `[join_ref, ref, topic, event, payload, number]`, and one the server pushes adds its epoch as a seventh. A client opened with `durable` joins with `phx_durable: true`. The server channel assigns `phx_durable` and adds `phx_durable: true` to the join reply, so the client knows the server speaks durable messages. On a channel joined without it, `phx_sync`, `phx_read`, `phx_reader` and any numbered frame are answered `{:error, %{reason: "invalid"}}`, as is a numbered frame whose number is not a positive integer, a `phx_read` with an `after` that is not a number of 0 or more, or on a stream that is not read through the channel.

Both directions are one list: the topic's stream.

**The client's durable pushes:**

- After every join the client sends `phx_sync`, and the server replies `{received, reader}`: how many of the client's pushes it has handled, from the stream's last message with a count, and a `phx_reader` read after it.
- The server reads `received` once, at the join, and counts on from it in the channel's assigns: the join makes its process the only one taking the client's pushes. A stream reset while the process runs changes nothing until the next join, which reads it again.
- The client numbers its pushes on from there and sends them in order. The server runs push n and appends its answer, a `phx_reply` message `{number, status, response}`, with `received` n in the same append, so the count and the answer are written together, as Kafka Streams commits its input offset with its output. The client reads the answer like any other durable message.
- After a rejoin the client keeps waiting on the pushes at or below `received`, whose answers are in the stream, and numbers the rest on from `received` + 1 and sends them again. A push numbered at or below the count is not run again.
- Every answer counted in `received` is at or before the sync reply's `last`. Once the client has read to that `last`, a push at or below `received` still waiting lost its answer, when the store forgot it: it is answered `{:error, %{reason: "reply_lost"}}`.
- A read that skips messages the store no longer has makes the client sync again, so an answer skipped while joined is answered `reply_lost` the same way.
- `phx_reply` is the event of an answer: `push_durable/3` raises `ArgumentError` for it, and a `phx_reply` in the stream that is neither an answer nor a count record is logged through the socket's `logger` and passed.
- A push is answered only as far as the client reads: on a type the client has no reader for, or while its reader backs off, it waits until its channel closes.
- A stop's answer is also sent to the client as a plain reply, since a read from the store's own protocol stops with the channel. The client takes whichever arrives first.
- A push the server can't take now (`{:retry, reason, socket}`) is sent again, with the ones after it, after a backoff.
- On `S2` and `DurableStreams` an answer comes through the store's own read, so it waits for the store's append and the client's read, and a page with more reads open to one HTTP/1.1 host than the browser allows at once (six in Chrome) gets no answers on the rest. Serve the store over HTTP/2.
- A durable join replaces the topic's process from an earlier connection, after that process has run what it had already received, so two processes never run the client's pushes at once. The replaced process sends its client `phx_error`, so a client still on that join rejoins and sends again what crossed it (Phoenix answers those "unmatched topic"): the join that replaced it can be a late one from a connection the client already gave up on.
- Two clients joined on one topic at once would take it from each other in turn, and each would take the other's answers as its own, since answers are matched by number. A reload is a new client, numbering from 1.

**The server's durable messages:**

- They go to the stream. Right after a durable join, once the topic's earlier process is gone, the server pushes `phx_reader`: where to read them, and `last`, the stream's last number then. A client with no `after` starts after `last`, so nothing durable after its join is missed however late its read opens.
- A read through the channel pauses while the channel is not joined and starts again after the rejoin, so a read never waits in the socket's buffer. A read from the store's own protocol goes on regardless.
- A message the store no longer has is skipped: the client delivers the next one it has, logs `<topic> skipped durable messages <from> to <to>, which the store no longer has` through the socket's `logger`, and triggers `phx_skipped` on the channel with `{after, next}`: the numbers after `after` and before `next` are gone, and `next` may not exist yet, so `channel.on("phx_skipped", ...)` can reload what the app shows.
- A durable channel's join answered `ok` without `phx_durable: true`, as a server without this library answers, is not joined: its pushes wait, the client leaves that join and joins again after a backoff.

## Stores

One behaviour, `PhoenixDurableChannel.Stream`:

- `child_spec/1` starts what the store needs, from the store's config.
- `max_payload_bytes/0` is the largest payload it always takes.
- `append/4` numbers and keeps a message with the count of the client's pushes handled.
- `read/3` returns a topic's messages after a number, oldest first, as `{number, event, payload}`, the channel's `phx_reply` records among them, with string keys from every store. It takes a topic, not a socket, so a process with no channel can read any topic. It returns the limit of them, or fewer only where the stream ends, passing the store's own records such as S2's fences, and none for a topic nothing wrote to. Durable Streams offsets can't be found by number, so its `read/3` reads the stream from the start.
- `received/1` reads that count from the last message that has one.
- `count/3` appends the join's count record at `last + 1` and returns its number, or `:moved` when something already took it.
- `reader/1` is how the client reads them, pushed after the join as `phx_reader`, so the client needs no configuration of its own.
- `read_token/1`, optional, makes the token a store read with, which the channel puts in the reader only when the client needs one.

| Store            | Where                                                                                               | `phx_reader`                                          |
| ---------------- | --------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| `Mongo`          | documents in one collection, unique on `{topic, number}`, and indexed on it where they have a count | `{type: "phoenix", last, epoch}`                      |
| `S2`             | an S2 stream per topic                                                                              | `{type: "s2", endpoint, basin, stream, token, last}`  |
| `DurableStreams` | a Durable Streams stream per topic                                                                  | `{type: "durable-streams", url, token, last, offset}` |
| `Memory`         | the node's memory; each node's own numbering (an epoch), lost on restart                            | `{type: "phoenix", last, epoch}`                      |

Every stream says how its messages reach the client with `delivery/0`. One that returns `:channel` also implements `PhoenixDurableChannel.Stream.ThroughChannel` (`epoch/1`), returns `%{type: "phoenix", last, epoch}` from `reader/1`, and is read through the channel, with its `read/3` and that reader. One that returns `:store` is read from the store's own protocol.

**Read through the channel** (`Mongo`, `Memory`, or your own `ThroughChannel`):

- `push_durable/3` pushes each message with its number and the stream's `epoch/1`, and the channel answers the client's `phx_read {after}` a page at a time, from `read/3`, up to the `last` that `reader/1` gives when the page begins.
- The server resends what it kept after `after`, then replies `{sent, epoch}`. Until that reply the client holds what arrives in its epoch; after it, each message must be the next one in its epoch. One past it ends the read, as losing the connection does, and so does one the client already passed. Only when the reply's `sent` is below the client's `after` (an `after` past the stream's last number) are passed numbers ignored, until the next one arrives. The client reads again from the last message it delivered. A message in another epoch ends the read too, so a store that numbers afresh under a joined channel is noticed at its first new message.
- The read has no timeout: a server still paging is still sending. A read the server answers with an error is logged through the socket's `logger` and asked again after a backoff.
- The epoch names one numbering of the stream. A reply in another epoch ends the read, and the client reads that epoch from where it last got to in it, or from the start.

**Read from the store's own protocol** (`S2`, `DurableStreams`):

- Each topic is one stream of the same name, and each token reads only that stream. A store that refuses the token (401 or 403) makes the client ask the channel for a fresh reader (`phx_reader`) and read again.
- A token is made once per page, not once per join, since S2 bills each token it issues. A rejoin by a client that holds a token joins with `phx_token_held: true`, and the server pushes `phx_reader` without a `token` instead of calling `read_token/1`; a reader without a `token` means the client keeps reading with the one it holds, until the store refuses it. Only the join of a client without a token and a `phx_reader` the client asks for make one; `phx_sync` never does.
- S2 record `seq_num` n is message n + 1. A command record, such as the trim S2 appends when a stream is deleted, takes a number but is no message: the client passes it. `received/1` reads back from the tail to the last message with a count, 16 records at first and twice as many each time after, up to 1000, reading on where S2 cuts a read short by size. A join's count record is two records, a fence with a token new to the join and then the count, appended on `match_seq_num`, and the channel's every later append carries that `fencing_token`, so each join takes two numbers.
- Durable Streams offsets are opaque, so each message carries its number, `phx_reader` gives the offset where `last` ends, a read that fails starts again at the offset where it last got to, and the server numbers on from the stream's last with `Stream-Seq`, which the store refuses to repeat, so two nodes never write the same number.
- A stream that is deleted and made again, or trimmed past where a client got to, is not noticed, and a deleted one counts the client's pushes from 0 again, so pushes it already ran run again: delete a topic's stream only when no client will read it again.

**Another kind of store** needs a reader on the client, by `type`, that returns a `MessageStream`:

```ts
socket.channel(topic, params, {
  durable: true,
  readers: { kafka: (published, refresh) => new KafkaStream(published, refresh) },
})
```

`published` is the last `phx_reader` when the read starts. `refresh(signal)` asks the channel for a fresh reader, and rejects when the server will not give one or the signal aborts: fail the read after it either way (`callbacks.failed`), and the channel reads again. `callbacks.passed(number)` tells the client a number is no message, as an S2 command record is. A `MessageStream` may deliver a message again: the client drops any at or before the last one it delivered. A type the client has no reader for is logged to the console, its messages are not read, and its durable pushes are not answered until the channel closes.

## Tests

```sh
pnpm install
pnpm test
mix test
npx jest -c phoenix_js_test/jest.config.cjs -i
```

`mix test` runs Phoenix 1.8.16's channel tests (`test/phoenix/integration`, `test/phoenix/test/channel_test.exs`) and its V2 serializer test, as Phoenix ships them, with three changes: each test channel adds `use PhoenixDurableChannel.Channel`, each test endpoint's socket uses `PhoenixDurableChannel.Serializer` for vsn 2.0.0, and the log assertion names that serializer. When Phoenix releases, copy its files over and make the same three changes; `diff` against Phoenix's tag shows exactly them. `test/phoenix_durable_channel` tests the server channel's durable protocol through `Phoenix.ChannelTest` on the `Memory` store, with two kinds of property tests (`stream_data`): every `handle_in/3` return that Phoenix's `Channel.Server` accepts, read from Phoenix's own source, must behave on a durable push as on a plain one; and any JSON frame must decode as Phoenix's V2 serializer decodes it, with the server running only the next number and answering every other one.

`phoenix_js_test/` runs Phoenix 1.8.16's `assets/test` against this client, through `phoenix_js_test/js/phoenix`, which re-exports it. Most of those tests reach into phoenix.js's private members (`socket.conn`, `channel.joinPush`, `trigger()`, its timers and transport handlers), which this client does not have. `phoenix_js_test/internals.json` lists each such test with what it reaches into. The run fails if any other test fails, or if a listed test starts passing. `PHOENIX_JS_TEST_RECORD=1` rewrites the list, keeping the reasons already written; a new entry needs its reason written by hand.

`pnpm lint` type checks and fails on any comment in the TypeScript and JavaScript, and `mix test` fails on any comment in the Elixir, outside Phoenix's vendored tests: what the code must do goes in a test.

The tests in `integration_test/` run the client in Chromium against `integration_test/phoenix_app`, a Phoenix 1.8.16 app on this library, with MongoDB, S2 Lite and the `durable-streams-cloudflare` worker on wrangler. `integration_test/support/phoenix-server.ts` starts them all; it needs Elixir and the `s2` CLI from mise. Coverage of `assets/js` must stay at 100%.

## Jepsen

```sh
jepsen/run.sh --store mongo --transport websocket --time-limit 180
```

`--store` is `mongo`, `s2` or `durable-streams`; `--transport` is `websocket` or `longpoll`; `--faults` is any of `partition,kill,pause,cut-off-clients`.

A [Jepsen](https://jepsen.io) test of durable messages under faults. Three Docker nodes run `jepsen/phoenix_app`, a Phoenix app with one durable channel on this library and nothing else, as one Erlang cluster, sharing one store. Clients are this library in Chromium (`jepsen/driver`), over WebSocket or LongPoll, behind a proxy that sends each new connection to a random node. Each client pushes a durable `add {value, position}`, and the server appends each to that client's stream.

Faults: partitions between nodes, `kill -9`, `SIGSTOP`, and cutting a node off from the clients without closing their sockets. The checker requires, for every client:

- its stream holds its pushes in the order pushed, from the first, with every acknowledged one;
- it was delivered exactly its stream: every message once, in order, none missing;
- no push was answered with an error.

A push may be in the stream twice in a row, when its channel process died between running it and appending its answer; the checker counts these as `:reruns`. Results are in `jepsen/store`. It needs Docker, and Leiningen from `jepsen/mise.toml`.

## Formal verification

```sh
verification/check.sh
```

TLA+ models of the socket, channel and push lifecycle, the client's durable pushes, reading the server's durable messages through the channel and from a store, the socket's push buffer, and numbering on Durable Streams. `verification/check.sh DurableMessages ChannelRead` checks only the models named, `verification/check.sh DurableMessages/as-is DurableMessages/noResend-CatchesUp` only the checks named, and `verification/check.sh --list` lists every check; CI runs each check in its own job. The XState machines are in `assets/js/phoenix_durable_channel/machines/`, one per file. ## Faults

```sh
pnpm faults
```

`verification/faults.json` lists every fault the library must survive, and for each one the TLA+ actions that model it, the Jepsen faults that cause it and the tests that cause it. `pnpm faults` fails on a name that does not exist and on a fault with nothing in the model, Jepsen or the tests, unless that gap is listed in `verification/uncovered.json`; it also fails on a listed gap that is covered now, so the list only shrinks on purpose. CI runs it.

The `verify-phoenix-durable-channel` skill in `.agents/skills` lists the requirements every change is checked against, these models among them.
