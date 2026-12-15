import { Effect, Fiber, Option } from "effect"
import { expect, expectTypeOf, test } from "vitest"
import {
  ChannelClosed,
  JoinError,
  JoinTimeout,
  PushError,
  PushTimeout,
  Socket,
  type Channel,
} from "../assets/js/phoenix_durable_channel/effect"
import { durableTopic, fast, phoenixUrl, topic, waitFor } from "./support/helpers"

type Room = {
  join: { params: { hello?: string; sleep?: number }; result: { joins: number } }
  events: {
    echo: { params: { word: string }; result: { word: string } }
    error: { params: { reason: string }; result: never; error: { reason: string } }
    noreply: { params: Record<string, never>; result: never }
    slow: { params: { sleep: number }; result: { sleep: number } }
    push_to_self: { params: { word: string }; result: Record<string, never> }
    kill_transport: { params: Record<string, never>; result: never }
  }
  pushes: { pushed: { word: string } }
}

type Durable = {
  join: { params: Record<string, never>; result: { phx_durable: true } }
  events: {
    publish: { params: { body: string }; result: Record<string, never> }
    action: { params: { body: string }; result: { body: string } }
    handled: { params: Record<string, never>; result: { handled: number } }
    kill_transport: { params: Record<string, never>; result: Record<string, never> }
  }
  pushes: { update: { body: string } }
}

type Routes = {
  params: Record<string, never>
  channels: {
    "room:*": Room
    "durable:*": Durable
  }
}

const url = `${phoenixUrl}/socket`
const room = (name: string) => topic(name) as `room:${string}`
const durable = (name: string) => durableTopic(name) as `durable:${string}`
const slowReconnect = { rejoinAfterMs: () => 10, reconnectAfterMs: () => 300 }
const until = (condition: () => boolean) => Effect.promise(() => waitFor(condition))

test("connect and join are scoped: closing the scope leaves the channel and disconnects the socket", async () => {
  const { socket, channel, echoed } = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const channel = yield* socket.join(room("effect"), { hello: "world" })
        expectTypeOf(channel).toEqualTypeOf<Channel<Room>>()
        expect(channel.status.state).toBe("joined")
        expect(socket.status.connectionState).toBe("open")
        const echoed = yield* channel.push("echo", { word: "tide" })
        expectTypeOf(echoed).toEqualTypeOf<{ word: string }>()
        return { socket, channel, echoed }
      }),
    ),
  )
  expect(echoed).toEqual({ word: "tide" })
  expect(channel.status.state).toBe("closed")
  await waitFor(() => socket.status.connectionState === "closed")
})

test("a scope closes when the server does not answer the leave in time", async () => {
  const channel = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, { ...fast, timeout: 100 })
        const channel = yield* socket.join(room("effect-busy"), {})
        yield* Effect.forkDaemon(Effect.ignore(channel.push("slow", { sleep: 500 })))
        yield* Effect.sleep(20)
        return channel
      }),
    ),
  )
  expect(channel.status.state).toBe("closed")
})

test("a push is sent each time its Effect runs, and not before", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const channel = yield* socket.join(room("effect-lazy"), {})
        expect(channel.topic.startsWith("room:effect-lazy:")).toBe(true)
        const words: Array<string> = []
        const ref = channel.on("pushed", ({ word }) => words.push(word))
        const push = channel.push("push_to_self", { word: "reef" })
        yield* Effect.sleep(50)
        expect(words).toEqual([])
        yield* push
        yield* push
        yield* until(() => words.length === 2)
        expect(words).toEqual(["reef", "reef"])
        channel.off("pushed", ref)
        yield* push
        yield* Effect.sleep(50)
        expect(words).toEqual(["reef", "reef"])
      }),
    ),
  )
})

test("a push fails with the server's error, a timeout, or the channel's close, each tagged", async () => {
  const { left, inFlight } = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const channel = yield* socket.join(room("effect-errors"), {})
        const inFlight = yield* Effect.forkDaemon(channel.push("noreply", {}, 5_000))

        const refused = yield* Effect.flip(channel.push("error", { reason: "no" }))
        expectTypeOf(refused).toEqualTypeOf<
          PushError<{ reason: string }> | PushTimeout | ChannelClosed
        >()
        expect(refused).toEqual(
          new PushError({ topic: channel.topic, event: "error", error: { reason: "no" } }),
        )

        expect(yield* Effect.flip(channel.push("noreply", {}, 50))).toEqual(
          new PushTimeout({ topic: channel.topic, event: "noreply" }),
        )
        return { left: channel, inFlight }
      }),
    ),
  )
  expect(await Effect.runPromise(Effect.flip(Fiber.join(inFlight)))).toEqual(
    new ChannelClosed({ topic: left.topic }),
  )
  expect(await Effect.runPromise(Effect.flip(left.push("echo", { word: "late" })))).toEqual(
    new ChannelClosed({ topic: left.topic }),
  )
})

test("a durable push still waiting when its channel closes fails with ChannelClosed", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const name = durable("effect-closing")
        const channel = yield* socket.join(name, {})
        const waiting = yield* Effect.fork(channel.push("action", { body: "slow" }))
        yield* Effect.sleep(50)
        yield* socket.join(name, {})
        expect(yield* Effect.flip(Fiber.join(waiting))).toEqual(new ChannelClosed({ topic: name }))
      }),
    ),
  )
})

test("a join fails with the server's error, a timeout, or the channel's close", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, { ...fast, timeout: 100 })

        const denied = yield* Effect.flip(socket.join("room:deny", {}))
        expectTypeOf(denied).toEqualTypeOf<JoinError<unknown> | JoinTimeout | ChannelClosed>()
        expect(denied).toEqual(new JoinError({ topic: "room:deny", error: { reason: "denied" } }))

        const slow = room("slow")
        expect(yield* Effect.flip(socket.join(slow, { sleep: 300 }))).toEqual(
          new JoinTimeout({ topic: slow }),
        )

        const other = yield* Socket.connect<Routes>(url, fast)
        const replaced = room("slow")
        const first = yield* Effect.fork(other.join(replaced, { sleep: 50 }))
        yield* Effect.sleep(10)
        const second = yield* Effect.fork(other.join(replaced, {}))
        expect(yield* Effect.flip(Fiber.join(first))).toEqual(
          new ChannelClosed({ topic: replaced }),
        )
        expect((yield* Fiber.join(second)).status.state).toBe("joined")
      }),
    ),
  )
})

test("interrupting a plain push that was never sent drops it", async () => {
  const words = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, slowReconnect)
        const channel = yield* socket.join(room("effect-drop"), {})
        const words: Array<string> = []
        channel.on("pushed", ({ word }) => words.push(word))
        yield* Effect.fork(Effect.ignore(channel.push("kill_transport", {})))
        yield* until(() => channel.status.state !== "joined")
        expect(
          yield* Effect.timeoutOption(channel.push("push_to_self", { word: "dropped" }), 10),
        ).toEqual(Option.none())
        yield* until(() => channel.status.state === "joined")
        yield* channel.push("push_to_self", { word: "kept" })
        yield* until(() => words.length > 0)
        yield* Effect.sleep(50)
        return words
      }),
    ),
  )
  expect(words).toEqual(["kept"])
})

test("interrupting a durable push that was never sent drops it and numbers the rest without it", async () => {
  const bodies = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, slowReconnect)
        const channel = yield* socket.join(durable("effect-drop"), {})
        const bodies: Array<string> = []
        channel.on("update", ({ body }) => bodies.push(body))
        yield* channel.push("kill_transport", {})
        yield* until(() => channel.status.state !== "joined")
        yield* Effect.fork(channel.push("publish", { body: "first" }))
        const dropped = yield* Effect.fork(channel.push("publish", { body: "dropped" }))
        yield* Effect.fork(channel.push("publish", { body: "last" }))
        yield* Effect.sleep(5)
        yield* Fiber.interrupt(dropped)
        yield* until(() => bodies.length === 2)
        yield* channel.push("publish", { body: "after" })
        yield* until(() => bodies.length === 3)
        return bodies
      }),
    ),
  )
  expect(bodies).toEqual(["first", "last", "after"])
})

test("interrupting a durable push already sent stops the wait, and the server still runs it", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const channel = yield* socket.join(durable("effect-sent"), {})
        expect(yield* Effect.timeoutOption(channel.push("action", { body: "slow" }), 50)).toEqual(
          Option.none(),
        )
        expect(yield* channel.push("handled", {})).toEqual({ handled: 1 })
      }),
    ),
  )
})
