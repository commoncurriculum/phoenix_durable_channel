import { Cause, Effect, Fiber, Option } from "effect"
import { expect, expectTypeOf, test } from "vitest"
import { Presence, type Channel as PhoenixChannel } from "../assets/js/phoenix_durable_channel"
import { Channel, ChannelClosed, Socket } from "../assets/js/phoenix_durable_channel/effect"
import { durableTopic, fast, phoenixUrl, topic, waitFor } from "./support/helpers"

type Room = {
  join: {
    params: { hello?: string; sleep?: number; fail?: "deny" | "sleep" }
    result: { joins: number }
  }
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

type Lobby = {
  join: { params: { name: string }; result: Record<string, never> }
  events: Record<string, never>
  pushes: { presence_state: unknown; presence_diff: unknown }
}

type Routes = {
  params: Record<string, never>
  channels: {
    "room:*": Room
    "durable:*": Durable
    "presence:*": Lobby
  }
}

const url = `${phoenixUrl}/socket`
const room = (name: string) => topic(name) as `room:${string}`
const durable = (name: string) => durableTopic(name) as `durable:${string}`
const lobby = () => `presence:${Math.random().toString(36).slice(2)}` as const
const slowReconnect = { rejoinAfterMs: () => 10, reconnectAfterMs: () => 300 }
const until = (condition: () => boolean) => Effect.promise(() => waitFor(condition))

test("connect and open are scoped and give the real socket and channel; closing the scope leaves and disconnects", async () => {
  const { socket, channel, echoed } = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const opened = yield* Channel.open(socket, room("effect"), { hello: "world" })
        expectTypeOf(opened).toEqualTypeOf<PhoenixChannel<Room>>()
        expect(socket.channels).toEqual([opened])
        const joining = Channel.join(opened)
        expectTypeOf(joining).toEqualTypeOf<Effect.Effect<PhoenixChannel<Room>, ChannelClosed>>()
        const channel = yield* joining
        expect(channel).toBe(opened)
        expect(channel.status.state).toBe("joined")
        expect(socket.status.connectionState).toBe("open")
        const echoed = yield* Channel.push(channel, "echo", { word: "tide" })
        expectTypeOf(echoed).toEqualTypeOf<{ word: string }>()
        return { socket, channel, echoed }
      }),
    ),
  )
  expect(echoed).toEqual({ word: "tide" })
  expect(channel.status.state).toBe("closed")
  await waitFor(() => socket.status.connectionState === "closed")
})

test("handlers and Presence bound before the join get what the server pushes as it joins", async () => {
  const { pushed, names } = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const channel = yield* Channel.open(socket, lobby(), { name: "ada" })
        const pushed: Array<string> = []
        channel.on("presence_state", () => pushed.push("presence_state"))
        const presence = new Presence(channel)
        yield* Channel.join(channel)
        yield* until(() => presence.list().length === 1)
        return { pushed, names: presence.list((name) => name) }
      }),
    ),
  )
  expect(pushed).toEqual(["presence_state"])
  expect(names).toEqual(["ada"])
})

test("a scope closes when the server does not answer the leave in time", async () => {
  const channel = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, { ...fast, timeout: 100 })
        const channel = yield* Channel.join(yield* Channel.open(socket, room("effect-busy"), {}))
        yield* Effect.forkDaemon(Effect.ignore(Channel.push(channel, "slow", { sleep: 500 })))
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
        const channel = yield* Channel.join(yield* Channel.open(socket, room("effect-lazy"), {}))
        const words: Array<string> = []
        const ref = channel.on("pushed", ({ word }) => words.push(word))
        const push = Channel.push(channel, "push_to_self", { word: "reef" })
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

test("a push fails with the server's error as it is, or, as in Phoenix, a timeout, also when its channel leaves", async () => {
  const { left, inFlight } = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const channel = yield* Channel.join(yield* Channel.open(socket, room("effect-errors"), {}))
        const inFlight = yield* Effect.forkDaemon(Channel.push(channel, "noreply", {}, 5_000))

        const refused = yield* Effect.flip(Channel.push(channel, "error", { reason: "no" }))
        expectTypeOf(refused).toEqualTypeOf<{ reason: string } | Cause.TimeoutException>()
        expect(refused).toEqual({ reason: "no" })

        expect(yield* Effect.flip(Channel.push(channel, "noreply", {}, 50))).toBeInstanceOf(
          Cause.TimeoutException,
        )
        return { left: channel, inFlight }
      }),
    ),
  )
  expect(await Effect.runPromise(Effect.flip(Fiber.join(inFlight)))).toBeInstanceOf(
    Cause.TimeoutException,
  )
  expect(
    await Effect.runPromise(Effect.flip(Channel.push(left, "echo", { word: "late" }))),
  ).toBeInstanceOf(Cause.TimeoutException)
})

test("a push made before the join answers is buffered and sent once the channel joins, as in Phoenix", async () => {
  const echoed = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const channel = yield* Channel.open(socket, room("slow"), { sleep: 100 })
        const joining = yield* Effect.fork(Channel.join(channel))
        yield* Effect.yieldNow()
        expect(channel.status.state).toBe("joining")
        const echoed = yield* Channel.push(channel, "echo", { word: "early" })
        expect(channel.status.state).toBe("joined")
        yield* Fiber.join(joining)
        return echoed
      }),
    ),
  )
  expect(echoed).toEqual({ word: "early" })
})

test("a push the server answers while its channel leaves gets that answer, plain or durable", async () => {
  const { plain, kept } = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const channel = yield* Channel.join(yield* Channel.open(socket, room("leaving"), {}))
        const durableChannel = yield* Channel.join(
          yield* Channel.open(socket, durable("leaving"), {}),
        )
        const plain = yield* Effect.forkDaemon(Channel.push(channel, "slow", { sleep: 100 }))
        const kept = yield* Effect.forkDaemon(
          Channel.push(durableChannel, "action", { body: "slow" }),
        )
        yield* Effect.sleep(20)
        return { plain, kept }
      }),
    ),
  )
  expect(await Effect.runPromise(Fiber.join(plain))).toEqual({ sleep: 100 })
  expect(await Effect.runPromise(Fiber.join(kept))).toEqual({ body: "slow" })
})

test("a durable push still waiting when another join replaces its channel fails with a timeout, as in Phoenix", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const name = durable("effect-closing")
        const channel = yield* Channel.join(yield* Channel.open(socket, name, {}))
        const waiting = yield* Effect.fork(Channel.push(channel, "action", { body: "slow" }))
        yield* Effect.sleep(50)
        yield* Channel.join(yield* Channel.open(socket, name, {}))
        expect(yield* Effect.flip(Fiber.join(waiting))).toBeInstanceOf(Cause.TimeoutException)
      }),
    ),
  )
})

test("a join refused or timed out waits through Phoenix's rejoins and succeeds once the server accepts", async () => {
  const answers = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, { ...fast, timeout: 100 })
        const answers: Array<string> = []
        const refusedOnce = yield* Channel.open(socket, room("once-deny"), { fail: "deny" })
        const slowOnce = yield* Channel.open(socket, room("once-sleep"), { fail: "sleep" })
        refusedOnce.actor.on("answerJoin", ({ status }) => answers.push(`deny ${status}`))
        slowOnce.actor.on("answerJoin", ({ status }) => answers.push(`sleep ${status}`))
        expect(yield* Channel.join(refusedOnce)).toBe(refusedOnce)
        expect(yield* Channel.join(slowOnce)).toBe(slowOnce)
        expect(refusedOnce.status.state).toBe("joined")
        expect(slowOnce.status.state).toBe("joined")
        return answers
      }),
    ),
  )
  const refused = answers.filter((answer) => answer.startsWith("deny"))
  expect(refused.at(0)).toBe("deny error")
  expect(refused.at(-1)).toBe("deny ok")
  const slow = answers.filter((answer) => answer.startsWith("sleep"))
  expect(slow.at(0)).toBe("sleep timeout")
  expect(slow.at(-1)).toBe("sleep ok")
})

test("a join the server always refuses waits until its channel closes, and then fails with ChannelClosed", async () => {
  const denied = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const denied = yield* Channel.open(socket, "room:deny", {})
        expect(yield* Effect.timeoutOption(Channel.join(denied), 200)).toEqual(Option.none())
        expect(denied.status.state).not.toBe("closed")
        const joining = yield* Effect.fork(Channel.join(denied))
        yield* Effect.yieldNow()
        denied.leave()
        expect(yield* Effect.flip(Fiber.join(joining))).toEqual(
          new ChannelClosed({ topic: "room:deny" }),
        )
        return denied
      }),
    ),
  )
  expect(denied.status.state).toBe("closed")
})

test("interrupting a join stops the wait, and the channel joins anyway, as in Phoenix; joining again waits for that join", async () => {
  const channel = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const channel = yield* Channel.open(socket, room("slow"), { sleep: 100 })
        expect(yield* Effect.timeoutOption(Channel.join(channel), 10)).toEqual(Option.none())
        expect(channel.status.state).toBe("joining")
        expect(yield* Channel.join(channel)).toBe(channel)
        expect(channel.status.state).toBe("joined")
        expect(yield* Channel.join(channel)).toBe(channel)
        return channel
      }),
    ),
  )
  expect(channel.status.state).toBe("closed")
})

test("a join fails with ChannelClosed when another channel object for its topic replaces it, before or during the join", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const name = room("replaced")
        const before = yield* Channel.open(socket, name, {})
        yield* Channel.open(socket, name, {})
        expect(yield* Effect.flip(Channel.join(before))).toEqual(new ChannelClosed({ topic: name }))

        const other = yield* Socket.connect<Routes>(url, fast)
        const slow = room("slow")
        const during = yield* Channel.open(other, slow, { sleep: 50 })
        const joining = yield* Effect.fork(Channel.join(during))
        yield* Effect.sleep(10)
        const newer = yield* Channel.join(yield* Channel.open(other, slow, {}))
        expect(yield* Effect.flip(Fiber.join(joining))).toEqual(new ChannelClosed({ topic: slow }))
        expect(newer.status.state).toBe("joined")
      }),
    ),
  )
})

test("interrupting a plain push that was never sent drops it", async () => {
  const words = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, slowReconnect)
        const channel = yield* Channel.join(yield* Channel.open(socket, room("effect-drop"), {}))
        const words: Array<string> = []
        channel.on("pushed", ({ word }) => words.push(word))
        yield* Effect.fork(Effect.ignore(Channel.push(channel, "kill_transport", {})))
        yield* until(() => channel.status.state !== "joined")
        expect(
          yield* Effect.timeoutOption(
            Channel.push(channel, "push_to_self", { word: "dropped" }),
            10,
          ),
        ).toEqual(Option.none())
        yield* until(() => channel.status.state === "joined")
        yield* Channel.push(channel, "push_to_self", { word: "kept" })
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
        const channel = yield* Channel.join(yield* Channel.open(socket, durable("effect-drop"), {}))
        const bodies: Array<string> = []
        channel.on("update", ({ body }) => bodies.push(body))
        yield* Channel.push(channel, "kill_transport", {})
        yield* until(() => channel.status.state !== "joined")
        yield* Effect.fork(Channel.push(channel, "publish", { body: "first" }))
        const dropped = yield* Effect.fork(Channel.push(channel, "publish", { body: "dropped" }))
        yield* Effect.fork(Channel.push(channel, "publish", { body: "last" }))
        yield* Effect.yieldNow()
        yield* Fiber.interrupt(dropped)
        yield* until(() => bodies.length === 2)
        yield* Channel.push(channel, "publish", { body: "after" })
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
        const channel = yield* Channel.join(yield* Channel.open(socket, durable("effect-sent"), {}))
        expect(
          yield* Effect.timeoutOption(Channel.push(channel, "action", { body: "slow" }), 50),
        ).toEqual(Option.none())
        expect(yield* Channel.push(channel, "handled", {})).toEqual({ handled: 1 })
      }),
    ),
  )
})

test("a join racing its channel being left fails with ChannelClosed", async () => {
  const error = await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const socket = yield* Socket.connect<Routes>(url, fast)
        const opened = yield* Channel.open(socket, room("effect-race-leave"), {})
        return yield* Effect.flip(
          Effect.timeoutFail(
            Effect.all([Channel.join(opened), Effect.sync(() => opened.leave())], {
              concurrency: "unbounded",
            }),
            { duration: 1000, onTimeout: () => "hung" as const },
          ),
        )
      }),
    ),
  )
  expect(error).toBeInstanceOf(ChannelClosed)
})
