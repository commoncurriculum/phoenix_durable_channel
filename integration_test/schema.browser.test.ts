import { Cause, Effect, Exit, Option } from "effect"
import { expect, expectTypeOf, test } from "vitest"
import {
  Channel,
  Presence,
  Socket,
  type ChannelFor,
  type ChannelOptions,
  type EventName,
  type Failure,
  type JoinArgs,
  type PresenceState,
  type SocketOptions,
  type TopicOf,
} from "../assets/js/phoenix_durable_channel"
import { answer, join, openSocket, waitFor } from "./support/helpers"

type Room = {
  join: { params: { hello: string }; result: { joins: number; params: { hello: string } } }
  events: {
    echo: { params: { word: string }; result: { word: string } }
    error: { params: { reason: string }; result: never; error: { reason: string } }
    push_to_self: { params: { word: string }; result: Record<string, never> }
  }
  pushes: { pushed: { word: string } }
}

type Admin = {
  join: { params: { hello: string }; result: { joins: number } }
  events: {
    echo: { params: { word: string }; result: { word: string } }
  }
  pushes: Record<string, never>
}

type PresenceRoom = {
  join: { params: { name: string }; result: Record<string, never> }
  events: {
    update: { params: { status: string }; result: Record<string, never> }
  }
  pushes: { presence_state: PresenceState; presence_diff: unknown }
}

type Durable = {
  join: { params: Record<string, never>; result: { phx_durable: true } }
  events: {
    publish: { params: { body: string }; result: Record<string, never> }
    refuse: { params: { reason: string }; result: never; error: { reason: string } }
  }
  pushes: { update: { body: string } }
}

type Routes = {
  params: { id?: string }
  channels: {
    "room:*": Room
    "room:admin:*": Admin
    "presence:*": PresenceRoom
    "durable:*": Durable
  }
}

type RequiredParamRoutes = {
  params: { id: string }
  channels: { "room:*": Room }
}

const name = () => Math.random().toString(36).slice(2)

test("a socket's routes type each topic's channel: its join, its events, their answers and its pushes", async () => {
  const socket = openSocket<Routes>()
  socket.connect()
  const channel = socket.channel(`room:schema:${name()}`, { hello: "world" })
  expectTypeOf(channel).toEqualTypeOf<Channel<Room>>()

  const joined = await new Promise((resolve) =>
    channel.join().receive("ok", (response) => {
      expectTypeOf(response).toEqualTypeOf<Room["join"]["result"]>()
      resolve(response)
    }),
  )
  expect(joined).toEqual({ joins: 1, params: { hello: "world", phx_durable: true } })

  const echoed = await new Promise((resolve) =>
    channel.push("echo", { word: "tide" }).receive("ok", (response) => {
      expectTypeOf(response).toEqualTypeOf<{ word: string }>()
      resolve(response)
    }),
  )
  expect(echoed).toEqual({ word: "tide" })

  channel.push("echo", { word: "timeout" }).receive("timeout", (response) => {
    expectTypeOf(response).toEqualTypeOf<undefined>()
  })

  expectTypeOf(channel.on)
    .parameter(0)
    .toEqualTypeOf<"pushed" | "phx_close" | "phx_error" | "phx_skipped">()
  expectTypeOf(channel.off)
    .parameter(0)
    .toEqualTypeOf<"pushed" | "phx_close" | "phx_error" | "phx_skipped">()
  const pushed = new Promise<{ word: string }>((resolve) => channel.on("pushed", resolve))
  channel.push("push_to_self", { word: "reef" })
  expect(await pushed).toEqual({ word: "reef" })
})

test("an error answer is the event's error", async () => {
  const socket = openSocket<Routes>()
  socket.connect()
  const channel = socket.channel(`room:schema-errors:${name()}`, { hello: "world" })
  channel.join()

  const refused = await new Promise((resolve) =>
    channel.push("error", { reason: "no" }).receive("error", (response) => {
      expectTypeOf(response).toEqualTypeOf<{ reason: string }>()
      resolve(response)
    }),
  )
  expect(refused).toEqual({ reason: "no" })
})

test("a receive added while the answer is delivered fires once", async () => {
  const socket = openSocket<Routes>()
  socket.connect()
  const channel = socket.channel(`room:schema-nested:${name()}`, { hello: "world" })
  channel.join()
  const calls: Array<string> = []
  const push = channel.push("echo", { word: "tide" })
  await new Promise<void>((resolve) =>
    push.receive("ok", () => {
      push.receive("ok", ({ word }) => {
        calls.push(word)
        resolve()
      })
    }),
  )
  await new Promise((resolve) => setTimeout(resolve, 0))
  expect(calls).toEqual(["tide"])
})

test("a reply's effect succeeds with the answer, fails with the error or a TimeoutException, and replays a settled answer", async () => {
  const socket = openSocket<Routes>()
  socket.connect()
  const channel = socket.channel(`room:schema-effect:${name()}`, { hello: "world" })
  expect(await Effect.runPromise(channel.join().effect)).toEqual({
    joins: 1,
    params: { hello: "world", phx_durable: true },
  })

  const echo = channel.push("echo", { word: "tide" })
  expectTypeOf(echo.effect).toEqualTypeOf<Effect.Effect<{ word: string }, unknown>>()
  expect(await Effect.runPromise(echo.effect)).toEqual({ word: "tide" })
  expect(await Effect.runPromise(echo.effect)).toEqual({ word: "tide" })

  const refused = channel.push("error", { reason: "no" }).effect
  expectTypeOf(refused).toEqualTypeOf<
    Effect.Effect<never, { reason: string } | Cause.TimeoutException>
  >()
  expect(await Effect.runPromise(Effect.flip(refused))).toEqual({ reason: "no" })

  const untyped = openSocket()
  untyped.connect()
  const room = untyped.channel(`room:schema-effect:${name()}`, {})
  await Effect.runPromise(room.join().effect)
  const exit = await Effect.runPromiseExit(room.push("noreply", {}, 50).effect)
  expect(Exit.isFailure(exit) && Cause.isTimeoutException(Cause.squash(exit.cause))).toBe(true)

  const unanswered = room.push("noreply", {}, 200)
  expect(await Effect.runPromise(Effect.timeoutOption(unanswered.effect, 20))).toEqual(
    Option.none(),
  )
  expect(await answer(unanswered)).toEqual({ status: "timeout", response: undefined })
})

test("a durable event's answers are typed the same way", async () => {
  const socket = openSocket<Routes>()
  socket.connect()
  const channel = socket.channel(`durable:schema:${name()}`, {})
  expect(await join(channel)).toEqual({ phx_durable: true })

  const updates: Array<string> = []
  channel.on("update", ({ body }) => updates.push(body))
  expect(await answer(channel.push("publish", { body: "hello" }))).toEqual({
    status: "ok",
    response: {},
  })

  expect(await answer(channel.push("refuse", { reason: "no" }))).toEqual({
    status: "error",
    response: { reason: "no" },
  })
  expect(updates).toEqual(["hello"])
})

test("Presence works on a typed routed channel", async () => {
  const socket = openSocket<Routes>()
  socket.connect()
  const channel = socket.channel(`presence:${name()}`, { name: "alice" })
  const presence = new Presence(channel)
  channel.join()
  await waitFor(() => presence.list().length === 1)
  expect(presence.list((key) => key)).toEqual(["alice"])
})

test("only routed topics open, overlapping routes pick the most specific, and union topics distribute", () => {
  expectTypeOf<TopicOf<Routes>>().toEqualTypeOf<
    `room:${string}` | `room:admin:${string}` | `presence:${string}` | `durable:${string}`
  >()
  expectTypeOf<ChannelFor<Routes, "room:lobby">>().toEqualTypeOf<Room>()
  expectTypeOf<ChannelFor<Routes, "room:admin:1">>().toEqualTypeOf<Admin>()
  expectTypeOf<ChannelFor<Routes, TopicOf<Routes>>>().toEqualTypeOf<
    Room | Admin | PresenceRoom | Durable
  >()
  expectTypeOf<ChannelFor<Routes, "durable:x">>().toEqualTypeOf<Durable>()
  expectTypeOf<Channel<Admin>["on"]>()
    .parameter(0)
    .toEqualTypeOf<"phx_close" | "phx_error" | "phx_skipped">()
  expectTypeOf<ConstructorParameters<typeof Socket<RequiredParamRoutes>>>().toEqualTypeOf<
    [endPoint: string, options: SocketOptions<{ id: string }>]
  >()
  expectTypeOf<ConstructorParameters<typeof Channel<Room>>[1]>().toEqualTypeOf<
    { hello: string } | (() => { hello: string })
  >()
  type ReceiveOnly = {
    join: { params: Record<string, never>; result: Record<string, never> }
    events: Record<string, never>
    pushes: { notice: { ok: boolean } }
  }
  expectTypeOf<EventName<ReceiveOnly>>().toEqualTypeOf<never>()
  expectTypeOf<
    Failure<{
      params: Record<string, never>
      result: Record<string, never>
      error?: { code: number }
    }>
  >().toEqualTypeOf<{ code: number }>()
  expectTypeOf<JoinArgs<Room>>().toEqualTypeOf<
    [payload: Room["join"]["params"] | (() => Room["join"]["params"]), options?: ChannelOptions]
  >()
  expectTypeOf<JoinArgs<Durable>>().toEqualTypeOf<
    [
      payload?: Durable["join"]["params"] | (() => Durable["join"]["params"]),
      options?: ChannelOptions,
    ]
  >()
})
