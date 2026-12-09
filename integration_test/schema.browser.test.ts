import { expect, expectTypeOf, test } from "vitest"
import type {
  Channel,
  ChannelOptions,
  JoinArgs,
} from "../assets/js/phoenix_durable_channel/channel"
import type { ChannelFor, TopicOf } from "../assets/js/phoenix_durable_channel/socket"
import { openSocket } from "./support/helpers"

type Room = {
  join: { params: { hello: string }; result: { joins: number; params: { hello: string } } }
  events: {
    echo: { params: { word: string }; result: { word: string } }
    error: { params: { reason: string }; result: never; error: { reason: string } }
    push_to_self: { params: { word: string }; result: Record<string, never> }
  }
  pushes: { pushed: { word: string } }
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
  channels: { "room:*": Room; "durable:*": Durable }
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
  expect(joined).toEqual({ joins: 1, params: { hello: "world" } })

  const echoed = await new Promise((resolve) =>
    channel.push("echo", { word: "tide" }).receive("ok", (response) => {
      expectTypeOf(response).toEqualTypeOf<{ word: string }>()
      resolve(response)
    }),
  )
  expect(echoed).toEqual({ word: "tide" })

  expectTypeOf(channel.on).parameter(0).toEqualTypeOf<"pushed">()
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

test("a durable event's answers are typed the same way", async () => {
  const socket = openSocket<Routes>()
  socket.connect()
  const channel = socket.channel(`durable:schema:${name()}`, {}, { durable: true })
  const joined = await new Promise((resolve) => channel.join().receive("ok", resolve))
  expect(joined).toEqual({ phx_durable: true })

  const updates: Array<string> = []
  channel.on("update", ({ body }) => updates.push(body))
  const published = await new Promise((resolve) =>
    channel.push("publish", { body: "hello" }, { durable: true }).receive("ok", resolve),
  )
  expect(published).toEqual({})

  const refused = await new Promise((resolve) =>
    channel.push("refuse", { reason: "no" }, { durable: true }).receive("error", (response) => {
      expectTypeOf(response).toEqualTypeOf<{ reason: string }>()
      resolve(response)
    }),
  )
  expect(refused).toEqual({ reason: "no" })
  expect(updates).toEqual(["hello"])
})

test("only routed topics open, and params are required exactly when the schema requires them", () => {
  expectTypeOf<TopicOf<Routes>>().toEqualTypeOf<`room:${string}` | `durable:${string}`>()
  expectTypeOf<ChannelFor<Routes, "room:lobby">>().toEqualTypeOf<Room>()
  expectTypeOf<ChannelFor<Routes, "durable:x">>().toEqualTypeOf<Durable>()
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
