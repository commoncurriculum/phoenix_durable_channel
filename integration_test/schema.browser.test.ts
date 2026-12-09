import { expect, expectTypeOf, test } from "vitest"
import type {
  Channel,
  ChannelOptions,
  JoinArgs,
} from "../assets/js/phoenix_durable_channel/channel"
import { ReplyError } from "../assets/js/phoenix_durable_channel/reply"
import type { ChannelFor, TopicOf } from "../assets/js/phoenix_durable_channel/socket"
import { openSocket } from "./support/helpers"

type Room = {
  join: { params: { hello: string }; result: { joins: number; params: { hello: string } } }
  events: {
    echo: { params: { word: string }; result: { word: string } }
    error: { params: { reason: string }; result: never; error: { reason: string } }
    slow: { params: { sleep: number }; result: { sleep: number } }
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

  const joined = await channel.join()
  expectTypeOf(joined).toEqualTypeOf<Room["join"]["result"]>()
  expect(joined).toEqual({ joins: 1, params: { hello: "world" } })

  const echoed = await channel.push("echo", { word: "tide" })
  expectTypeOf(echoed).toEqualTypeOf<{ word: string }>()
  expect(echoed).toEqual({ word: "tide" })

  expectTypeOf(channel.on).parameter(0).toEqualTypeOf<"pushed">()
  const pushed = new Promise<{ word: string }>((resolve) => channel.on("pushed", resolve))
  await channel.push("push_to_self", { word: "reef" })
  expect(await pushed).toEqual({ word: "reef" })
})

test("an error answer rejects with the event's error, and a timeout rejects as a timeout", async () => {
  const socket = openSocket<Routes>()
  socket.connect()
  const channel = socket.channel(`room:schema-errors:${name()}`, { hello: "world" })
  await channel.join()

  const refused = await channel.push("error", { reason: "no" }).then(
    () => null,
    (reason: unknown) => reason,
  )
  expect(refused).toBeInstanceOf(ReplyError)
  expect(refused).toMatchObject({ status: "error", response: { reason: "no" } })
  expect((refused as Error).message).toBe('reply error: {"reason":"no"}')

  await expect(channel.push("slow", { sleep: 200 }, 10)).rejects.toMatchObject({
    name: "ReplyError",
    status: "timeout",
  })
})

test("a durable event answers through the same promise", async () => {
  const socket = openSocket<Routes>()
  socket.connect()
  const channel = socket.channel(`durable:schema:${name()}`, {}, { durable: true })
  expect(await channel.join()).toEqual({ phx_durable: true })

  const updates: Array<string> = []
  channel.on("update", ({ body }) => updates.push(body))
  expect(await channel.push("publish", { body: "hello" }, { durable: true })).toEqual({})

  await expect(channel.push("refuse", { reason: "no" }, { durable: true })).rejects.toMatchObject({
    status: "error",
    response: { reason: "no" },
  })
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
