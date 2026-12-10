import { expect, test } from "vitest"
import type { Channel } from "../assets/js/phoenix_durable_channel/channel"
import { answer, join, openSocket, waitFor } from "./support/helpers"

const fast = { rejoinAfterMs: () => 10, reconnectAfterMs: () => 10 }

function updates(channel: Channel): Array<string> {
  const bodies: Array<string> = []
  channel.on("update", (payload) => bodies.push((payload as { body: string }).body))
  return bodies
}

test.each(["memory", "mongo", "s2", "durable-streams"])(
  "the %s store holds the channel's messages, its replies and its count",
  async (store) => {
    const topic = `durable:store-${store}:${Math.random().toString(36).slice(2)}`
    const params = { stream: store }
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(topic, params, { durable: true, after: 0 })
    const seen = updates(channel)
    await join(channel)
    expect((await answer(channel.push("publish", { body: "before" }))).status).toBe("ok")

    expect(await answer(channel.push("action", { body: "first" }, { durable: true }))).toEqual({
      status: "ok",
      response: { body: "first" },
    })

    const lost = channel.push("action", { body: "lose_reply" }, { durable: true })
    await waitFor(() => channel.state !== "joined")
    const waiting = channel.push("action", { body: "while away" }, { durable: true })
    expect(await answer(lost)).toEqual({ status: "ok", response: {} })
    expect(await answer(waiting)).toEqual({
      status: "ok",
      response: { body: "while away" },
    })
    const refused = channel.push("action", { body: "refuse_and_lose" }, { durable: true })
    expect(await answer(refused)).toEqual({
      status: "error",
      response: { reason: "refused" },
    })

    expect((await answer(channel.push("publish", { body: "after" }))).status).toBe("ok")
    await waitFor(() => seen.length === 2)
    expect(seen).toEqual(["before", "after"])

    await new Promise<void>((resolve) => socket.disconnect(resolve))
    const again = openSocket("/socket", fast)
    again.connect()
    const resumed = again.channel(topic, params, { durable: true, after: 2 })
    await join(resumed)
    expect(await answer(resumed.push("action", { body: "number" }, { durable: true }))).toEqual({
      status: "ok",
      response: { number: 5 },
    })
  },
)

type Read = { messages: Array<{ number: number; event: string; payload: { body: string } }> }

async function read(channel: Channel, after: number, limit: number): Promise<Read["messages"]> {
  return ((await answer(channel.push("read", { after, limit }))).response as Read).messages
}

test.each(["memory", "mongo", "s2", "durable-streams"])(
  "the %s store reads back the messages after a number, at most a limit of them",
  async (store) => {
    const topic = `durable:read-${store}:${Math.random().toString(36).slice(2)}`
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(topic, { stream: store }, { durable: true, after: 0 })
    await join(channel)
    for (const body of ["one", "two", "three"]) {
      expect((await answer(channel.push("publish", { body }))).status).toBe("ok")
    }

    const updates = (await read(channel, 0, 100)).filter((message) => message.event === "update")
    expect(updates.map((message) => message.payload.body)).toEqual(["one", "two", "three"])
    expect(await read(channel, updates[0]!.number, 1)).toEqual([updates[1]])
    expect(await read(channel, 0, 1)).toHaveLength(1)
    await new Promise<void>((resolve) => socket.disconnect(resolve))
  },
)

test.each(["memory", "mongo", "s2", "durable-streams"])(
  "the %s store reads no messages from a topic nothing wrote to",
  async (store) => {
    const topic = `durable:read-${store}:${Math.random().toString(36).slice(2)}`
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(topic, { stream: store }, { durable: true, after: 0 })
    await join(channel)
    const unwritten = `durable:unwritten-${store}:${Math.random().toString(36).slice(2)}`
    const reply = await answer(channel.push("read", { after: 0, limit: 10, topic: unwritten }))
    expect((reply.response as Read).messages).toEqual([])
    await new Promise<void>((resolve) => socket.disconnect(resolve))
  },
)

test.each(["mongo", "s2", "durable-streams"])(
  "the %s store takes a payload as large as its max_payload_bytes",
  async (store) => {
    const topic = `durable:largest-${store}:${Math.random().toString(36).slice(2)}`
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(topic, { stream: store }, { durable: true, after: 0 })
    await join(channel)
    const published = await answer(channel.push("publish_largest", {}))
    expect(published.status).toBe("ok")
    const { bytes } = published.response as { bytes: number }

    const largest = (await read(channel, 0, 100)).filter((message) => message.event === "largest")
    expect(largest.map((message) => JSON.stringify(message.payload).length)).toEqual([bytes])
    await new Promise<void>((resolve) => socket.disconnect(resolve))
  },
)
