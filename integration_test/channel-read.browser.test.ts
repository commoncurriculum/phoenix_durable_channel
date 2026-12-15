import { describe, expect, test } from "vitest"
import type { Channel } from "../assets/js/phoenix_durable_channel/channel"
import {
  answer,
  durableTopic,
  fast,
  join,
  openSocket,
  phoenixUrl,
  topic,
  updates,
  waitFor,
} from "./support/helpers"

type Frame = [string | null, string | null, string, string, unknown]

async function phoenixJs(name: string, params: object) {
  const connection = new WebSocket(
    `${phoenixUrl.replace(/^http/, "ws")}/socket/websocket?vsn=2.0.0`,
  )
  const received: Array<Frame> = []
  connection.onmessage = (message) => received.push(JSON.parse(message.data as string))
  await new Promise((resolve) => (connection.onopen = resolve))
  let ref = 0
  const push = async (event: string, payload: unknown, number?: number) => {
    const sent = String(++ref)
    const frame = ["1", sent, name, event, payload]
    connection.send(JSON.stringify(number === undefined ? frame : [...frame, number]))
    await waitFor(() => received.some(([, replied]) => replied === sent))
    return received.find(([, replied]) => replied === sent)?.[4]
  }
  const joined = await push("phx_join", params)
  return { joined, push, received, close: () => connection.close() }
}

async function ledger(channel: Channel): Promise<unknown> {
  return (await answer(channel.push("ledger"))).response
}

describe("with the memory store, whose kept messages and replies the test app can drop", () => {
  test("a gap is fetched, and what the server no longer has is skipped and logged", async () => {
    const logs: Array<string> = []
    const socket = openSocket("/socket", {
      ...fast,
      logger: (_kind, message) => logs.push(message),
    })
    socket.connect()
    const name = durableTopic("gap")
    const channel = socket.channel(name, {})
    const seen = updates(channel)
    const skipped = () => logs.filter((line) => line.includes("which the store no longer has"))
    await join(channel)

    await answer(channel.push("publish", { body: "1" }))
    await answer(channel.push("publish_silently", { body: "2" }))
    await answer(channel.push("publish", { body: "3" }))
    await waitFor(() => seen.length === 3)
    expect(seen).toEqual(["1", "2", "3"])

    await answer(channel.push("publish_silently", { body: "4", forget: true }))
    channel.push("publish", { body: "5" })
    channel.push("publish", { body: "6" })
    await waitFor(() => seen.length === 5)
    expect(seen).toEqual(["1", "2", "3", "5", "6"])
    expect(skipped()).toEqual([
      `${name} skipped durable messages 4 to 4, which the store no longer has`,
    ])
    await answer(channel.push("publish", { body: "7" }))
    await waitFor(() => seen.length === 6)
    expect(seen).toEqual(["1", "2", "3", "5", "6", "7"])

    const room = socket.channel(topic("gap"))
    await join(room)
    await answer(channel.push("publish_silently", { body: "8", forget: true }))
    room.push("kill_transport")
    await waitFor(() => skipped().length === 2)
    expect(skipped()).toEqual([
      `${name} skipped durable messages 4 to 4, which the store no longer has`,
      `${name} skipped durable messages 8 to 8, which the store no longer has`,
    ])
    await answer(channel.push("publish", { body: "9" }))
    await waitFor(() => seen.length === 7)
    expect(seen).toEqual(["1", "2", "3", "5", "6", "7", "9"])
  })

  test("a store that numbers afresh is read from its start, and one read before from where the client got to", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(durableTopic("epochs"), {})
    const seen = updates(channel)
    await join(channel)
    await answer(channel.push("publish", { body: "1" }))
    await answer(channel.push("publish", { body: "2" }))
    await waitFor(() => seen.length === 2)

    await answer(channel.push("reset"))
    channel.push("kill_transport")
    await waitFor(() => channel.state !== "joined")
    await waitFor(() => channel.state === "joined")
    await answer(channel.push("publish", { body: "other 1" }))
    await waitFor(() => seen.length === 3)

    await answer(channel.push("restore"))
    channel.push("kill_transport")
    await waitFor(() => channel.state !== "joined")
    await waitFor(() => channel.state === "joined")
    await answer(channel.push("publish", { body: "3" }))
    await waitFor(() => seen.length === 4)
    expect(seen).toEqual(["1", "2", "other 1", "3"])
  })
})

test("a channel the server joins without phx_durable is a plain Phoenix channel: its pushes are sent as they are and time out", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const room = socket.channel(topic("plain"))
  const joining = join(room)
  const echoed = room.push("echo", { word: "early" })
  await joining
  expect(await answer(echoed)).toEqual({ status: "ok", response: { word: "early" } })
  expect(await answer(room.push("echo", { word: "tide" }))).toEqual({
    status: "ok",
    response: { word: "tide" },
  })
  expect(await answer(room.push("slow", { sleep: 200 }, 10))).toEqual({
    status: "timeout",
    response: undefined,
  })
})

test("a channel the server rejoins without phx_durable becomes a plain Phoenix channel", async () => {
  let deploy = "durable"
  const socket = openSocket("/socket", { ...fast, params: () => ({ deploy }) })
  socket.connect()
  const channel = socket.channel(`deploy:${Math.random().toString(36).slice(2)}`)
  expect(await join(channel)).toEqual({ phx_durable: true })

  deploy = "plain"
  await answer(channel.push("kill_transport"))
  await waitFor(() => channel.state !== "joined")
  await waitFor(() => channel.state === "joined")
  expect(await answer(channel.push("echo", { word: "plain" }))).toEqual({
    status: "ok",
    response: { word: "plain" },
  })
})

test("a node reads a Durable Streams stream from its start once while the topic's channel comes and goes, and again once the topic has had no channel for keep_offsets_for since its last leave", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const room = socket.channel(topic("asks"))
  await join(room)
  const name = durableTopic("cold")
  const readsFromStart = async () =>
    (
      (await answer(room.push("count", { key: `durable_streams_read:${name}@-1` }))).response as {
        count: number
      }
    ).count
  const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))
  const joinAndLeave = async () => {
    const channel = socket.channel(name, { stream: "durable-streams" })
    await join(channel)
    await answer(channel.leave())
  }
  const first = socket.channel(name, { stream: "durable-streams" })
  await join(first)
  await answer(first.push("publish", { body: "1" }))
  await answer(first.leave())
  expect(await readsFromStart()).toBe(1)

  await pause(1000)
  await joinAndLeave()
  await pause(1300)
  await joinAndLeave()
  expect(await readsFromStart()).toBe(1)

  await pause(2500)
  await joinAndLeave()
  expect(await readsFromStart()).toBe(2)
})

test("a Memory stream keeps what a joined channel published however long the channel stays idle", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("idle"), {})
  await join(channel)
  await answer(channel.push("publish", { body: "1" }))

  await new Promise((resolve) => setTimeout(resolve, 3000))
  expect(await ledger(channel)).toEqual({ sent: 1 })
})

test("a channel reads through itself only while joined: rejoins the server refuses ask for no read, and the join that succeeds asks for one", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const room = socket.channel(durableTopic("asks"))
  await join(room)
  const name = durableTopic("refused")
  const counts = async () =>
    (await answer(room.push("counts", { topic: name }))).response as {
      reads: number
      refused: number
    }
  let refuse = false
  const channel = socket.channel(name, () => ({ stream: "slow", refuse }))
  const seen = updates(channel)
  await join(channel)
  await expect.poll(async () => (await counts()).reads).toBe(1)

  refuse = true
  channel.push("kill_transport")
  await expect.poll(async () => (await counts()).refused).toBeGreaterThanOrEqual(5)
  expect((await counts()).reads).toBe(1)
  refuse = false
  await waitFor(() => channel.state === "joined")
  await expect.poll(async () => (await counts()).reads).toBe(2)
  await answer(channel.push("publish", { body: "after" }))
  await waitFor(() => seen.length === 1)
  expect(seen).toEqual(["after"])
  expect((await counts()).reads).toBe(2)
})

test("a Memory stream that lost a topic's row gives every read of it one epoch", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("lost"), {})
  await join(channel)
  await answer(channel.push("publish", { body: "1" }))
  await answer(channel.push("reset"))
  const epochOfARead = async () =>
    ((await answer(channel.push("phx_read", { after: 0 }))).response as { epoch: string }).epoch
  const first = await epochOfARead()
  expect(await epochOfARead()).toBe(first)
})

test("a store that numbers afresh while the channel stays joined is read again from its start", async () => {
  const logs: Array<string> = []
  const socket = openSocket("/socket", { ...fast, logger: (_kind, message) => logs.push(message) })
  socket.connect()
  const channel = socket.channel(durableTopic("afresh"), {})
  const seen = updates(channel)
  await join(channel)
  for (const body of ["1", "2"]) await answer(channel.push("publish", { body }))
  await waitFor(() => seen.length === 2)

  await answer(channel.push("reset"))
  for (const body of ["other 1", "other 2", "other 3"])
    await answer(channel.push("publish", { body }))
  await waitFor(() => seen.length === 5)
  expect(seen).toEqual(["1", "2", "other 1", "other 2", "other 3"])
  expect(logs.filter((line) => line.includes("skipped"))).toEqual([])
})

test("a store that numbers afresh before a topic's first message is read once, and again only from where the client got to", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const room = socket.channel(durableTopic("asks"))
  await join(room)
  const name = durableTopic("afresh at the start")
  const reads = async () =>
    ((await answer(room.push("counts", { topic: name }))).response as { reads: number }).reads
  const channel = socket.channel(name, { stream: "slow" })
  const seen = updates(channel)
  await join(channel)
  await expect.poll(reads).toBe(1)
  await new Promise((resolve) => setTimeout(resolve, 500))
  await answer(channel.push("reset"))
  for (const body of ["1", "2"]) await answer(channel.push("publish", { body }))
  await waitFor(() => seen.length === 2)

  channel.push("kill_transport")
  await waitFor(() => channel.state !== "joined")
  await waitFor(() => channel.state === "joined")
  await answer(channel.push("publish", { body: "3" }))
  await waitFor(() => seen.length === 3)
  await new Promise((resolve) => setTimeout(resolve, 300))
  expect(seen).toEqual(["1", "2", "3"])
})

test("a channel joined over Phoenix's V1 serializer gets each durable push as a plain push", async () => {
  const connection = new WebSocket(
    `${phoenixUrl.replace(/^http/, "ws")}/socket/websocket?vsn=1.0.0`,
  )
  const received: Array<{ event: string; payload: unknown }> = []
  connection.onmessage = (message) => received.push(JSON.parse(message.data as string))
  await new Promise((resolve) => (connection.onopen = resolve))
  const name = durableTopic("v1")
  const send = (event: string, payload: unknown, ref: string) =>
    connection.send(JSON.stringify({ topic: name, event, payload, ref, join_ref: "1" }))
  send("phx_join", {}, "1")
  send("publish", { body: "plain" }, "2")
  await waitFor(() => received.some((message) => message.event === "update"))
  connection.close()
  expect(received.find((message) => message.event === "update")?.payload).toEqual({
    body: "plain",
  })
})

test("a phoenix.js client, which joins without phx_durable, gets a plain channel: plain replies and each durable push as a plain push", async () => {
  const name = durableTopic("phoenix.js")
  const client = await phoenixJs(name, {})
  expect(client.joined).toEqual({ status: "ok", response: {} })
  expect(await client.push("durable", {})).toEqual({ status: "ok", response: { durable: false } })
  await client.push("publish", { body: "plain" })
  await waitFor(() => client.received.some(([, , , event]) => event === "update"))
  client.close()
  expect(client.received.find(([, , , event]) => event === "update")).toEqual([
    "1",
    null,
    name,
    "update",
    { body: "plain" },
  ])
})

test("on MongoDB a plain channel's durable pushes append past a durable join's fence, the durable channel still appends after them, and the durable client gets all with nothing skipped", async () => {
  const logs: Array<string> = []
  const socket = openSocket("/socket", { ...fast, logger: (_kind, message) => logs.push(message) })
  socket.connect()
  const name = durableTopic("plain-after-fence")
  const channel = socket.channel(name, { stream: "mongo" })
  const seen = updates(channel)
  await join(channel)

  const client = await phoenixJs(name, { stream: "mongo" })
  expect(client.joined).toEqual({ status: "ok", response: {} })
  expect(await client.push("publish", { body: "plain 1" })).toEqual({ status: "ok", response: {} })
  expect(await client.push("publish", { body: "plain 2" })).toEqual({ status: "ok", response: {} })
  client.close()
  expect((await answer(channel.push("publish", { body: "durable" }))).status).toBe("ok")
  await waitFor(() => seen.length === 3)
  expect(seen).toEqual(["plain 1", "plain 2", "durable"])
  expect(logs.filter((line) => line.includes("skipped"))).toEqual([])
})

test("a push in another epoch whose number is next in line ends the read, and what that epoch kept before it is delivered", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("epoch gap"), {})
  const seen = updates(channel)
  await join(channel)
  await answer(channel.push("publish", { body: "1" }))
  await waitFor(() => seen.length === 1)

  await answer(channel.push("reset"))
  await answer(channel.push("publish_silently", { body: "other 1" }))
  await answer(channel.push("publish", { body: "other 2" }))
  await waitFor(() => seen.length === 3)
  expect(seen).toEqual(["1", "other 1", "other 2"])
})

test("a read the server refuses is logged and asked again", async () => {
  const logs: Array<string> = []
  const socket = openSocket("/socket", { ...fast, logger: (_kind, message) => logs.push(message) })
  socket.connect()

  const name = durableTopic("unreadable")
  const channel = socket.channel(name, { stream: "unreadable" })
  await join(channel)
  await waitFor(() => logs.filter((line) => line === `${name} could not read after 0`).length >= 2)
  expect(channel.state).toBe("joined")
})

test("a durable request on a channel joined without durable messages, or a read the store does not serve, is invalid", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const invalid = { status: "error", response: { reason: "invalid" } }
  const plain = await phoenixJs(durableTopic("plain"), {})
  expect(await plain.push("phx_read", { after: 0 })).toEqual(invalid)
  expect(await plain.push("phx_reader", {})).toEqual(invalid)
  expect(await plain.push("action", { body: "1" }, 1)).toEqual(invalid)
  plain.close()

  const durable = socket.channel(durableTopic("durable"), {})
  await join(durable)
  expect(await answer(durable.push("phx_read", { after: -1 }))).toEqual(invalid)
  const elsewhere = socket.channel(durableTopic("s2"), { stream: "s2" })
  await join(elsewhere)
  expect(await answer(elsewhere.push("phx_read", { after: 0 }))).toEqual(invalid)
})

test("an S2 command record takes a number the reader passes on to the next message", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("trimmed"), { stream: "s2" })
  const seen = updates(channel)
  await join(channel)
  expect((await answer(channel.push("trim_nothing"))).status).toBe("ok")
  await answer(channel.push("publish", { body: "after" }))
  await waitFor(() => seen.length === 1)
  expect(seen).toEqual(["after"])
  expect(await ledger(channel)).toEqual({ sent: 3 })
})

test("on MongoDB a join's fence takes no number a client sees, so rejoins with and without messages between skip nothing", async () => {
  const logs: Array<string> = []
  const socket = openSocket("/socket", { ...fast, logger: (_kind, message) => logs.push(message) })
  socket.connect()
  const channel = socket.channel(durableTopic("unseen-fence"), { stream: "mongo" })
  const seen = updates(channel)
  await join(channel)
  const room = socket.channel(topic("unseen-fence"))
  await join(room)
  await answer(channel.push("publish", { body: "one" }))
  await waitFor(() => seen.length === 1)
  room.push("kill_transport")
  await waitFor(() => channel.state !== "joined")
  await waitFor(() => channel.state === "joined")
  room.push("kill_transport")
  await waitFor(() => channel.state !== "joined")
  await waitFor(() => channel.state === "joined")
  await answer(channel.push("publish", { body: "two" }))
  await waitFor(() => seen.length === 2)
  expect(seen).toEqual(["one", "two"])
  expect(logs.filter((line) => line.includes("skipped"))).toEqual([])
})

test("on MongoDB an append by the process of a join a later join replaced is refused, and the channel goes on", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("fenced"), { stream: "mongo" })
  await join(channel)
  const room = socket.channel(topic("fenced"))
  await join(room)
  const fence = ((await answer(channel.push("fence"))).response as { fence: string }).fence
  expect((await answer(channel.push("append_fenced", { fence }))).response).toEqual({
    appended: 1,
  })

  room.push("kill_transport")
  await waitFor(() => channel.state !== "joined")
  await waitFor(() => channel.state === "joined")
  expect((await answer(channel.push("fence"))).response).not.toEqual({ fence })
  expect((await answer(channel.push("append_fenced", { fence }))).response).toEqual({
    refused: `Mongo refused an append to ${channel.topic}: a later join replaced this channel`,
  })
  expect(await answer(channel.push("action", { body: "after" }))).toEqual({
    status: "ok",
    response: { body: "after" },
  })
})

test("on S2 an append carrying the fencing token of a join a later join replaced is refused, and the channel goes on", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("fenced"), { stream: "s2" })
  await join(channel)
  const room = socket.channel(topic("fenced"))
  await join(room)
  const fence = ((await answer(channel.push("fence"))).response as { fence: string }).fence
  expect((await answer(channel.push("append_fenced", { fence }))).response).toEqual({
    appended: 2,
  })

  room.push("kill_transport")
  await waitFor(() => channel.state !== "joined")
  await waitFor(() => channel.state === "joined")
  expect((await answer(channel.push("fence"))).response).not.toEqual({ fence })
  expect((await answer(channel.push("append_fenced", { fence }))).response).toEqual({
    refused: "fencing_token_mismatch",
  })
  expect(await answer(channel.push("action", { body: "after" }))).toEqual({
    status: "ok",
    response: { body: "after" },
  })
  expect(await ledger(channel)).toEqual({ sent: 3 })
})
