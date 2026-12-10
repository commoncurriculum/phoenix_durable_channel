import { describe, expect, test } from "vitest"
import type { Channel } from "../assets/js/phoenix_durable_channel/channel"
import { LongPoll } from "../assets/js/phoenix_durable_channel/longpoll"
import { Serializer } from "../assets/js/phoenix_durable_channel/serializer"
import { answer, join, nextEvent, openSocket, phoenixUrl, topic, waitFor } from "./support/helpers"

const fast = { rejoinAfterMs: () => 10, reconnectAfterMs: () => 10 }

function durableTopic(name: string): string {
  return `durable:${name}:${Math.random().toString(36).slice(2)}`
}

function updates(channel: Channel): Array<string> {
  const bodies: Array<string> = []
  channel.on("update", (payload) => bodies.push((payload as { body: string }).body))
  return bodies
}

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

describe.each(["memory", "mongo", "s2", "durable-streams"])("with the %s store", (store) => {
  const params = { stream: store }
  const recordsPerJoin = store === "s2" ? 2 : 1

  test("a durable push whose handler stops the channel is answered and recorded", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const name = durableTopic("stop")
    const first = socket.channel(name, params)
    await join(first)
    expect(await answer(first.push("action", { body: "stop" }))).toEqual({
      status: "ok",
      response: { stopped: true },
    })
    await waitFor(() => first.state === "closed")

    const second = socket.channel(name, params)
    await join(second)
    expect(await ledger(second)).toEqual({ received: 1, sent: 1 + 2 * recordsPerJoin })
    expect(await answer(second.push("action", { body: "stop_quietly" }))).toEqual({
      status: "ok",
      response: {},
    })
    await waitFor(() => second.state === "closed")

    const third = socket.channel(name, params)
    await join(third)
    expect(await ledger(third)).toEqual({ received: 3, sent: 3 + 3 * recordsPerJoin })
    expect(await answer(third.push("action", { body: "stop_ok" }))).toEqual({
      status: "ok",
      response: {},
    })
    await waitFor(() => third.state === "closed")

    const fourth = socket.channel(name, params)
    await join(fourth)
    expect(await ledger(fourth)).toEqual({ received: 5, sent: 5 + 4 * recordsPerJoin })
  })

  test("every push and every server message on a durable channel goes once and in order", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(durableTopic("both"), params)
    const seen = updates(channel)
    expect(channel.log).toBeNull()
    await join(channel)

    const first = channel.push("action", { body: "first" })
    const second = channel.push("action", { body: "second" })
    expect(channel.log?.status.pending).toBe(2)
    expect(await answer(first)).toEqual({
      status: "ok",
      response: { body: "first" },
    })
    expect(await answer(second)).toEqual({
      status: "ok",
      response: { body: "second" },
    })
    expect(channel.log?.status.pending).toBe(0)

    expect(await answer(channel.push("action", { body: "refuse" }))).toEqual({
      status: "error",
      response: { reason: "refused" },
    })
    expect(await answer(channel.push("action", { body: "quiet" }))).toEqual({
      status: "ok",
      response: {},
    })
    expect(await answer(channel.push("action", { body: "hibernate" }))).toEqual({
      status: "ok",
      response: {},
    })
    expect(await answer(channel.push("action", { body: "ok" }))).toEqual({
      status: "ok",
      response: {},
    })
    expect(await answer(channel.push("action", { body: "crash" }))).toEqual({
      status: "error",
      response: { reason: "crashed" },
    })
    expect(channel.state).toBe("joined")
    expect(await answer(channel.push("action", { body: "number" }))).toEqual({
      status: "ok",
      response: { number: 8 },
    })
    expect(await ledger(channel)).toEqual({ received: 8, sent: 8 + recordsPerJoin })
    expect((await answer(channel.push("durable"))).response).toEqual({
      durable: true,
    })

    await answer(channel.push("publish", { body: "one" }))
    await answer(channel.push("publish", { body: "two" }))
    await waitFor(() => seen.length === 2)
    expect(seen).toEqual(["one", "two"])

    const fired = nextEvent(channel, "fired")
    channel.push("fire", { hello: "world" })
    expect(await fired).toEqual({ hello: "world" })
  })

  test("a reply lost with the connection is sent again, handled once, and answered the same", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(durableTopic("lost"), params)
    const seen = updates(channel)
    await join(channel)
    await answer(channel.push("publish", { body: "before" }))

    const lost = channel.push("action", { body: "lose_reply" })
    await waitFor(() => channel.state !== "joined")
    const waiting = channel.push("action", { body: "while away" })
    await waitFor(() => channel.state === "joined")

    expect(await answer(lost)).toEqual({ status: "ok", response: {} })
    expect(await answer(waiting)).toEqual({
      status: "ok",
      response: { body: "while away" },
    })

    const refused = channel.push("action", { body: "refuse_and_lose" })
    expect(await answer(refused)).toEqual({
      status: "error",
      response: { reason: "refused" },
    })
    expect(await ledger(channel)).toEqual({ received: 4, sent: 5 + 3 * recordsPerJoin })
    expect(seen).toEqual(["before"])
  })

  test("a sync with no answer is tried again; a durable push and a read die with their channel", async () => {
    const socket = openSocket("/socket", { ...fast, timeout: 100 })
    socket.connect()
    const channel = socket.channel(durableTopic("slow_sync"), { ...params, busy_after_join: true })
    join(channel)
    const action = channel.push("action", { body: "after a slow sync" })
    expect(await answer(action)).toEqual({
      status: "ok",
      response: { body: "after a slow sync" },
    })

    const reading = socket.channel(
      durableTopic("slow_read"),
      { ...params, stream: "slow" },
      { after: 0 },
    )
    const seen = updates(reading)
    await join(reading)
    await answer(reading.leave())
    await new Promise((resolve) => setTimeout(resolve, 400))
    expect(seen).toEqual([])
    expect(reading.state).toBe("closed")
    const afterLeave = reading.push("action", { body: "after leave" })
    expect(await answer(afterLeave)).toEqual({
      status: "timeout",
      response: undefined,
    })
    expect(reading.log?.status.pending).toBe(0)

    const offline = openSocket("/socket", fast)
    const closing = offline.channel(durableTopic("closing"), params)
    closing.join()
    const abandoned = closing.push("action", { body: "never sent" })
    closing.leave()
    expect(await answer(abandoned)).toEqual({
      status: "timeout",
      response: undefined,
    })
    expect(closing.log).toBeNull()
  })

  test("durable messages work over LongPoll", async () => {
    const socket = openSocket("/socket", { ...fast, transport: LongPoll })
    socket.connect()
    const channel = socket.channel(durableTopic("longpoll"), params)
    const seen = updates(channel)
    await join(channel)
    expect(await answer(channel.push("action", { body: "polled" }))).toEqual({
      status: "ok",
      response: { body: "polled" },
    })
    await answer(channel.push("publish", { body: "over longpoll" }))
    await waitFor(() => seen.length === 1)
    expect(seen).toEqual(["over longpoll"])
  })

  test("a message the server could not take is sent again, with the ones after it, in order", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(durableTopic("busy"), params)
    await join(channel)

    const order: Array<string> = []
    const pushes = ["busy_once", "second", "third"].map((body) => {
      const reply = channel.push("action", { body })
      reply.receive("ok", () => order.push(body))
      return reply
    })
    expect(await Promise.all(pushes.map(answer))).toEqual(
      ["busy_once", "second", "third"].map((body) => ({
        status: "ok",
        response: { body },
      })),
    )
    expect(order).toEqual(["busy_once", "second", "third"])
    expect(await ledger(channel)).toEqual({ received: 3, sent: 3 + recordsPerJoin })
  })

  test("a message the old connection's process is still running when the client rejoins runs once", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(durableTopic("lingering"), params)
    await join(channel)
    const room = socket.channel(topic("lingering"))
    await join(room)

    const slow = channel.push("action", { body: "slow" })
    await new Promise((resolve) => setTimeout(resolve, 100))
    room.push("kill_transport")
    expect(await answer(slow)).toEqual({
      status: "ok",
      response: { body: "slow" },
    })
    expect((await answer(channel.push("handled"))).response).toEqual({
      handled: 1,
    })
  })

  test("a late join from a connection the client left replaces its channel, and the client rejoins", async () => {
    const name = durableTopic("late-join")
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(name, params)
    let errors = 0
    channel.onError(() => errors++)
    await join(channel)
    expect(await answer(channel.push("action", { body: "first" }))).toEqual({
      status: "ok",
      response: { body: "first" },
    })

    const late = openSocket("/socket", fast)
    late.connect()
    await join(late.channel(name, params))
    await new Promise<void>((resolve) => late.disconnect(resolve))

    await waitFor(() => errors === 1)
    const after = channel.push("action", { body: "after" })
    expect(await answer(after)).toEqual({
      status: "ok",
      response: { body: "after" },
    })
    expect(channel.state).toBe("joined")
  })

  test("a durable push that reaches a replaced channel's connection after it stopped is sent again", async () => {
    const name = durableTopic("unmatched")
    let held: Array<() => void> | null = null
    const socket = openSocket("/socket", {
      ...fast,
      decode: (raw, callback) =>
        Serializer.decode(raw, (message) => {
          if (held) held.push(() => callback(message))
          else callback(message)
        }),
    })
    socket.connect()
    const channel = socket.channel(name, params)
    await join(channel)

    held = []
    const late = openSocket("/socket", fast)
    late.connect()
    await join(late.channel(name, params))
    await new Promise<void>((resolve) => late.disconnect(resolve))

    const crossing = channel.push("action", { body: "crossing" })
    await new Promise((resolve) => setTimeout(resolve, 200))
    const release = held
    held = null
    for (const deliver of release) deliver()

    expect(await answer(crossing)).toEqual({
      status: "ok",
      response: { body: "crossing" },
    })
  })

  test("a channel joined without durable messages appends no count, so a durable join after it counts on however many it appended", async () => {
    const name = durableTopic("plain-count")
    const socket = openSocket("/socket", fast)
    socket.connect()
    const durable = socket.channel(name, params)
    await join(durable)
    expect(await answer(durable.push("action", { body: "first" }))).toEqual({
      status: "ok",
      response: { body: "first" },
    })
    await answer(durable.leave())

    const plain = await phoenixJs(name, params)
    for (const body of Array.from({ length: 40 }, (_, index) => `plain ${index}`))
      await plain.push("publish", { body })
    await plain.push("phx_leave", {})
    plain.close()

    const again = socket.channel(name, params)
    await join(again)
    expect(await ledger(again)).toMatchObject({ received: 1 })
  })

  test("durable messages are all sent at once and answered in order", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(durableTopic("window"), params)
    await join(channel)
    let most = 0
    channel.log?.actor.subscribe((snapshot) => {
      const inFlight = snapshot.context.queue.filter((entry) => entry.sent !== null).length
      most = Math.max(most, inFlight)
    })
    const bodies = Array.from({ length: 41 }, (_, index) => String(index + 1))
    const replies = bodies.map((body) => channel.push("action", { body }))
    expect(await Promise.all(replies.map(answer))).toEqual(
      bodies.map((body) => ({ status: "ok", response: { body } })),
    )
    expect(most).toBe(41)
    expect(await ledger(channel)).toEqual({ received: 41, sent: 41 + recordsPerJoin })
  })
})

describe.each(["memory", "mongo"])("reading from %s", (store) => {
  const params = { stream: store }

  test("a reconnecting client gets what was published while it was away", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(durableTopic("away"), params)
    const seen = updates(channel)
    await join(channel)
    await answer(channel.push("publish", { body: "1" }))
    await waitFor(() => seen.length === 1)

    channel.push("kill_transport")
    await waitFor(() => channel.state !== "joined")
    await waitFor(() => channel.state === "joined")
    await answer(channel.push("publish_silently", { body: "2" }))
    channel.push("kill_transport")
    await waitFor(() => channel.state !== "joined")
    await waitFor(() => seen.length === 2)
    expect(seen).toEqual(["1", "2"])
  })

  test("`after` resumes from a number the app saved, and the first read starts from now", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const name = durableTopic("after")
    const earlier = socket.channel(name, params)
    await join(earlier)
    for (const body of ["1", "2", "3"]) await answer(earlier.push("publish_silently", { body }))
    await answer(earlier.leave())

    const fresh = socket.channel(name, { ...params, greet: true })
    const freshSeen = updates(fresh)
    await join(fresh)
    await waitFor(() => freshSeen.length === 1)
    expect(freshSeen).toEqual(["welcome"])
    await answer(fresh.leave())

    const resumed = socket.channel(name, params, { after: 2 })
    const resumedSeen = updates(resumed)
    await join(resumed)
    await waitFor(() => resumedSeen.length === 3)
    expect(resumedSeen).toEqual(["2", "3", "welcome"])
  })

  test("a read of more than a page gets every message, in order", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(durableTopic("pages"), params)
    const seen = updates(channel)
    await join(channel)
    await answer(channel.push("publish_many_silently", { count: 1201 }))
    await answer(channel.push("publish", { body: "last" }))
    await waitFor(() => seen.length === 1202)
    expect(seen).toEqual([...Array.from({ length: 1201 }, (_, index) => index + 1), "last"])
  })
})

describe("with the memory store, whose kept messages and replies the test app can drop", () => {
  test("a gap is fetched, and what the server no longer has is skipped, logged and told to the channel's phx_skipped", async () => {
    const logs: Array<string> = []
    const socket = openSocket("/socket", {
      ...fast,
      logger: (_kind, message) => logs.push(message),
    })
    socket.connect()
    const name = durableTopic("gap")
    const channel = socket.channel(name, {})
    const seen = updates(channel)
    const skipped: Array<unknown> = []
    channel.on("phx_skipped", (payload) => skipped.push(payload))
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
    expect(logs).toContain(`${name} skipped durable messages 8 to 8, which the store no longer has`)
    expect(skipped).toEqual([{ after: 7, next: 9 }])
    await answer(channel.push("publish", { body: "7" }))
    await waitFor(() => seen.length === 6)
    expect(seen).toEqual(["1", "2", "3", "5", "6", "7"])

    const room = socket.channel(topic("gap"))
    await join(room)
    await answer(channel.push("publish_silently", { body: "8", forget: true }))
    room.push("kill_transport")
    await waitFor(() => skipped.length === 2)
    expect(skipped).toEqual([
      { after: 7, next: 9 },
      { after: 15, next: 17 },
    ])
    await answer(channel.push("publish", { body: "9" }))
    await waitFor(() => seen.length === 7)
    expect(seen).toEqual(["1", "2", "3", "5", "6", "7", "9"])
  })

  test("a ledger reset while its channel lives keeps the channel's count; the next join starts both directions from the ledger's numbers", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(durableTopic("reset"), {})
    const seen = updates(channel)
    await join(channel)
    await answer(channel.push("publish", { body: "1" }))
    await answer(channel.push("publish", { body: "2" }))
    await answer(channel.push("action", { body: "1" }))
    await waitFor(() => seen.length === 2)

    await answer(channel.push("reset"))
    expect(await answer(channel.push("action", { body: "2" }))).toEqual({
      status: "ok",
      response: { body: "2" },
    })
    expect(await ledger(channel)).toEqual({ received: 5, sent: 2 })

    const room = socket.channel(topic("reset"))
    await join(room)
    await answer(channel.push("reset"))
    room.push("kill_transport")
    await waitFor(() => channel.state !== "joined")
    await waitFor(() => channel.state === "joined")
    expect(await answer(channel.push("action", { body: "after" }))).toEqual({
      status: "ok",
      response: { body: "after" },
    })
    await answer(channel.push("publish", { body: "1 again" }))
    await waitFor(() => seen.length === 3)
    expect(seen).toEqual(["1", "2", "1 again"])
    expect(await ledger(channel)).toEqual({ received: 9, sent: 5 })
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

test("a channel the server joins without phx_durable is a plain Phoenix channel: its pushes are sent as they are and nothing is logged", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const room = socket.channel(topic("plain"))
  const joining = join(room)
  const echoed = room.push("echo", { word: "early" })
  await joining
  expect(room.log).toBeNull()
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
  const counts: Array<number> = []
  const joinAndLeave = async () => {
    const channel = socket.channel(name, { stream: "durable-streams" })
    await join(channel)
    const { received } = (await answer(channel.push("ledger"))).response as { received: number }
    expect(received).toBe((counts.at(-1) ?? received - 1) + 1)
    counts.push(received)
    await answer(channel.leave())
  }
  const first = socket.channel(name, { stream: "durable-streams" })
  await join(first)
  await answer(first.push("action", { body: "1" }))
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

test("a durable push the server handled is answered reply_lost once the client has read past where its answer was, when the store forgot it", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("forgotten"), {})
  await join(channel)
  const forgotten = channel.push("action", { body: "lose_and_forget_reply" })
  expect(await answer(forgotten)).toEqual({ status: "error", response: { reason: "reply_lost" } })
  const later = channel.push("action", { body: "later" })
  expect(await answer(later)).toEqual({ status: "ok", response: { body: "later" } })
  expect(await ledger(channel)).toEqual({ received: 2, sent: 4 })
})

test("a durable push whose answer the client skipped while joined is answered reply_lost", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("skipped-answer"), {})
  let skips = 0
  channel.on("phx_skipped", () => skips++)
  await join(channel)
  const skipped = channel.push("action", { body: "skip_and_forget_reply" })
  expect(await answer(skipped)).toEqual({ status: "error", response: { reason: "reply_lost" } })
  expect(skips).toBe(1)
  expect(channel.state).toBe("joined")
  const later = channel.push("action", { body: "later" })
  expect(await answer(later)).toEqual({ status: "ok", response: { body: "later" } })
  expect(await ledger(channel)).toEqual({ received: 2, sent: 4 })
})

test("a Memory stream keeps what a joined channel received however long the channel stays idle", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("idle"), {})
  await join(channel)
  await answer(channel.push("action", { body: "1" }))

  await new Promise((resolve) => setTimeout(resolve, 3000))
  expect(await ledger(channel)).toMatchObject({ received: 1 })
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
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("afresh"), {})
  const seen = updates(channel)
  const skipped: Array<unknown> = []
  channel.on("phx_skipped", (payload) => skipped.push(payload))
  await join(channel)
  for (const body of ["1", "2"]) await answer(channel.push("publish", { body }))
  await waitFor(() => seen.length === 2)

  await answer(channel.push("reset"))
  for (const body of ["other 1", "other 2", "other 3"])
    await answer(channel.push("publish", { body }))
  await waitFor(() => seen.length === 5)
  expect(seen).toEqual(["1", "2", "other 1", "other 2", "other 3"])
  expect(skipped).toEqual([])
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

test("a live read past the stream's last number ends on a message from another epoch, and delivers it", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const room = socket.channel(durableTopic("asks"))
  await join(room)
  const name = durableTopic("afresh ahead")
  const reads = async () =>
    ((await answer(room.push("counts", { topic: name }))).response as { reads: number }).reads
  const channel = socket.channel(name, { stream: "slow" }, { after: 3 })
  const seen = updates(channel)
  await join(channel)
  await expect.poll(reads).toBe(1)
  await new Promise((resolve) => setTimeout(resolve, 500))

  await answer(channel.push("reset"))
  await answer(channel.push("publish", { body: "other 1" }))
  await waitFor(() => seen.length === 1)
  expect(seen).toEqual(["other 1"])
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

test("a live message at or before an `after` beyond the stream's last number is ignored, costs no read, and the next one is delivered", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const room = socket.channel(durableTopic("asks"))
  await join(room)
  const name = durableTopic("ahead")
  const reads = async () =>
    ((await answer(room.push("counts", { topic: name }))).response as { reads: number }).reads
  const channel = socket.channel(name, { stream: "slow" }, { after: 4 })
  const seen = updates(channel)
  await join(channel)
  await expect.poll(reads).toBe(1)
  await new Promise((resolve) => setTimeout(resolve, 500))

  const publisher = socket.channel(topic("publisher"))
  await join(publisher)
  await answer(publisher.push("publish_to", { topic: name, bodies: ["1", "2", "3", "4"] }))
  await waitFor(() => seen.length === 1)
  expect(seen).toEqual(["4"])
  expect(await reads()).toBe(1)
})

test("an `after` that is not a whole number of 0 or more is refused when the channel is made; a read the server refuses is logged and asked again", async () => {
  const logs: Array<string> = []
  const socket = openSocket("/socket", { ...fast, logger: (_kind, message) => logs.push(message) })
  socket.connect()
  for (const after of [-1, 1.5, Number.NaN])
    expect(() => socket.channel(durableTopic("after"), {}, { after })).toThrow(
      `after ${after}, which is not a whole number of 0 or more`,
    )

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
  expect(await plain.push("phx_sync", {})).toEqual(invalid)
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

test("an S2 command record at the stream's tail leaves the count where the last message put it", async () => {
  const name = durableTopic("trimmed")
  const params = { stream: "s2" }
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(name, params)
  await join(channel)
  expect(await answer(channel.push("action", { body: "first" }))).toEqual({
    status: "ok",
    response: { body: "first" },
  })
  expect((await answer(channel.push("trim_nothing"))).status).toBe("ok")
  await answer(channel.leave())

  const again = socket.channel(name, params)
  await join(again)
  expect(await ledger(again)).toEqual({ received: 2, sent: 7 })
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
    appended: 4,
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
  expect(await ledger(channel)).toEqual({ received: 5, sent: 10 })
})

test("a join whose count record another append beat reads the stream again and counts after it", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("contended"), { stream: "contended" })
  const seen = updates(channel)
  await join(channel)
  await waitFor(() => seen.length === 1)
  expect(seen).toEqual(["between"])
  expect(await ledger(channel)).toEqual({ received: 0, sent: 2 })
  expect(await answer(channel.push("action", { body: "first" }))).toEqual({
    status: "ok",
    response: { body: "first" },
  })
  expect(await ledger(channel)).toEqual({ received: 2, sent: 4 })
})

test("the count is read from the newest message that has one, past S2 reads cut short by size", async () => {
  const name = durableTopic("large")
  const params = { stream: "s2" }
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(name, params)
  await join(channel)
  await answer(channel.push("action", { body: "first" }))
  await answer(channel.push("publish_large"))
  await answer(channel.push("publish_large"))
  expect(await answer(channel.push("action", { body: "second" }))).toEqual({
    status: "ok",
    response: { body: "second" },
  })
  await answer(channel.leave())

  const again = socket.channel(name, params)
  await join(again)
  expect(await ledger(again)).toEqual({ received: 4, sent: 10 })
})

test("push_durable refuses phx_reply, the event of a reply, and the push that asked for it is answered crashed", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("reserved"), {})
  const seen = updates(channel)
  await join(channel)
  expect(await answer(channel.push("publish_event", { event: "phx_reply" }))).toEqual({
    status: "error",
    response: { reason: "crashed" },
  })
  expect(channel.state).toBe("joined")
  await answer(channel.push("publish", { body: "after" }))
  await waitFor(() => seen.length === 1)
  expect(seen).toEqual(["after"])
})

test("a phx_reply in the stream that is not an answer is logged and passed, and the read goes on", async () => {
  const logged: unknown[][] = []
  const socket = openSocket("/socket", {
    ...fast,
    logger: (...entry: unknown[]) => logged.push(entry),
  })
  socket.connect()
  const channel = socket.channel(durableTopic("malformed-reply"), {})
  const seen = updates(channel)
  await join(channel)
  await answer(channel.push("append_unpushed", { event: "phx_reply", payload: { body: "app" } }))
  await waitFor(() => seen.length === 1)
  expect(seen).toEqual(["after"])
  expect(logged).toContainEqual([
    "channel",
    `${channel.topic} passed a phx_reply that is not an answer`,
    { body: "app" },
  ])
  expect(await answer(channel.push("action", { body: "later" }))).toEqual({
    status: "ok",
    response: { body: "later" },
  })
})
