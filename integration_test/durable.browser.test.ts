import { effect } from "@supergrain/kernel"
import { describe, expect, onTestFinished, test } from "vitest"
import { LongPoll } from "../assets/js/phoenix_durable_channel/longpoll"
import { Serializer } from "../assets/js/phoenix_durable_channel/serializer"
import {
  answer,
  durableTopic,
  fast,
  join,
  nextEvent,
  openSocket,
  topic,
  updates,
  waitFor,
} from "./support/helpers"

describe.each(["memory", "mongo", "s2", "durable-streams"])("with the %s store", (store) => {
  const params = { stream: store }

  test("a push whose handler stops the channel is answered", async () => {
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
    expect(await answer(second.push("action", { body: "stop_ok" }))).toEqual({
      status: "ok",
      response: {},
    })
    await waitFor(() => second.state === "closed")

    const third = socket.channel(name, params)
    await join(third)
    expect(await answer(third.push("action", { body: "stop_quietly" }))).toEqual({
      status: "ok",
      response: {},
    })
    await waitFor(() => third.state === "closed")
  })

  test("every push and every server message on a durable channel goes once and in order", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(durableTopic("both"), params)
    const seen = updates(channel)
    await join(channel)

    const first = channel.push("action", { body: "first" })
    const second = channel.push("action", { body: "second" })
    expect(await answer(first)).toEqual({
      status: "ok",
      response: { body: "first" },
    })
    expect(await answer(second)).toEqual({
      status: "ok",
      response: { body: "second" },
    })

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

  test("a push whose reply was lost with the connection is sent again after the rejoin and runs again", async () => {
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

    expect(await answer(lost)).toEqual({ status: "ok", response: { body: "lose_reply" } })
    expect(await answer(waiting)).toEqual({
      status: "ok",
      response: { body: "while away" },
    })
    expect((await answer(channel.push("handled"))).response).toEqual({ handled: 2 })

    const refused = channel.push("action", { body: "refuse_and_lose" })
    expect(await answer(refused)).toEqual({
      status: "error",
      response: { reason: "refused" },
    })
    await waitFor(() => seen.length === 1)
    expect(seen).toEqual(["before"])
  })

  test("a push made while joining waits for the join; a push and a read die with their channel", async () => {
    const socket = openSocket("/socket", { ...fast, timeout: 100 })
    socket.connect()
    const channel = socket.channel(durableTopic("slow_sync"), { ...params, busy_after_join: true })
    join(channel)
    const action = channel.push("action", { body: "after a slow join" })
    expect(await answer(action)).toEqual({
      status: "ok",
      response: { body: "after a slow join" },
    })

    const reading = socket.channel(durableTopic("slow_read"), { ...params, stream: "slow" })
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

    const offline = openSocket("/socket", fast)
    const closing = offline.channel(durableTopic("closing"), params)
    closing.join()
    const abandoned = closing.push("action", { body: "never sent" })
    closing.leave()
    expect(await answer(abandoned)).toEqual({
      status: "timeout",
      response: undefined,
    })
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
  })

  test("a push the old connection's process is still running when the client rejoins runs again after it finishes", async () => {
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
      handled: 2,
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

  test("pushes are all sent at once and answered in order", async () => {
    const socket = openSocket("/socket", fast)
    socket.connect()
    const channel = socket.channel(durableTopic("window"), params)
    await join(channel)
    const bodies = Array.from({ length: 41 }, (_, index) => String(index + 1))
    const replies = bodies.map((body) => channel.push("action", { body }))
    expect(replies.map((reply) => reply.status.state)).toEqual(bodies.map(() => "sent"))
    expect(await Promise.all(replies.map(answer))).toEqual(
      bodies.map((body) => ({ status: "ok", response: { body } })),
    )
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

  test("a channel's first read starts from its join", async () => {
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
  }, 60_000)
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

test("a rejoin numbers held pushes from 1 immediately, even after earlier pushes were answered before the drop", async () => {
  const sent: Array<{ body: string; number: number | undefined }> = []
  const socket = openSocket("/socket", {
    ...fast,
    encode: (message, callback) => {
      if (message.event === "action")
        sent.push({ body: (message.payload as { body: string }).body, number: message.number })
      Serializer.encode(message, callback)
    },
  })
  socket.connect()
  const channel = socket.channel(durableTopic("rejoin-numbers"), {})
  await join(channel)

  expect(await answer(channel.push("action", { body: "first" }))).toEqual({
    status: "ok",
    response: { body: "first" },
  })
  const lost = channel.push("action", { body: "lose_reply" })
  await waitFor(() => channel.state !== "joined")
  const waiting = channel.push("action", { body: "while away" })

  expect(await answer(lost)).toEqual({ status: "ok", response: { body: "lose_reply" } })
  expect(await answer(waiting)).toEqual({ status: "ok", response: { body: "while away" } })
  expect(sent).toEqual([
    { body: "first", number: 1 },
    { body: "lose_reply", number: 2 },
    { body: "lose_reply", number: 1 },
    { body: "while away", number: 2 },
  ])
})

test("binary payloads on a durable channel go as plain pushes without breaking numbering", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("binary"), {})
  const joined = join(channel)
  const earlyBinary = answer(channel.push("echo_binary", new Uint8Array([1, 2, 3]).buffer))
  await joined
  const earlyReply = await earlyBinary
  expect(earlyReply.status).toBe("ok")
  expect([...new Uint8Array(earlyReply.response as ArrayBuffer)]).toEqual([1, 2, 3])

  expect(await answer(channel.push("action", { body: "before" }))).toEqual({
    status: "ok",
    response: { body: "before" },
  })
  const binary = await answer(channel.push("echo_binary", new Uint8Array([7, 8, 9]).buffer))
  expect(binary.status).toBe("ok")
  expect([...new Uint8Array(binary.response as ArrayBuffer)]).toEqual([7, 8, 9])
  expect(await answer(channel.push("action", { body: "after" }))).toEqual({
    status: "ok",
    response: { body: "after" },
  })
})

test("a durable push answered with a non-string retry reason is retried in order", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("retry-object"), {})
  await join(channel)

  expect(await answer(channel.push("action", { body: "busy_object" }))).toEqual({
    status: "ok",
    response: { body: "busy_object" },
  })
})

test("durable pushes made while disconnected wait past their timeout and succeed on rejoin", async () => {
  const socket = openSocket("/socket", {
    timeout: 50,
    reconnectAfterMs: () => 150,
    rejoinAfterMs: () => 10,
  })
  socket.connect()
  const channel = socket.channel(durableTopic("while-away"), {})
  await join(channel)

  channel.push("kill_transport")
  await waitFor(() => channel.state !== "joined")
  const queued = channel.push("action", { body: "while disconnected" }, 50)
  await new Promise((resolve) => setTimeout(resolve, 100))
  expect(queued.status.state).toBe("buffered")
  expect(await answer(queued)).toEqual({
    status: "ok",
    response: { body: "while disconnected" },
  })
})

test("push.cancel() drops a durable push never sent, which is never answered, and leaves a sent one alone", async () => {
  const socket = openSocket("/socket", { reconnectAfterMs: () => 150, rejoinAfterMs: () => 10 })
  socket.connect()
  const channel = socket.channel(durableTopic("cancel"), {})
  const seen = updates(channel)
  await join(channel)

  const sent = channel.push("action", { body: "sent" })
  sent.cancel()
  expect(await answer(sent)).toEqual({ status: "ok", response: { body: "sent" } })

  channel.push("kill_transport")
  await waitFor(() => channel.state !== "joined")
  const cancelled = channel.push("publish", { body: "cancelled" })
  const answers: Array<string> = []
  cancelled
    .receive("ok", () => answers.push("ok"))
    .receive("timeout", () => answers.push("timeout"))
  cancelled.cancel()
  expect(cancelled.status.state).toBe("cancelled")
  await waitFor(() => channel.state === "joined")
  expect(await answer(channel.push("publish", { body: "after" }))).toEqual({
    status: "ok",
    response: {},
  })
  await waitFor(() => seen.length === 1)
  expect(seen).toEqual(["after"])
  expect(answers).toEqual([])
})

test("a durable push made and cancelled while the outbox backs off after a refusal is dropped, and the rest are numbered in order", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("cancel_busy"), {})
  await join(channel)

  const busy = channel.push("action", { body: "busy_once" })
  let cancelled: ReturnType<typeof channel.push> | null = null
  const stop = effect(() => {
    if (busy.status.state !== "buffered" || cancelled !== null) return
    cancelled = channel.push("action", { body: "cancelled" })
    cancelled.cancel()
  })
  const after = channel.push("action", { body: "after" })
  expect(await Promise.all([answer(busy), answer(after)])).toEqual([
    { status: "ok", response: { body: "busy_once" } },
    { status: "ok", response: { body: "after" } },
  ])
  stop()
  expect(cancelled!.status.state).toBe("cancelled")
})

test("pushes held across a deploy rollback to a plain channel time out if unanswered", async () => {
  let deploy = "durable"
  const socket = openSocket("/socket", {
    timeout: 80,
    reconnectAfterMs: () => 50,
    rejoinAfterMs: () => 10,
    params: () => ({ deploy }),
  })
  socket.connect()
  const channel = socket.channel(`deploy:${Math.random().toString(36).slice(2)}`)
  expect(await join(channel)).toEqual({ phx_durable: true })

  const room = socket.channel(topic("rollback"))
  await join(room)
  const sentPush = channel.push("slow", { sleep: 250 }, 80)
  expect(sentPush.status.state).toBe("sent")
  deploy = "plain"
  room.push("kill_transport")
  await waitFor(() => channel.state !== "joined")
  const bufferedPush = channel.push("noreply", {}, 80)
  await waitFor(() => channel.state === "joined")

  expect((await answer(sentPush)).status).toBe("timeout")
  expect((await answer(bufferedPush)).status).toBe("timeout")
})

test("a not_taken push backs off the channel once under jitter and resends all held and new pushes in order", async () => {
  const sent: Array<{ body: string; number: number | undefined }> = []
  const socket = openSocket("/socket", {
    reconnectAfterMs: () => 10,
    rejoinAfterMs: (tries) => 40 * tries + Math.floor(Math.random() * 60),
    encode: (message, callback) => {
      if (message.event === "action")
        sent.push({ body: (message.payload as { body: string }).body, number: message.number })
      Serializer.encode(message, callback)
    },
  })
  socket.connect()
  const channel = socket.channel(durableTopic("jitter-order"), {})
  await join(channel)

  const bodies = ["busy_once", "second", "third", "fourth", "fifth"]
  const replies = bodies.map((body) => channel.push("action", { body }))
  const slowBinary = channel.push("slow_binary", new Uint8Array([1, 2]).buffer)
  expect(slowBinary.status.state).toBe("sent")
  await waitFor(
    () => sent.length === 5 && replies.every((push) => push.status.state === "buffered"),
  )

  const extra = channel.push("action", { body: "sixth" })
  expect(extra.status.state).toBe("buffered")

  expect(await Promise.all([...replies, extra].map(answer))).toEqual(
    [...bodies, "sixth"].map((body) => ({ status: "ok", response: { body } })),
  )
  expect((await answer(slowBinary)).status).toBe("ok")
  expect(sent).toEqual([
    { body: "busy_once", number: 1 },
    { body: "second", number: 2 },
    { body: "third", number: 3 },
    { body: "fourth", number: 4 },
    { body: "fifth", number: 5 },
    { body: "busy_once", number: 1 },
    { body: "second", number: 2 },
    { body: "third", number: 3 },
    { body: "fourth", number: 4 },
    { body: "fifth", number: 5 },
    { body: "sixth", number: 6 },
  ])
})

test("a held push cancelled by a callback while the rejoin sends an earlier one is dropped, and the rest are numbered in order", async () => {
  const sent: Array<{ body: string; number: number | undefined }> = []
  const socket = openSocket("/socket", {
    reconnectAfterMs: () => 300,
    rejoinAfterMs: () => 10,
    encode: (message, callback) => {
      if (message.event === "action")
        sent.push({ body: (message.payload as { body: string }).body, number: message.number })
      Serializer.encode(message, callback)
    },
  })
  socket.connect()
  const channel = socket.channel(durableTopic("cancel_in_flush"), {})
  await join(channel)
  channel.push("kill_transport", {})
  await waitFor(() => channel.state !== "joined")

  const first = channel.push("action", { body: "first" })
  const dropped = channel.push("action", { body: "dropped" })
  const last = channel.push("action", { body: "last" })
  const stop = effect(() => {
    if (first.status.state === "sent") dropped.cancel()
  })
  expect(await Promise.all([answer(first), answer(last)])).toEqual([
    { status: "ok", response: { body: "first" } },
    { status: "ok", response: { body: "last" } },
  ])
  stop()
  expect(dropped.status.state).toBe("cancelled")
  expect(await answer(channel.push("action", { body: "after" }))).toEqual({
    status: "ok",
    response: { body: "after" },
  })
  expect(sent).toEqual([
    { body: "first", number: 1 },
    { body: "last", number: 2 },
    { body: "after", number: 3 },
  ])
})

test("a push whose encode throws during the rejoin does not stall the ones after it, and all are taken in order", async () => {
  const sent: Array<{ body: string; number: number | undefined }> = []
  let thrown = false
  const socket = openSocket("/socket", {
    reconnectAfterMs: () => 300,
    rejoinAfterMs: () => 10,
    encode: (message, callback) => {
      if (message.event === "action") {
        const { body } = message.payload as { body: string }
        if (body === "throws" && !thrown) {
          thrown = true
          throw new Error("encode failed once")
        }
        sent.push({ body, number: message.number })
      }
      Serializer.encode(message, callback)
    },
  })
  const reported: Array<string> = []
  const report = (event: ErrorEvent) => {
    reported.push(event.message)
    event.preventDefault()
  }
  window.addEventListener("error", report)
  onTestFinished(() => window.removeEventListener("error", report))
  socket.connect()
  const channel = socket.channel(durableTopic("throw_in_flush"), {})
  await join(channel)
  channel.push("kill_transport", {})
  await waitFor(() => channel.state !== "joined")

  const pushes = ["first", "throws", "last"].map((body) => channel.push("action", { body }))
  expect(await Promise.all(pushes.map(answer))).toEqual(
    ["first", "throws", "last"].map((body) => ({ status: "ok", response: { body } })),
  )
  await waitFor(() => reported.length > 0)
  expect(reported).toEqual(["Uncaught Error: encode failed once"])
  expect(sent).toEqual([
    { body: "first", number: 1 },
    { body: "last", number: 3 },
    { body: "throws", number: 2 },
    { body: "last", number: 3 },
  ])
})

test("a callback that pushes a replacement and then cancels a held push during the rejoin sends the replacement in its place", async () => {
  const sent: Array<{ body: string; number: number | undefined }> = []
  const socket = openSocket("/socket", {
    reconnectAfterMs: () => 300,
    rejoinAfterMs: () => 10,
    encode: (message, callback) => {
      if (message.event === "action")
        sent.push({ body: (message.payload as { body: string }).body, number: message.number })
      Serializer.encode(message, callback)
    },
  })
  socket.connect()
  const channel = socket.channel(durableTopic("replace_in_flush"), {})
  await join(channel)
  channel.push("kill_transport", {})
  await waitFor(() => channel.state !== "joined")

  const first = channel.push("action", { body: "first" })
  const dropped = channel.push("action", { body: "dropped" })
  const last = channel.push("action", { body: "last" })
  let replacement: ReturnType<typeof channel.push> | null = null
  const stop = effect(() => {
    if (first.status.state !== "sent" || replacement !== null) return
    replacement = channel.push("action", { body: "replacement" })
    dropped.cancel()
  })
  await waitFor(() => replacement !== null)
  expect(await Promise.all([answer(first), answer(last), answer(replacement!)])).toEqual([
    { status: "ok", response: { body: "first" } },
    { status: "ok", response: { body: "last" } },
    { status: "ok", response: { body: "replacement" } },
  ])
  stop()
  expect(dropped.status.state).toBe("cancelled")
  expect(sent).toEqual([
    { body: "first", number: 1 },
    { body: "last", number: 2 },
    { body: "replacement", number: 3 },
  ])
})

test("pushes made by a callback during the rejoin flush, one of them cancelled, are numbered after the held ones without a gap", async () => {
  const sent: Array<{ body: string; number: number | undefined }> = []
  const socket = openSocket("/socket", {
    reconnectAfterMs: () => 300,
    rejoinAfterMs: () => 10,
    encode: (message, callback) => {
      if (message.event === "action")
        sent.push({ body: (message.payload as { body: string }).body, number: message.number })
      Serializer.encode(message, callback)
    },
  })
  socket.connect()
  const channel = socket.channel(durableTopic("push_cancel_in_flush"), {})
  await join(channel)
  channel.push("kill_transport", {})
  await waitFor(() => channel.state !== "joined")

  const first = channel.push("action", { body: "first" })
  let kept: ReturnType<typeof channel.push> | null = null
  const stop = effect(() => {
    if (first.status.state !== "sent" || kept !== null) return
    const cancelled = channel.push("action", { body: "cancelled" })
    kept = channel.push("action", { body: "kept" })
    cancelled.cancel()
  })
  await waitFor(() => kept !== null)
  expect(await Promise.all([answer(first), answer(kept!)])).toEqual([
    { status: "ok", response: { body: "first" } },
    { status: "ok", response: { body: "kept" } },
  ])
  stop()
  expect(await answer(channel.push("action", { body: "after" }))).toEqual({
    status: "ok",
    response: { body: "after" },
  })
  expect(sent).toEqual([
    { body: "first", number: 1 },
    { body: "kept", number: 2 },
    { body: "after", number: 3 },
  ])
})

test("a ref-less phx_reply frame from the server is ignored without answering or dropping durable pushes", async () => {
  const socket = openSocket("/socket", fast)
  socket.connect()
  const channel = socket.channel(durableTopic("null-reply"), {})
  await join(channel)

  expect(await answer(channel.push("push_null_reply", {}))).toEqual({
    status: "ok",
    response: { pushed: true },
  })
  expect(await answer(channel.push("action", { body: "after" }))).toEqual({
    status: "ok",
    response: { body: "after" },
  })
})
