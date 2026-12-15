import { createReactive } from "@supergrain/kernel"
import type { Actor } from "xstate"
import { backoff, startMachine, tagged } from "./actors"
import { CHANNEL_EVENTS, decodeChannelState, type ChannelState } from "./constants"
import { Outbox } from "./outbox"
import { Reader } from "./reader"
import { channelMachine, type ChannelEmitted } from "./machines/channel"
import { Push } from "./push"
import { Reply } from "./reply"
import type { Message } from "./serializer"
import type { ReaderFactory } from "./stream"
import type { Tracing } from "./tracing"
import type { Params } from "./url"
import { decodeReply, isDurableJoinReply } from "./wire"

export type ChannelHandle = Pick<Channel, "topic" | "isMember" | "leave">

export interface ChannelSocket {
  timeout: number
  readonly tracing: Tracing
  readonly establishedConnections: number
  isConnected(): boolean
  makeRef(): string
  push(message: Message): void
  rejoinAfterMs(tries: number): number
  remove(channel: ChannelHandle): void
  log(kind: string, message: string, data?: unknown): void
}

export interface ChannelOptions {
  readers?: Record<string, ReaderFactory>
  after?: number
}

export interface ChannelEvent {
  params: unknown
  result: unknown
  error?: unknown
}

export interface ChannelSchema {
  join: { params: Params; result: unknown; error?: unknown }
  events: Record<string, ChannelEvent>
  pushes: Record<string, unknown>
}

type NonNeverKey<T> = {
  [K in keyof T]: [T[K]] extends [never] ? never : K
}[keyof T]
export type EventName<S extends ChannelSchema> = NonNeverKey<S["events"]> & string
export type Failure<Answerable> =
  Required<Answerable> extends { error: infer Response } ? Response : unknown
export type Optional<P, Rest extends Array<unknown>> = {} extends P
  ? [payload?: P, ...rest: Partial<Rest>]
  : [payload: P, ...rest: Partial<Rest>]
export type JoinArgs<S extends ChannelSchema> = Optional<
  S["join"]["params"] | (() => S["join"]["params"]),
  [options: ChannelOptions]
>
type Handler<Payload> = (payload: Payload, ref?: string | null, joinRef?: string | null) => void
type Pushes<S extends ChannelSchema> = {
  [K in NonNeverKey<S["pushes"]>]: S["pushes"][K]
}
type Lifecycle = {
  [CHANNEL_EVENTS.close]: unknown
  [CHANNEL_EVENTS.error]: unknown
}
type Received<S extends ChannelSchema> = Pushes<S> &
  Lifecycle & {
    [CHANNEL_EVENTS.skipped]: { after: number; next: number }
  }

export type Trigger = (
  event: string,
  payload: unknown,
  ref?: string | null,
  joinRef?: string | null,
) => void

type Binding = {
  event: string
  ref: number
  callback: Handler<never>
}

const isDurablePush = (event: string, payload: unknown): boolean =>
  !event.startsWith("phx_") && !(payload instanceof ArrayBuffer)

export class Channel<S extends ChannelSchema = ChannelSchema> {
  readonly status: { state: ChannelState }
  readonly actor: Actor<typeof channelMachine>
  readonly joinPush = new Reply<S["join"]["result"], Failure<S["join"]>>()
  private durable: { reader: Reader; outbox: Outbox } | null = null
  private readonly options: ChannelOptions
  private readonly params: () => Params
  private readonly bindings: Array<Binding> = []
  private bindingRef = 0
  private readonly pushes = new Set<Push>()
  private readonly leavePush = new Reply()

  constructor(
    readonly topic: string,
    params: S["join"]["params"] | (() => S["join"]["params"]),
    readonly socket: ChannelSocket,
    options: ChannelOptions = {},
  ) {
    if (options.after !== undefined && !(Number.isInteger(options.after) && options.after >= 0))
      throw new Error(
        `tried to read '${topic}' after ${options.after}, which is not a whole number of 0 or more`,
      )
    this.params = typeof params === "function" ? params : () => params
    this.options = options
    this.status = createReactive<{ state: ChannelState }>({ state: "closed" })
    this.actor = startMachine(
      channelMachine.provide({
        actors: { waitToRejoin: backoff((tries) => socket.rejoinAfterMs(tries)) },
      }),
      {
        timeout: socket.timeout,
        connection: socket.isConnected() ? socket.establishedConnections : null,
      },
      (snapshot) => {
        this.status.state = tagged(snapshot, decodeChannelState)
      },
      (event) => this.handle(event),
    )
  }

  get state(): ChannelState {
    return this.status.state
  }

  get timeout(): number {
    return this.actor.getSnapshot().context.timeout
  }

  joinRef(): string | null {
    return this.actor.getSnapshot().context.joinRef
  }

  isJoining(): boolean {
    return this.state === "joining"
  }

  isJoined(): boolean {
    return this.state === "joined"
  }

  isErrored(): boolean {
    return this.state === "errored"
  }

  isLeaving(): boolean {
    return this.state === "leaving"
  }

  isClosed(): boolean {
    return this.state === "closed"
  }

  join(timeout = this.timeout): Reply<S["join"]["result"], Failure<S["join"]>> {
    if (this.actor.getSnapshot().status === "done") {
      throw new Error(`tried to join '${this.topic}', which was left or replaced`)
    }
    if (!this.actor.getSnapshot().matches("unjoined")) {
      throw new Error(
        "tried to join multiple times. 'join' can only be called a single time per channel instance",
      )
    }
    this.actor.send({ type: "JOIN", timeout })
    return this.joinPush
  }

  leave(timeout = this.timeout): Reply {
    if (this.actor.getSnapshot().status === "done") {
      const left = new Reply()
      left.answer("ok", {})
      return left
    }
    this.actor.send({ type: "LEAVE", timeout })
    return this.leavePush
  }

  push<E extends EventName<S>>(
    event: E,
    ...args: Optional<S["events"][E]["params"], [timeout: number]>
  ): Push<S["events"][E]["result"], Failure<S["events"][E]>>
  push(event: string, payload: unknown = {}, timeout: number = this.timeout): Push {
    if (this.actor.getSnapshot().matches("unjoined")) {
      throw new Error(
        `tried to push '${event}' to '${this.topic}' before joining. Use channel.join() before pushing events`,
      )
    }
    return this.enqueue(event, this.socket.tracing.inject(payload), timeout)
  }

  on<P extends keyof Received<S> & string>(event: P, callback: Handler<Received<S>[P]>): number {
    return this.bind(event, callback)
  }

  off(event: keyof Received<S> & string, ref?: number): void {
    for (const binding of this.bindings.filter(
      (binding) => binding.event === event && (ref === undefined || binding.ref === ref),
    )) {
      this.bindings.splice(this.bindings.indexOf(binding), 1)
    }
  }

  onClose(callback: (reason: unknown) => void): number {
    return this.bind(CHANNEL_EVENTS.close, callback)
  }

  onError(callback: (reason: unknown) => void): number {
    return this.bind(CHANNEL_EVENTS.error, callback)
  }

  onMessage(
    _event: string,
    payload: unknown,
    _ref?: string | null,
    _joinRef?: string | null,
  ): unknown {
    return payload
  }

  canPush(): boolean {
    return this.socket.isConnected() && this.state === "joined"
  }

  isMember(message: Message): boolean {
    if (this.topic !== message.topic) return false
    if (message.join_ref !== null && message.join_ref !== this.joinRef()) {
      this.socket.log("channel", "dropping outdated message", message)
      return false
    }
    return true
  }

  receiveMessage(message: Message): void {
    if (this.durable !== null) {
      if (message.event === CHANNEL_EVENTS.reader)
        return this.durable.reader.published(message.payload)
      if (message.number !== undefined)
        return this.durable.reader.message(
          message.number,
          message.event,
          message.payload,
          message.epoch,
        )
    }
    switch (message.event) {
      case CHANNEL_EVENTS.reply:
        return this.receiveReply(message.ref, message.payload)
      case CHANNEL_EVENTS.error:
        return this.actor.send({ type: "SERVER_ERROR", reason: message.payload })
      case CHANNEL_EVENTS.close:
        return this.actor.send({ type: "SERVER_CLOSE", reason: message.payload })
      default:
        return this.trigger(message.event, message.payload, message.ref, message.join_ref)
    }
  }

  socketOpened(connection: number): void {
    this.actor.send({ type: "SOCKET_OPEN", connection })
  }

  socketClosed(connection: number): void {
    this.actor.send({ type: "SOCKET_CLOSED", connection })
  }

  joinEncoded(ref: string | null, connection: number): void {
    this.actor.send({ type: "JOIN_ENCODED", ref, connection })
  }

  replace(): void {
    this.actor.send({ type: "REPLACED" })
  }

  private receiveReply(ref: string | null, payload: unknown): void {
    if (ref === null) return
    const { status, response } = decodeReply(payload)
    const { joinRef, leaveRef } = this.actor.getSnapshot().context
    if (ref === joinRef) return this.actor.send({ type: "JOIN_REPLY", ref, status, response })
    if (ref === leaveRef) return this.actor.send({ type: "LEAVE_REPLY", ref })
    if (this.durable?.outbox.receiveReply(ref, status, response)) return
    for (const push of this.pushes) {
      if (push.ref !== ref) continue
      push.actor.send({ type: "REPLY", status, response })
      return
    }
  }

  private settleDurability(durable: boolean): void {
    if (durable && this.durable === null) {
      this.durable = {
        reader: this.newReader(),
        outbox: new Outbox(
          (tries) => this.socket.rejoinAfterMs(tries),
          (push, number) => this.send(push, number),
        ),
      }
    } else if (!durable && this.durable !== null) {
      this.durable.reader.closed()
      for (const push of this.durable.outbox.drain()) this.pushes.add(push)
      this.durable = null
    }
  }

  private newReader(): Reader {
    return new Reader(
      {
        topic: this.topic,
        socket: this.socket,
        push: (event, payload = {}, timeout = this.timeout) =>
          this.enqueue(event, payload, timeout),
        trigger: (event, payload, ref, joinRef) => this.trigger(event, payload, ref, joinRef),
        emit: (event, payload) => this.emit(event, payload),
      },
      this.options.after,
      this.options.readers,
    )
  }

  private bind<Payload>(event: string, callback: Handler<Payload>): number {
    const ref = this.bindingRef++
    this.bindings.push({ event, ref, callback })
    return ref
  }

  private enqueue(event: string, payload: unknown, timeout: number): Push {
    const outbox =
      this.durable !== null && isDurablePush(event, payload) ? this.durable.outbox : null
    const push = new Push(event, payload, timeout, outbox !== null)
    push.actor.subscribe({
      complete: () => {
        this.pushes.delete(push)
        if (push.actor.getSnapshot().hasTag("cancelled")) this.durable?.outbox.cancelled(push)
      },
    })
    if (outbox !== null) {
      outbox.add(push)
      return push
    }
    this.pushes.add(push)
    if (this.canPush()) this.send(push)
    return push
  }

  private trigger(
    event: string,
    payload: unknown,
    ref: string | null = null,
    joinRef: string | null = null,
  ): void {
    this.socket.tracing.process(this.topic, event, payload, () =>
      this.emit(event, payload, ref, joinRef),
    )
  }

  private emit(
    event: string,
    payload: unknown,
    ref: string | null = null,
    joinRef: string | null = null,
  ): void {
    const handled = this.onMessage(event, payload, ref, joinRef)
    for (const binding of [...this.bindings])
      if (binding.event === event)
        binding.callback(handled as never, ref, joinRef ?? this.joinRef())
  }

  private send(push: Push, number?: number): void {
    const ref = this.socket.makeRef()
    push.actor.send({ type: "SEND", ref, durable: number !== undefined })
    this.socket.push({
      topic: this.topic,
      event: push.event,
      payload: push.payload,
      ref,
      join_ref: this.joinRef(),
      ...(number === undefined ? {} : { number }),
    })
  }

  private handle(event: ChannelEmitted): void {
    switch (event.type) {
      case "join": {
        const ref = this.socket.makeRef()
        this.actor.send({ type: "JOIN_SENT", ref })
        return this.socket.push({
          topic: this.topic,
          event: CHANNEL_EVENTS.join,
          payload: {
            ...this.params(),
            phx_durable: true,
            ...(this.durable?.reader.holdsToken() ? { phx_token_held: true } : {}),
          },
          ref,
          join_ref: ref,
        })
      }
      case "leave": {
        const ref = this.socket.makeRef()
        this.actor.send({ type: "LEAVE_SENT", ref })
        return this.socket.push({
          topic: this.topic,
          event: CHANNEL_EVENTS.leave,
          payload: {},
          ref,
          join_ref: event.joinRef,
        })
      }
      case "answerJoin":
        return this.joinPush.answer(event.status, event.response)
      case "answerLeave":
        return this.leavePush.answer(event.status, {})
      case "joined":
        this.settleDurability(isDurableJoinReply(event.response))
        if (this.durable !== null) {
          for (const push of [...this.pushes]) {
            if (!isDurablePush(push.event, push.payload)) continue
            this.pushes.delete(push)
            this.durable.outbox.add(push)
          }
          this.durable.outbox.joined()
        }
        for (const push of this.pushes) this.send(push)
        return this.durable?.reader.joined()
      case "lost":
        this.durable?.reader.lost()
        this.durable?.outbox.lost()
        for (const push of this.pushes) push.actor.send({ type: "CONNECTION_LOST" })
        return
      case "leaving":
        this.durable?.reader.lost()
        this.durable?.outbox.lost()
        for (const push of this.pushes) push.actor.send({ type: "CHANNEL_CLOSED" })
        return
      case "errored":
        return this.emit(CHANNEL_EVENTS.error, event.reason)
      case "closed":
        this.durable?.reader.closed()
        this.durable?.outbox.closed()
        this.durable = null
        for (const push of this.pushes) push.actor.send({ type: "CHANNEL_CLOSED" })
        this.socket.remove(this)
        return this.emit(CHANNEL_EVENTS.close, event.reason)
    }
  }
}
