import { Data, Effect, type Scope } from "effect"
import type {
  Channel as PhoenixChannel,
  ChannelSchema,
  EventName,
  Failure,
  JoinArgs,
  Optional,
} from "./channel"
import { CHANNEL_EVENTS } from "./constants"
import {
  Socket as PhoenixSocket,
  type ChannelFor,
  type SocketArgs,
  type SocketSchema,
  type TopicOf,
} from "./socket"

export class JoinError<E = unknown> extends Data.TaggedError("JoinError")<{
  readonly topic: string
  readonly error: E
}> {}

export class JoinTimeout extends Data.TaggedError("JoinTimeout")<{
  readonly topic: string
}> {}

export class PushError<E = unknown> extends Data.TaggedError("PushError")<{
  readonly topic: string
  readonly event: string
  readonly error: E
}> {}

export class PushTimeout extends Data.TaggedError("PushTimeout")<{
  readonly topic: string
  readonly event: string
}> {}

export class ChannelClosed extends Data.TaggedError("ChannelClosed")<{
  readonly topic: string
}> {}

declare const joined: unique symbol

export type Joined<S extends ChannelSchema = ChannelSchema> = PhoenixChannel<S> & {
  readonly [joined]: true
}

type JoinFailure<S extends ChannelSchema> =
  JoinError<Failure<S["join"]>> | JoinTimeout | ChannelClosed

const ended = (channel: PhoenixChannel): boolean => channel.actor.getSnapshot().status === "done"

const leave = (channel: PhoenixChannel): Effect.Effect<void> =>
  Effect.async<void>((resume) => {
    channel
      .leave()
      .receive("ok", () => resume(Effect.void))
      .receive("timeout", () => resume(Effect.void))
  })

export const Socket = {
  connect: <R extends SocketSchema = SocketSchema>(
    endPoint: string,
    ...args: SocketArgs<R>
  ): Effect.Effect<PhoenixSocket<R>, never, Scope.Scope> =>
    Effect.acquireRelease(
      Effect.sync(() => {
        const socket = new PhoenixSocket<R>(endPoint, ...args)
        socket.connect()
        return socket
      }),
      (socket) => Effect.sync(() => socket.disconnect()),
    ),
}

export const Channel = {
  open: <R extends SocketSchema, T extends TopicOf<R>>(
    socket: PhoenixSocket<R>,
    topic: T,
    ...args: JoinArgs<ChannelFor<R, T>>
  ): Effect.Effect<PhoenixChannel<ChannelFor<R, T>>, never, Scope.Scope> =>
    Effect.acquireRelease(
      Effect.sync(() => socket.channel(topic, ...args)),
      leave,
    ),

  join: <S extends ChannelSchema>(
    channel: PhoenixChannel<S>,
    timeout?: number,
  ): Effect.Effect<Joined<S>, JoinFailure<S>> =>
    Effect.suspend(() => {
      const { topic } = channel
      if (ended(channel)) return Effect.fail(new ChannelClosed({ topic }))
      if (channel.status.state === "joined") return Effect.succeed(channel as Joined<S>)
      const answered = Effect.async<Joined<S>, JoinFailure<S>>((resume) => {
        const answering = channel.actor.on("answerJoin", ({ status, response }) => {
          answering.unsubscribe()
          if (status === "ok") resume(Effect.succeed(channel as Joined<S>))
          else if (status === "error")
            resume(Effect.fail(new JoinError({ topic, error: response as Failure<S["join"]> })))
          else resume(Effect.fail(new JoinTimeout({ topic })))
        })
        if (channel.actor.getSnapshot().matches("unjoined")) channel.join(timeout)
        return Effect.sync(() => answering.unsubscribe())
      })
      const closed = Effect.async<never, ChannelClosed>((resume) => {
        const closing = channel.onClose(() => {
          channel.off(CHANNEL_EVENTS.close, closing)
          resume(Effect.fail(new ChannelClosed({ topic })))
        })
        return Effect.sync(() => channel.off(CHANNEL_EVENTS.close, closing))
      })
      return Effect.raceFirst(answered, closed)
    }),

  push: <S extends ChannelSchema, E extends EventName<S>>(
    channel: Joined<S>,
    event: E,
    ...args: Optional<S["events"][E]["params"], [timeout: number]>
  ): Effect.Effect<
    S["events"][E]["result"],
    PushError<Failure<S["events"][E]>> | PushTimeout | ChannelClosed
  > =>
    Effect.async((resume) => {
      const { topic } = channel
      if (ended(channel)) return resume(Effect.fail(new ChannelClosed({ topic })))
      const push = channel.push(event, ...args)
      push
        .receive("ok", (result) => resume(Effect.succeed(result)))
        .receive("error", (error) => resume(Effect.fail(new PushError({ topic, event, error }))))
        .receive("timeout", () =>
          resume(
            Effect.fail(
              push.status.state === "closed"
                ? new ChannelClosed({ topic })
                : new PushTimeout({ topic, event }),
            ),
          ),
        )
      return Effect.sync(() => push.cancel())
    }),
}
