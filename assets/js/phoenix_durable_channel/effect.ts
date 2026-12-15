import { Data, Deferred, Effect, Exit, FiberId, type Scope } from "effect"
import type {
  Channel as PhoenixChannel,
  ChannelSchema,
  EventName,
  Failure,
  Handler,
  JoinArgs,
  Optional,
  Received,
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

type JoinFailure<S extends ChannelSchema> =
  JoinError<Failure<S["join"]>> | JoinTimeout | ChannelClosed

const leave = (channel: PhoenixChannel): Effect.Effect<void> =>
  Effect.async<void>((resume) => {
    channel
      .leave()
      .receive("ok", () => resume(Effect.void))
      .receive("timeout", () => resume(Effect.void))
  })

export class Socket<R extends SocketSchema = SocketSchema> {
  private constructor(private readonly socket: PhoenixSocket<R>) {}

  static connect<R extends SocketSchema = SocketSchema>(
    endPoint: string,
    ...args: SocketArgs<R>
  ): Effect.Effect<Socket<R>, never, Scope.Scope> {
    return Effect.acquireRelease(
      Effect.sync(() => {
        const socket = new PhoenixSocket<R>(endPoint, ...args)
        socket.connect()
        return new Socket(socket)
      }),
      ({ socket }) => Effect.sync(() => socket.disconnect()),
    )
  }

  get status(): PhoenixSocket<R>["status"] {
    return this.socket.status
  }

  join<T extends TopicOf<R>>(
    topic: T,
    ...args: JoinArgs<ChannelFor<R, T>>
  ): Effect.Effect<Channel<ChannelFor<R, T>>, JoinFailure<ChannelFor<R, T>>, Scope.Scope> {
    const opened = Effect.sync(() => {
      const channel = this.socket.channel(topic, ...args)
      const answer = Deferred.unsafeMake<Channel<ChannelFor<R, T>>, JoinFailure<ChannelFor<R, T>>>(
        FiberId.none,
      )
      const settle = (
        exit: Exit.Exit<Channel<ChannelFor<R, T>>, JoinFailure<ChannelFor<R, T>>>,
      ) => {
        channel.off(CHANNEL_EVENTS.close, closing)
        Deferred.unsafeDone(answer, exit)
      }
      const closing = channel.onClose(() => settle(Exit.fail(new ChannelClosed({ topic }))))
      channel
        .join()
        .receive("ok", () => settle(Exit.succeed(new Channel(channel))))
        .receive("error", (error) => settle(Exit.fail(new JoinError({ topic, error }))))
        .receive("timeout", () => settle(Exit.fail(new JoinTimeout({ topic }))))
      return { channel, answer }
    })
    return Effect.uninterruptibleMask((restore) =>
      opened.pipe(
        Effect.flatMap(({ channel, answer }) =>
          restore(Deferred.await(answer)).pipe(
            Effect.onError(() => leave(channel)),
            Effect.tap(() => Effect.addFinalizer(() => leave(channel))),
          ),
        ),
      ),
    )
  }
}

export type { Channel }

class Channel<S extends ChannelSchema = ChannelSchema> {
  constructor(private readonly channel: PhoenixChannel<S>) {}

  get topic(): string {
    return this.channel.topic
  }

  get status(): PhoenixChannel<S>["status"] {
    return this.channel.status
  }

  push<E extends EventName<S>>(
    event: E,
    ...args: Optional<S["events"][E]["params"], [timeout: number]>
  ): Effect.Effect<
    S["events"][E]["result"],
    PushError<Failure<S["events"][E]>> | PushTimeout | ChannelClosed
  > {
    const { channel } = this
    const topic = channel.topic
    const ended = () => channel.isLeaving() || channel.isClosed()
    return Effect.async((resume) => {
      if (ended()) return resume(Effect.fail(new ChannelClosed({ topic })))
      const push = channel.push(event, ...args)
      push
        .receive("ok", (result) => resume(Effect.succeed(result)))
        .receive("error", (error) => resume(Effect.fail(new PushError({ topic, event, error }))))
        .receive("timeout", () =>
          resume(
            Effect.fail(ended() ? new ChannelClosed({ topic }) : new PushTimeout({ topic, event })),
          ),
        )
      return Effect.sync(() => push.cancel())
    })
  }

  on<P extends keyof Received<S> & string>(event: P, callback: Handler<Received<S>[P]>): number {
    return this.channel.on(event, callback)
  }

  off(event: keyof Received<S> & string, ref?: number): void {
    this.channel.off(event, ref)
  }
}
