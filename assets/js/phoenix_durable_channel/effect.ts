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
  ): Effect.Effect<
    Channel<ChannelFor<R, T>>,
    JoinError<Failure<ChannelFor<R, T>["join"]>> | JoinTimeout | ChannelClosed,
    Scope.Scope
  > {
    type Answer = Exit.Exit<
      Channel<ChannelFor<R, T>>,
      JoinError<Failure<ChannelFor<R, T>["join"]>> | JoinTimeout | ChannelClosed
    >
    return Effect.acquireRelease(
      Effect.sync(() => {
        const channel = this.socket.channel(topic, ...args)
        const answer = Deferred.unsafeMake<
          Channel<ChannelFor<R, T>>,
          JoinError<Failure<ChannelFor<R, T>["join"]>> | JoinTimeout | ChannelClosed
        >(FiberId.none)
        const settle = (exit: Answer) => {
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
      }),
      ({ channel }) => leave(channel),
    ).pipe(
      Effect.flatMap(({ channel, answer }) =>
        Deferred.await(answer).pipe(Effect.tapErrorCause(() => leave(channel))),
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
    return Effect.async((resume) => {
      if (channel.isClosed()) return resume(Effect.fail(new ChannelClosed({ topic })))
      const push = channel.push(event, ...args)
      push
        .receive("ok", (result) => resume(Effect.succeed(result)))
        .receive("error", (error) => resume(Effect.fail(new PushError({ topic, event, error }))))
        .receive("timeout", () =>
          resume(
            Effect.fail(
              channel.isClosed() ? new ChannelClosed({ topic }) : new PushTimeout({ topic, event }),
            ),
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
