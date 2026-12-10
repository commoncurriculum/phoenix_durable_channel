import { Effect } from "effect"
import { fromCallback, type Actor } from "xstate"
import { backoff, ignore, startMachine } from "./actors"
import type { ChannelSocket, Trigger } from "./channel"
import { CHANNEL_EVENTS } from "./constants"
import { readerMachine, type ReaderEvent, type ReadingInput } from "./machines/reader"
import type { Push } from "./push"
import {
  builtInReaders,
  type MessageStream,
  type PublishedReader,
  type ReaderFactory,
} from "./stream"
import { decodePublishedReader, decodeReadReply } from "./wire"

const unread: MessageStream = { read: () => ignore }

export interface ReaderChannel {
  readonly topic: string
  readonly socket: ChannelSocket
  push(event: string, payload?: unknown, timeout?: number): Push
  trigger: Trigger
  emit(event: string, payload: unknown): void
}

export class Reader {
  private readonly reader: Actor<typeof readerMachine>
  private readonly readers: Record<string, ReaderFactory>

  constructor(
    private readonly channel: ReaderChannel,
    after: number | undefined,
    readers: Record<string, ReaderFactory> | undefined,
  ) {
    const { socket } = channel
    this.readers = { ...builtInReaders, ...readers }
    this.reader = startMachine(
      readerMachine.provide({
        actors: {
          reading: fromCallback<ReaderEvent, ReadingInput, ReaderEvent>(({ input, sendBack }) =>
            this.streamFor(input.published).read(input.from, {
              deliver: (message) => sendBack({ type: "MESSAGE", message }),
              passed: (number) => sendBack({ type: "PASSED", number }),
              reached: (resume) => sendBack({ type: "REACHED", resume }),
              failed: () => sendBack({ type: "FAILED" }),
            }),
          ),
          waitToRead: backoff((tries) => socket.rejoinAfterMs(tries)),
        },
      }),
      { after: after ?? null },
      ignore,
      (event) => {
        switch (event.type) {
          case "deliver":
            return channel.trigger(event.message.event, event.message.payload)
          case "skipped":
            socket.log(
              "channel",
              `${channel.topic} skipped durable messages ${event.after + 1} to ${event.next - 1}, which the store no longer has`,
            )
            return channel.emit(CHANNEL_EVENTS.skipped, { after: event.after, next: event.next })
          case "read":
            return channel
              .push(CHANNEL_EVENTS.read, { after: event.after }, Infinity)
              .receive("ok", (response) =>
                this.reader.send({
                  type: "READ_REPLY",
                  read: event.read,
                  ...decodeReadReply(response),
                }),
              )
              .receive("error", (response) => {
                socket.log(
                  "channel",
                  `${channel.topic} could not read after ${event.after}`,
                  response,
                )
                this.reader.send({ type: "READ_REFUSED", read: event.read })
              })
        }
      },
    )
  }

  holdsToken(): boolean {
    return this.reader.getSnapshot().context.published.token != null
  }

  joined(): void {
    this.reader.send({ type: "CHANNEL_JOINED" })
  }

  lost(): void {
    this.reader.send({ type: "CHANNEL_LEFT" })
  }

  closed(): void {
    this.reader.send({ type: "STOP" })
  }

  published(payload: unknown): void {
    this.reader.send({ type: "PUBLISHED", reader: decodePublishedReader(payload) })
  }

  message(number: number, event: string, payload: unknown, epoch?: string): void {
    this.reader.send({ type: "MESSAGE", message: { number, event, payload }, epoch })
  }

  private streamFor(published: PublishedReader): MessageStream {
    const factory = this.readers[published.type]
    if (factory !== undefined) return factory(published, (signal) => this.refresh(signal))
    this.channel.socket.log("channel", `no reader for the store "${published.type}"`, published)
    return unread
  }

  private refresh(signal?: AbortSignal): Promise<void> {
    return Effect.runPromise(
      Effect.async<unknown, unknown>((resume) => {
        this.channel
          .push(CHANNEL_EVENTS.reader)
          .receive("ok", (response) => resume(Effect.succeed(response)))
          .receive("error", (response) => resume(Effect.fail(response)))
          .receive("timeout", () => resume(Effect.fail("timeout")))
      }).pipe(
        Effect.tapError((reason) =>
          Effect.sync(() =>
            this.channel.socket.log(
              "channel",
              `${this.channel.topic} could not get a fresh reader`,
              reason,
            ),
          ),
        ),
        Effect.map((response) => this.published(response)),
      ),
      { signal },
    )
  }
}
