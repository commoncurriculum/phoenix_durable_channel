import { createReactive } from "@supergrain/kernel"
import type { Actor } from "xstate"
import { startMachine, tagged } from "./actors"
import { decodePushState } from "./constants"
import { pushMachine, type PushState, type ReplyStatus } from "./machines/push"
import { Reply, settle, type Answer } from "./reply"

export type { PushState, ReplyStatus }

export class Push<Ok = unknown, Failure = unknown> implements Answer<Ok, Failure> {
  readonly status: { state: PushState }
  readonly actor: Actor<typeof pushMachine>
  private readonly reply = new Reply<Ok, Failure>()

  constructor(
    readonly event: string,
    readonly payload: unknown,
    timeout: number,
    onFinish: (push: Push) => void,
  ) {
    this.status = createReactive<{ state: PushState }>({ state: "buffered" })
    this.actor = startMachine(
      pushMachine,
      { timeout },
      (snapshot) => {
        this.status.state = tagged(snapshot, decodePushState)
      },
      ({ status, response }) => {
        onFinish(this)
        this.reply.answer(status, response)
      },
    )
  }

  get ref(): string | null {
    return this.actor.getSnapshot().context.ref
  }

  receive(status: "ok", callback: (response: Ok) => void): this
  receive(status: "error", callback: (response: Failure) => void): this
  receive(status: ReplyStatus, callback: (response: unknown) => void): this
  receive(status: ReplyStatus, callback: (response: never) => void): this {
    this.reply.receive(status, callback as (response: unknown) => void)
    return this
  }

  then<A = Ok, B = never>(
    onOk?: ((value: Ok) => A | PromiseLike<A>) | null,
    onFail?: ((reason: unknown) => B | PromiseLike<B>) | null,
  ): Promise<A | B> {
    return settle(this, onOk, onFail)
  }
}
