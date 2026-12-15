import { createReactive } from "@supergrain/kernel"
import type { Actor } from "xstate"
import { startMachine, tagged } from "./actors"
import { decodePushState } from "./constants"
import { pushMachine, type PushState, type ReplyStatus } from "./machines/push"
import { Reply } from "./reply"

export type { PushState, ReplyStatus }

export class Push<Ok = unknown, Failure = unknown> extends Reply<Ok, Failure> {
  readonly status: { state: PushState }
  readonly actor: Actor<typeof pushMachine>

  constructor(
    readonly event: string,
    readonly payload: unknown,
    timeout: number,
    durable: boolean,
    onFinished: () => void,
    onCancelled: () => void,
  ) {
    super()
    this.status = createReactive<{ state: PushState }>({ state: "buffered" })
    this.actor = startMachine(
      pushMachine,
      { timeout, durable },
      (snapshot) => {
        this.status.state = tagged(snapshot, decodePushState)
      },
      (event) => {
        switch (event.type) {
          case "finished":
            onFinished()
            return this.answer(event.status, event.response)
          case "cancelled":
            return onCancelled()
        }
      },
    )
  }

  get ref(): string | null {
    return this.actor.getSnapshot().context.ref
  }

  cancel(): void {
    this.actor.send({ type: "CANCEL" })
  }
}
