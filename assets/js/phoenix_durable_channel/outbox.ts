import type { Actor, Subscription } from "xstate"
import { backoff, ignore, startMachine } from "./actors"
import { outboxMachine } from "./machines/outbox"
import type { Push } from "./push"
import { isNotTaken } from "./wire"

type Held = { push: Push; cancelling: Subscription }

export class Outbox {
  private readonly actor: Actor<typeof outboxMachine>
  private readonly held = new Map<number, Held>()
  private nextId = 0

  constructor(
    rejoinAfterMs: (tries: number) => number,
    private readonly send: (push: Push, number: number) => void,
  ) {
    this.actor = startMachine(
      outboxMachine.provide({
        actors: { waitToRetry: backoff((tries) => rejoinAfterMs(tries)) },
      }),
      undefined,
      ignore,
      (event) => {
        switch (event.type) {
          case "send":
            return this.send(this.held.get(event.id)!.push, event.number)
          case "taken":
            this.release(event.id)
            return
          case "rebuffer":
            for (const { push } of this.held.values()) push.actor.send({ type: "CONNECTION_LOST" })
            return
        }
      },
    )
  }

  add(push: Push): void {
    const id = ++this.nextId
    const cancelling = push.actor.on("cancelled", () => {
      this.release(id)
      this.actor.send({ type: "CANCEL", id })
    })
    this.held.set(id, { push, cancelling })
    this.actor.send({ type: "ENQUEUE", id })
  }

  joined(): void {
    this.actor.send({ type: "JOINED" })
  }

  lost(): void {
    this.actor.send({ type: "LOST" })
  }

  drain(): Array<Push> {
    this.actor.send({ type: "STOP" })
    const pushes = [...this.held.values()].map(({ push }) => push)
    for (const id of [...this.held.keys()]) this.release(id)
    return pushes
  }

  closed(): void {
    for (const push of this.drain()) push.actor.send({ type: "CHANNEL_CLOSED" })
  }

  receiveReply(ref: string, status: string, response: unknown): boolean {
    for (const [id, { push }] of this.held) {
      if (push.ref !== ref) continue
      if (status === "error" && isNotTaken(response)) {
        this.actor.send({ type: "NOT_TAKEN" })
        return true
      }
      this.actor.send({ type: "TAKEN", id })
      push.actor.send({ type: "REPLY", status, response })
      return true
    }
    return false
  }

  private release(id: number): void {
    this.held.get(id)!.cancelling.unsubscribe()
    this.held.delete(id)
  }
}
