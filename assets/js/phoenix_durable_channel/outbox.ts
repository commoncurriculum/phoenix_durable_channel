import type { Actor } from "xstate"
import { backoff, ignore, startMachine } from "./actors"
import { outboxMachine } from "./machines/outbox"
import type { Push } from "./push"
import { isNotTaken } from "./wire"

export class Outbox {
  private readonly actor: Actor<typeof outboxMachine>
  private readonly pushes = new Map<number, Push>()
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
          case "send": {
            const push = this.pushes.get(event.id)
            if (push) this.send(push, event.number)
            this.actor.send({ type: "SENT" })
            return
          }
          case "taken":
            this.pushes.delete(event.id)
            return
          case "rebuffer":
            for (const push of this.pushes.values()) push.actor.send({ type: "CONNECTION_LOST" })
            return
        }
      },
    )
  }

  add(push: Push): void {
    const id = ++this.nextId
    this.pushes.set(id, push)
    this.actor.send({ type: "ENQUEUE", id })
  }

  cancelled(push: Push): void {
    for (const [id, held] of this.pushes) {
      if (held !== push) continue
      this.pushes.delete(id)
      this.actor.send({ type: "CANCEL", id })
      return
    }
  }

  joined(): void {
    this.actor.send({ type: "JOINED" })
  }

  lost(): void {
    this.actor.send({ type: "LOST" })
  }

  drain(): Array<Push> {
    this.actor.send({ type: "STOP" })
    const held = [...this.pushes.values()]
    this.pushes.clear()
    return held
  }

  closed(): void {
    for (const push of this.drain()) push.actor.send({ type: "CHANNEL_CLOSED" })
  }

  receiveReply(ref: string, status: string, response: unknown): boolean {
    for (const [id, push] of this.pushes) {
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
}
