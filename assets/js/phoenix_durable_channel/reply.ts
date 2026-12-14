import { Cause, Effect } from "effect"
import type { ReplyStatus } from "./push"

type ResponseFor<Ok, Failure> = {
  ok: Ok
  error: Failure
  timeout: undefined
}

type Listener = (status: ReplyStatus, response: unknown) => void

export class Reply<Ok = unknown, Failure = unknown> {
  private last: { status: ReplyStatus; response: unknown } | null = null
  private readonly listeners = new Set<Listener>()

  get effect(): Effect.Effect<Ok, Failure | Cause.TimeoutException> {
    return Effect.async<Ok, Failure | Cause.TimeoutException>((resume) => {
      const settle: Listener = (status, response) =>
        resume(
          status === "ok"
            ? Effect.succeed(response as Ok)
            : status === "error"
              ? Effect.fail(response as Failure)
              : Effect.fail(new Cause.TimeoutException()),
        )
      if (this.last !== null) return settle(this.last.status, this.last.response)
      const once: Listener = (status, response) => {
        this.listeners.delete(once)
        settle(status, response)
      }
      this.listeners.add(once)
      return Effect.sync(() => this.listeners.delete(once))
    })
  }

  receive<S extends ReplyStatus>(
    status: S,
    callback: (response: ResponseFor<Ok, Failure>[S]) => void,
  ): this {
    const listener: Listener = (answered, response) => {
      if (answered === status) callback(response as ResponseFor<Ok, Failure>[S])
    }
    this.listeners.add(listener)
    if (this.last !== null) listener(this.last.status, this.last.response)
    return this
  }

  answer(status: ReplyStatus, response: unknown): void {
    const settled = status === "timeout" ? undefined : response
    this.last = { status, response: settled }
    for (const listener of [...this.listeners]) listener(status, settled)
  }
}
