import { Cause, Effect } from "effect"
import type { ReplyStatus } from "./push"

type ResponseFor<Ok, Failure> = {
  ok: Ok
  error: Failure
  timeout: undefined
}

type Waiter = (status: ReplyStatus, response: unknown) => void

export class Reply<Ok = unknown, Failure = unknown> {
  private last: { status: ReplyStatus; response: unknown } | null = null
  private readonly hooks: { [S in ReplyStatus]: Array<(response: unknown) => void> } = {
    ok: [],
    error: [],
    timeout: [],
  }
  private readonly waiters = new Set<Waiter>()

  get effect(): Effect.Effect<Ok, Failure | Cause.TimeoutException> {
    return Effect.async<Ok, Failure | Cause.TimeoutException>((resume) => {
      const settle: Waiter = (status, response) =>
        resume(
          status === "ok"
            ? Effect.succeed(response as Ok)
            : status === "error"
              ? Effect.fail(response as Failure)
              : Effect.fail(new Cause.TimeoutException()),
        )
      if (this.last !== null) return settle(this.last.status, this.last.response)
      const waiter: Waiter = (status, response) => {
        this.waiters.delete(waiter)
        settle(status, response)
      }
      this.waiters.add(waiter)
      return Effect.sync(() => this.waiters.delete(waiter))
    })
  }

  receive<S extends ReplyStatus>(
    status: S,
    callback: (response: ResponseFor<Ok, Failure>[S]) => void,
  ): this {
    this.hooks[status].push(callback as (response: unknown) => void)
    if (this.last?.status === status) callback(this.last.response as ResponseFor<Ok, Failure>[S])
    return this
  }

  answer(status: ReplyStatus, response: unknown): void {
    this.last = { status, response }
    for (const waiter of this.waiters) waiter(status, response)
    for (const hook of this.hooks[status]) hook(status === "timeout" ? undefined : response)
  }
}
