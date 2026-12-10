import type { ReplyStatus } from "./push"

type ResponseFor<Ok, Failure> = {
  ok: Ok
  error: Failure
  timeout: undefined
}

export class Reply<Ok = unknown, Failure = unknown> {
  private last: { status: ReplyStatus; response: unknown } | null = null
  private readonly hooks: {
    [S in ReplyStatus]: Array<(response: ResponseFor<Ok, Failure>[S]) => void>
  } = { ok: [], error: [], timeout: [] }

  receive<S extends ReplyStatus>(
    status: S,
    callback: (response: ResponseFor<Ok, Failure>[S]) => void,
  ): this {
    this.hooks[status].push(callback)
    if (this.last?.status === status) callback(this.last.response as ResponseFor<Ok, Failure>[S])
    return this
  }

  answer(status: ReplyStatus, response: unknown): void {
    this.last = { status, response }
    if (status === "ok") for (const hook of this.hooks.ok) hook(response as Ok)
    else if (status === "error") for (const hook of this.hooks.error) hook(response as Failure)
    else for (const hook of this.hooks.timeout) hook(undefined)
  }
}
