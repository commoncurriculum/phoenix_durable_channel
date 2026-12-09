import type { ReplyStatus } from "./push"

export class Reply<Ok = unknown, Failure = unknown> {
  private last: { status: ReplyStatus; response: unknown } | null = null
  private readonly hooks: Array<{
    status: ReplyStatus
    callback: (response: never) => void
  }> = []

  receive(status: "ok", callback: (response: Ok) => void): this
  receive(status: "error", callback: (response: Failure) => void): this
  receive(status: ReplyStatus, callback: (response: unknown) => void): this
  receive(status: ReplyStatus, callback: (response: never) => void): this {
    if (this.last?.status === status) callback(this.last.response as never)
    this.hooks.push({ status, callback })
    return this
  }

  answer(status: ReplyStatus, response: unknown): void {
    this.last = { status, response }
    for (const hook of this.hooks) if (hook.status === status) hook.callback(response as never)
  }
}
