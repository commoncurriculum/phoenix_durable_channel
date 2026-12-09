import type { ReplyStatus } from "./push"

export class ReplyError<Failure = unknown> extends Error {
  constructor(
    readonly status: Exclude<ReplyStatus, "ok">,
    readonly response: Failure,
  ) {
    super(`reply ${status}: ${JSON.stringify(response)}`)
    this.name = "ReplyError"
  }
}

export interface Answer<Ok, Failure> extends PromiseLike<Ok> {
  receive(status: "ok", callback: (response: Ok) => void): this
  receive(status: "error", callback: (response: Failure) => void): this
  receive(status: ReplyStatus, callback: (response: unknown) => void): this
}

export function settle<Ok, Failure, A = Ok, B = never>(
  answer: Answer<Ok, Failure>,
  onOk?: ((value: Ok) => A | PromiseLike<A>) | null,
  onFail?: ((reason: unknown) => B | PromiseLike<B>) | null,
): Promise<A | B> {
  return new Promise<Ok>((resolve, reject) => {
    answer
      .receive("ok", resolve)
      .receive("error", (response) => reject(new ReplyError<Failure>("error", response)))
      .receive("timeout", (response) => reject(new ReplyError("timeout", response)))
  }).then(onOk, onFail)
}

export class Reply<Ok = unknown, Failure = unknown> implements Answer<Ok, Failure> {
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

  then<A = Ok, B = never>(
    onOk?: ((value: Ok) => A | PromiseLike<A>) | null,
    onFail?: ((reason: unknown) => B | PromiseLike<B>) | null,
  ): Promise<A | B> {
    return settle(this, onOk, onFail)
  }
}
