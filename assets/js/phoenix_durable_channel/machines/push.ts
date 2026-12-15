import { assign, emit, setup } from "xstate"
import { sleep, type Data } from "../actors"

export type ReplyStatus = "ok" | "error" | "timeout"
export type PushState = "buffered" | "sent" | ReplyStatus | "closed" | "cancelled"

type PushEvent =
  | { type: "SEND"; ref: string; durable: boolean }
  | { type: "CANCEL" }
  | { type: "REPLY"; status: string; response: unknown }
  | { type: "CONNECTION_LOST" }
  | { type: "CHANNEL_CLOSED" }

export type PushEmitted =
  { type: "finished"; status: ReplyStatus; response: unknown } | { type: "cancelled" }

const keepResponse = {
  type: "keepResponse",
  params: ({ event }: { event: Extract<PushEvent, { type: "REPLY" }> }) => event.response,
} as const

const sent = {
  type: "sent",
  params: ({ event }: { event: Extract<PushEvent, { type: "SEND" }> }) => ({
    ref: event.ref,
    durable: event.durable,
  }),
} as const

export const pushMachine = setup({
  types: {
    context: {} as Data<{
      timeout: number
      durable: boolean
      ref: string | null
      response: unknown
    }>,
    input: {} as { timeout: number; durable: boolean },
    events: {} as PushEvent,
    emitted: {} as PushEmitted,
    tags: {} as PushState,
  },
  actors: { sleep },
  guards: {
    isDurable: ({ context }) => context.durable,
    isOk: ({ event }) => event.type === "REPLY" && event.status === "ok",
  },
  actions: {
    keepResponse: assign((_, response: unknown) => ({ response })),
    sent: assign((_, params: { ref: string; durable: boolean }) => params),
    finish: emit(({ context }, status: ReplyStatus) => ({
      type: "finished" as const,
      status,
      response: context.response,
    })),
  },
}).createMachine({
  id: "push",
  context: ({ input }) => ({
    timeout: input.timeout,
    durable: input.durable,
    ref: null,
    response: undefined,
  }),
  initial: "buffered",
  on: { CHANNEL_CLOSED: ".closed" },
  states: {
    buffered: {
      tags: "buffered",
      entry: assign({ ref: null }),
      invoke: {
        src: "sleep",
        input: ({ context }) => ({ ms: context.durable ? null : context.timeout }),
        onDone: "timeout",
      },
      on: {
        SEND: { target: "sent", actions: sent },
      },
      initial: "unsent",
      states: {
        unsent: { on: { CANCEL: "#push.cancelled" } },
        resending: {},
      },
    },
    sent: {
      tags: "sent",
      invoke: {
        src: "sleep",
        input: ({ context }) => ({ ms: context.durable ? null : context.timeout }),
        onDone: "timeout",
      },
      on: {
        REPLY: [
          { guard: "isOk", target: "ok", actions: keepResponse },
          { target: "error", actions: keepResponse },
        ],
        CONNECTION_LOST: [
          { guard: "isDurable", target: "buffered.resending" },
          { target: "timeout" },
        ],
      },
    },
    ok: { type: "final", tags: "ok", entry: { type: "finish", params: "ok" } },
    error: { type: "final", tags: "error", entry: { type: "finish", params: "error" } },
    timeout: { type: "final", tags: "timeout", entry: { type: "finish", params: "timeout" } },
    closed: { type: "final", tags: "closed", entry: { type: "finish", params: "timeout" } },
    cancelled: { type: "final", tags: "cancelled", entry: emit({ type: "cancelled" as const }) },
  },
})
