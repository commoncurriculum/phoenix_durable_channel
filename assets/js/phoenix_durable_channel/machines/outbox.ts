import { assign, emit, enqueueActions, setup } from "xstate"
import { backoff, type Data } from "../actors"

export type OutboxEvent =
  | { type: "JOINED" }
  | { type: "LOST" }
  | { type: "ENQUEUE"; id: number }
  | { type: "SENT" }
  | { type: "CANCEL"; id: number }
  | { type: "TAKEN"; id: number }
  | { type: "NOT_TAKEN" }
  | { type: "STOP" }

export type OutboxEmitted =
  | { type: "send"; id: number; number: number }
  | { type: "taken"; id: number }
  | { type: "rebuffer" }

type OutboxContext = Data<{
  held: ReadonlyArray<number>
  sent: number
  sending: boolean
  taken: number
  tries: number
}>

export const outboxMachine = setup({
  types: {
    context: {} as OutboxContext,
    events: {} as OutboxEvent,
    emitted: {} as OutboxEmitted,
  },
  actors: { waitToRetry: backoff(Number) },
  actions: {
    append: assign(({ context }, id: number) => ({ held: [...context.held, id] })),
    sendNext: enqueueActions(({ context, enqueue }) => {
      const id = context.held[context.sent]
      if (id === undefined) return enqueue.assign({ sending: false })
      enqueue.assign({ sent: context.sent + 1, sending: true })
      enqueue.emit({ type: "send", id, number: context.taken + context.sent + 1 })
    }),
    drop: assign(({ context }, id: number) => {
      const index = context.held.indexOf(id)
      return {
        held: context.held.filter((held) => held !== id),
        sent: index < context.sent ? context.sent - 1 : context.sent,
      }
    }),
    rebuffer: enqueueActions(({ context, enqueue }) => {
      enqueue.emit({ type: "rebuffer" })
      enqueue.assign({ tries: context.tries + 1 })
    }),
  },
}).createMachine({
  id: "outbox",
  context: { held: [], sent: 0, sending: false, taken: 0, tries: 0 },
  initial: "away",
  on: {
    STOP: ".stopped",
    CANCEL: { actions: { type: "drop", params: ({ event }) => event.id } },
  },
  states: {
    away: {
      on: {
        ENQUEUE: { actions: { type: "append", params: ({ event }) => event.id } },
        JOINED: { target: "joined", actions: assign({ taken: 0 }) },
      },
    },
    joined: {
      initial: "ready",
      on: { LOST: { target: "away", actions: [assign({ tries: 0 }), emit({ type: "rebuffer" })] } },
      states: {
        ready: {
          entry: [assign({ sent: 0 }), "sendNext"],
          on: {
            ENQUEUE: [
              {
                guard: ({ context }) => context.sending,
                actions: { type: "append", params: ({ event }) => event.id },
              },
              { actions: [{ type: "append", params: ({ event }) => event.id }, "sendNext"] },
            ],
            SENT: { actions: "sendNext" },
            TAKEN: {
              actions: [
                { type: "drop", params: ({ event }) => event.id },
                assign(({ context }) => ({ taken: context.taken + 1, tries: 0 })),
                emit(({ event }) => ({ type: "taken" as const, id: event.id })),
              ],
            },
            NOT_TAKEN: { target: "backingOff", actions: "rebuffer" },
          },
        },
        backingOff: {
          invoke: {
            src: "waitToRetry",
            input: ({ context }) => ({ tries: context.tries }),
            onDone: "ready",
          },
          on: {
            ENQUEUE: { actions: { type: "append", params: ({ event }) => event.id } },
          },
        },
      },
    },
    stopped: { type: "final" },
  },
})
