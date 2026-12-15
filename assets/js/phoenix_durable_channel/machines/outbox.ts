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
  inFlight: ReadonlyArray<number>
  queued: ReadonlyArray<number>
  taken: number
  tries: number
}>

const without = (ids: ReadonlyArray<number>, id: number) => ids.filter((held) => held !== id)

export const outboxMachine = setup({
  types: {
    context: {} as OutboxContext,
    events: {} as OutboxEvent,
    emitted: {} as OutboxEmitted,
  },
  actors: { waitToRetry: backoff(Number) },
  guards: {
    hasQueued: ({ context }) => context.queued.length > 0,
  },
  actions: {
    append: assign(({ context }, id: number) => ({ queued: [...context.queued, id] })),
    requeue: assign(({ context }) => ({
      queued: [...context.inFlight, ...context.queued],
      inFlight: [],
    })),
    sendNext: enqueueActions(({ context, enqueue }) => {
      const id = context.queued[0]!
      const inFlight = [...context.inFlight, id]
      enqueue.assign({ inFlight, queued: context.queued.slice(1) })
      enqueue.emit({ type: "send", id, number: context.taken + inFlight.length })
    }),
    rebuffer: enqueueActions(({ context, enqueue }) => {
      enqueue.emit({ type: "rebuffer" })
      enqueue.assign({ tries: context.tries + 1 })
    }),
  },
}).createMachine({
  id: "outbox",
  context: { inFlight: [], queued: [], taken: 0, tries: 0 },
  initial: "away",
  on: {
    STOP: ".stopped",
    ENQUEUE: { actions: { type: "append", params: ({ event }) => event.id } },
    CANCEL: {
      actions: assign(({ context, event }) => ({ queued: without(context.queued, event.id) })),
    },
  },
  states: {
    away: {
      on: {
        JOINED: { target: "joined", actions: assign({ taken: 0 }) },
      },
    },
    joined: {
      initial: "ready",
      on: { LOST: { target: "away", actions: [assign({ tries: 0 }), emit({ type: "rebuffer" })] } },
      states: {
        ready: {
          entry: "requeue",
          initial: "checking",
          on: {
            TAKEN: {
              actions: [
                assign(({ context, event }) => ({
                  inFlight: without(context.inFlight, event.id),
                  taken: context.taken + 1,
                  tries: 0,
                })),
                emit(({ event }) => ({ type: "taken" as const, id: event.id })),
              ],
            },
            NOT_TAKEN: { target: "backingOff", actions: "rebuffer" },
          },
          states: {
            checking: {
              always: [{ guard: "hasQueued", target: "sending" }, { target: "idle" }],
            },
            idle: {
              on: {
                ENQUEUE: {
                  target: "sending",
                  actions: { type: "append", params: ({ event }) => event.id },
                },
              },
            },
            sending: {
              entry: "sendNext",
              on: {
                SENT: [
                  { guard: "hasQueued", target: "sending", reenter: true },
                  { target: "idle" },
                ],
              },
            },
          },
        },
        backingOff: {
          invoke: {
            src: "waitToRetry",
            input: ({ context }) => ({ tries: context.tries }),
            onDone: "ready",
          },
        },
      },
    },
    stopped: { type: "final" },
  },
})
