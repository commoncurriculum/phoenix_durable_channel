import { assign, emit, enqueueActions, setup } from "xstate"
import { backoff, type Data } from "../actors"

export type OutboxEvent =
  | { type: "JOINED" }
  | { type: "LOST" }
  | { type: "ENQUEUE"; id: number }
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
    sendAll: enqueueActions(({ context, enqueue }) => {
      for (const [index, id] of context.held.entries())
        enqueue.emit({ type: "send", id, number: context.taken + 1 + index })
    }),
    sendOne: enqueueActions(({ context, enqueue }, id: number) => {
      const held = [...context.held, id]
      enqueue.assign({ held })
      enqueue.emit({ type: "send", id, number: context.taken + held.length })
    }),
    drop: assign(({ context }, id: number) => ({
      held: context.held.filter((held) => held !== id),
    })),
    rebuffer: enqueueActions(({ context, enqueue }) => {
      enqueue.emit({ type: "rebuffer" })
      enqueue.assign({ tries: context.tries + 1 })
    }),
  },
}).createMachine({
  id: "outbox",
  context: { held: [], taken: 0, tries: 0 },
  initial: "away",
  on: { STOP: ".stopped" },
  states: {
    away: {
      on: {
        ENQUEUE: { actions: { type: "append", params: ({ event }) => event.id } },
        CANCEL: { actions: { type: "drop", params: ({ event }) => event.id } },
        JOINED: { target: "joined", actions: assign({ taken: 0 }) },
      },
    },
    joined: {
      initial: "ready",
      on: { LOST: { target: "away", actions: [assign({ tries: 0 }), emit({ type: "rebuffer" })] } },
      states: {
        ready: {
          entry: "sendAll",
          on: {
            ENQUEUE: { actions: { type: "sendOne", params: ({ event }) => event.id } },
            TAKEN: {
              actions: enqueueActions(({ context, event, enqueue }) => {
                enqueue.assign({
                  held: context.held.filter((id) => id !== event.id),
                  taken: context.taken + 1,
                  tries: 0,
                })
                enqueue.emit({ type: "taken", id: event.id })
              }),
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
            CANCEL: { actions: { type: "drop", params: ({ event }) => event.id } },
          },
        },
      },
    },
    stopped: { type: "final" },
  },
})
