import { inject, onTestFinished } from "vitest"
import type { Channel, ChannelSchema } from "../../assets/js/phoenix_durable_channel/channel"
import type { Push, ReplyStatus } from "../../assets/js/phoenix_durable_channel/push"
import type { Reply } from "../../assets/js/phoenix_durable_channel/reply"
import {
  Socket,
  type SocketArgs,
  type SocketSchema,
} from "../../assets/js/phoenix_durable_channel/socket"

export const phoenixUrl = inject("phoenixUrl")

export function openSocket<R extends SocketSchema = SocketSchema>(
  path = "/socket",
  ...args: SocketArgs<R>
): Socket<R> {
  const socket = new Socket<R>(`${phoenixUrl}${path}`, ...args)
  onTestFinished(async () => {
    await Promise.all(socket.channels.map((channel) => answer(channel.leave(500))))
    await new Promise<void>((resolve) => socket.disconnect(resolve))
  })
  return socket
}

export async function waitFor(condition: () => boolean, timeout = 5000): Promise<void> {
  const deadline = Date.now() + timeout
  while (!condition()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${condition.toString()}`)
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

export function answer<Ok, Failure>(
  push: Push<Ok, Failure> | Reply<Ok, Failure>,
): Promise<{ status: ReplyStatus; response: Ok | Failure | undefined }> {
  return new Promise((resolve) => {
    push
      .receive("ok", (response) => resolve({ status: "ok", response }))
      .receive("error", (response) => resolve({ status: "error", response }))
      .receive("timeout", (response) => resolve({ status: "timeout", response }))
  })
}

export async function join<S extends ChannelSchema>(
  channel: Channel<S>,
): Promise<S["join"]["result"]> {
  const { status, response } = await answer(channel.join())
  if (status !== "ok") throw new Error(`join ${status}: ${JSON.stringify(response)}`)
  return response as S["join"]["result"]
}

export function nextEvent(channel: Channel, event: string): Promise<unknown> {
  return new Promise((resolve) => {
    const ref = channel.on(event, (payload) => {
      channel.off(event, ref)
      resolve(payload)
    })
  })
}

export function topic(name: string): string {
  return `room:${name}:${Math.random().toString(36).slice(2)}`
}

export const fast = { rejoinAfterMs: () => 10, reconnectAfterMs: () => 10 }

export function durableTopic(name: string): string {
  return `durable:${name}:${Math.random().toString(36).slice(2)}`
}

export function updates(channel: Channel): Array<string> {
  const bodies: Array<string> = []
  channel.on("update", (payload) => bodies.push((payload as { body: string }).body))
  return bodies
}
