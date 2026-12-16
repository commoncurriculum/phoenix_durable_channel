import { type } from "arktype"

const Frame = type([
  "string | null",
  "string | null",
  "string",
  "string",
  "unknown",
  "number?",
  "string?",
])

export const decodeFrame = (raw: string) => Frame.assert(JSON.parse(raw))

const Reply = type({ status: "string", "response?": "unknown" })

export const decodeReply = (payload: unknown) => Reply.assert(payload)

const ReadReply = type({ sent: "number", epoch: "string" })

export const decodeReadReply = (response: unknown) => {
  const { sent, epoch } = ReadReply.assert(response)
  return { sent, epoch }
}

const NotTaken = type({ phx_not_taken: "unknown" }).or({ reason: "'unmatched topic'" })

export const isNotTaken = (response: unknown) => NotTaken.allows(response)

const PollResponse = type({
  status: "number",
  "token?": "string | null",
  "messages?": "string[]",
})

export const decodePollResponse = (body: unknown) => {
  const { status, token, messages } = PollResponse.assert(body)
  return { status, token: token ?? null, messages: messages ?? [] }
}

const PresenceMeta = type({ phx_ref: "string", "[string]": "unknown" })

const PresenceState = type({
  "[string]": { metas: PresenceMeta.array(), "[string]": "unknown" },
})

export const decodePresenceState = (state: unknown) => PresenceState.assert(state)

const PresenceDiff = type({ joins: PresenceState, leaves: PresenceState })

export const decodePresenceDiff = (diff: unknown) => PresenceDiff.assert(diff)

const S2Batch = type({
  records: type({
    seq_num: "number",
    "headers?": type(["string", "string"]).array(),
    body: "string",
  }).array(),
})

export const decodeS2Batch = (data: string) =>
  S2Batch.assert(JSON.parse(data)).records.map(({ seq_num, headers, body }) => ({
    seq_num,
    headers: headers ?? [],
    body,
  }))

const StreamBody = type({ event: "string", "payload?": "unknown" })

export const decodeStreamBody = (body: string) => StreamBody.assert(JSON.parse(body))

const PublishedReader = type({
  type: "string",
  last: "number",
  "epoch?": "string",
  "token?": "string | null",
  "[string]": "unknown",
})

export type PublishedReader = typeof PublishedReader.infer

export const decodePublishedReader = (payload: unknown) => PublishedReader.assert(payload)

const DurableJoinReply = type({ phx_durable: "true" })

export const isDurableJoinReply = (response: unknown) => DurableJoinReply.allows(response)

const S2Reader = type({
  endpoint: "string",
  basin: "string",
  stream: "string",
  token: "string | null",
})

export const decodeS2Reader = (published: unknown) => S2Reader.assert(published)

const DurableStreamsReader = type({
  url: "string",
  token: "string | null",
  last: "number",
  offset: "string",
})

export const decodeDurableStreamsReader = (published: unknown) =>
  DurableStreamsReader.assert(published)

const DurableStreamsData = type({
  number: "number",
  event: "string",
  "payload?": "unknown",
}).array()

export const decodeDurableStreamsData = (data: string) =>
  DurableStreamsData.assert(JSON.parse(data)).map(({ number, event, payload }) => ({
    number,
    event,
    payload,
  }))

const DurableStreamsControl = type({ streamNextOffset: "string" })

export const decodeDurableStreamsControl = (data: string) =>
  DurableStreamsControl.assert(JSON.parse(data))
