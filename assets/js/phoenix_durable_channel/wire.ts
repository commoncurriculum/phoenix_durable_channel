import { type } from "arktype"

const Frame = type("string.json.parse").to([
  "string | null",
  "string | null",
  "string",
  "string",
  "unknown",
  "number?",
  "string?",
])

export const decodeFrame = (raw: string) => Frame.assert(raw)

const Reply = type({ "+": "delete", status: "string", response: ["unknown", "=", undefined] })

export const decodeReply = (payload: unknown) => Reply.assert(payload)

const ReadReply = type({ "+": "delete", sent: "number", epoch: "string" })

export const decodeReadReply = (response: unknown) => ReadReply.assert(response)

const NotTaken = type({ phx_not_taken: "unknown" }).or({ reason: "'unmatched topic'" })

export const isNotTaken = (response: unknown) => NotTaken.allows(response)

const PollResponse = type({
  "+": "delete",
  status: "number",
  token: ["string | null", "=", null],
  messages: ["string[]", "=", () => []],
})

export const decodePollResponse = (body: unknown) => PollResponse.assert(body)

const PresenceMeta = type({ phx_ref: "string", "[string]": "unknown" })

const PresenceState = type({
  "[string]": { metas: PresenceMeta.array(), "[string]": "unknown" },
})

export const decodePresenceState = (state: unknown) => PresenceState.assert(state)

const PresenceDiff = type({ "+": "delete", joins: PresenceState, leaves: PresenceState })

export const decodePresenceDiff = (diff: unknown) => PresenceDiff.assert(diff)

const S2Batch = type("string.json.parse").to({
  "+": "delete",
  records: type({
    "+": "delete",
    seq_num: "number",
    headers: [type(["string", "string"]).array(), "=", () => []],
    body: "string",
  }).array(),
})

export const decodeS2Batch = (data: string) => S2Batch.assert(data)

const StreamBody = type("string.json.parse").to({
  "+": "delete",
  event: "string",
  payload: ["unknown", "=", undefined],
})

export const decodeStreamBody = (body: string) => StreamBody.assert(body)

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
  "+": "delete",
  endpoint: "string",
  basin: "string",
  stream: "string",
  token: "string | null",
})

export const decodeS2Reader = (published: unknown) => S2Reader.assert(published)

const DurableStreamsReader = type({
  "+": "delete",
  url: "string",
  token: "string | null",
  last: "number",
  offset: "string",
})

export const decodeDurableStreamsReader = (published: unknown) =>
  DurableStreamsReader.assert(published)

const DurableStreamsData = type("string.json.parse").to(
  type({
    "+": "delete",
    number: "number",
    event: "string",
    payload: ["unknown", "=", undefined],
  }).array(),
)

export const decodeDurableStreamsData = (data: string) => DurableStreamsData.assert(data)

const DurableStreamsControl = type("string.json.parse").to({
  "+": "delete",
  streamNextOffset: "string",
})

export const decodeDurableStreamsControl = (data: string) => DurableStreamsControl.assert(data)
