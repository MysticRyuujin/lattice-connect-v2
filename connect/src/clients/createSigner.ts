import mqtt, { IClientOptions, IClientPublishOptions, MqttClient } from "mqtt"
import bs58 from "bs58"
import crypto from 'crypto'
import { EventEmitter, once } from "node:events"
import type { Logger } from "../core"

/** The broker calls the signer makes. An MQTT client satisfies it. */
export interface BrokerClient {
  on(event: "message", listener: (topic: string, payload: Buffer) => void): unknown
  subscribeAsync(topic: string, opts: { qos: 1 }): Promise<unknown>
  publishAsync(topic: string, message: Buffer, opts: IClientPublishOptions): Promise<unknown>
  unsubscribeAsync(topic: string): Promise<unknown>
}

export type SignerResult =
  | { kind: "answered", payload: string }
  | { kind: "timedOut" }
  | { kind: "abandoned" }

export interface Signer {
  /** Abort 'caller' when the caller disconnects. A request that is not published yet is then dropped. */
  sendForApproval: (payload: Buffer, deviceId: string, requestId: string, caller?: AbortSignal) => Promise<SignerResult>,
}

const DEVICE_TIMEOUT_MS = 120000

const publishTopic = (deviceId: string, requestId: string) => `to_agent/${deviceId}/request/${requestId}`
const subscribeTopic = (deviceId: string, requestId: string) => `from_agent/${deviceId}/response/${requestId}`
const replyKey = (deviceId: string, requestId: string) => deviceId + requestId

/** Connects to the broker on the Lattice1, retrying for as long as the relay runs. */
export function connectBroker(config: IClientOptions, logger?: Logger): MqttClient {
  const client = mqtt.connect({
    clientId: `lattice-${bs58.encode(crypto.randomBytes(8)).slice(6).toUpperCase()}`,
    // mqtt v5 stops retrying after a refused CONNACK unless this is set; v4 kept retrying.
    reconnectOnConnackError: true,
    ...config
  })
  // The smoke test waits for "MQTT client connected" before it sends requests.
  client.on("connect", () => logger?.info(".: [!] MQTT client connected"))
  client.on("reconnect", () => logger?.info(".: [!] MQTT client reconnecting..."))
  client.on("disconnect", () => logger?.info(".: [!] MQTT client disconnected"))
  client.on("error", error => logger?.info(`.: [!] MQTT client error: ${reason(error)}`))
  return client
}

/** A refused connection can be an AggregateError, which has a code but no message. */
function reason(error: unknown): string {
  if (!(error instanceof Error)) return String(error)
  return error.message || (error as NodeJS.ErrnoException).code || error.name
}

export function createSigner(client: BrokerClient, logger?: Logger, timeoutMs = DEVICE_TIMEOUT_MS): Signer {
  const replies = new EventEmitter()

  client.on("message", (topic, payload) => {
    const [, deviceId, , requestId] = topic.split('/')
    logger?.info(`.: [!] MQTT client received: ${JSON.stringify({
      topic,
      deviceId,
      requestId,
      payload: `${payload.length} bytes`
    })}`)
    replies.emit(replyKey(deviceId, requestId), payload.toString('hex'))
  })

  return {
    sendForApproval: (payload, deviceId, requestId, caller) =>
      relay({ client, replies, logger, timeoutMs }, payload, deviceId, requestId, caller)
  }
}

interface RelayContext {
  client: BrokerClient,
  replies: EventEmitter,
  logger?: Logger,
  timeoutMs: number,
}

async function relay({ client, replies, logger, timeoutMs }: RelayContext, payload: Buffer, deviceId: string, requestId: string, caller?: AbortSignal): Promise<SignerResult> {
  logger?.info(`.: [a] Processing request: ${JSON.stringify({
    deviceId,
    requestId,
    payload: `${payload.length} bytes`
  })}`)

  const responseTopic = subscribeTopic(deviceId, requestId)
  // Listen before publishing: the device can reply before the publish is acknowledged.
  const listener = listenForReply(replies, replyKey(deviceId, requestId))
  let deadline: Deadline | undefined

  try {
    await client.subscribeAsync(responseTopic, { qos: 1 })
    // The subscribe can wait for a stalled broker. Do not prompt the device for a caller that left.
    if (caller?.aborted) {
      logger?.info(`.: [!] Request dropped, the caller left: ${JSON.stringify({ deviceId, requestId })}`)
      return { kind: "abandoned" }
    }
    const published = client.publishAsync(publishTopic(deviceId, requestId), payload, {
      qos: 1,
      retain: false,
      dup: false
    }).then(() => undefined)

    // A reply that arrives first answers the request, even if the acknowledgement is lost.
    let result = await Promise.race([listener.reply, published])
    if (!result) {
      // The timeout starts only after the publish, so a request that the broker
      // has not accepted yet cannot time out and then reach the device later.
      deadline = startDeadline(timeoutMs)
      logger?.info(`.: [?] Awaiting approval (with timeout: ${timeoutMs}ms)...`)
      result = await Promise.race([listener.reply, deadline.timedOut])
    }
    logOutcome(logger, result, deviceId, requestId)
    return result
  } catch (error) {
    logger?.info(`.: [!] Error: ${JSON.stringify({ deviceId, requestId, reason: reason(error) })}`)
    throw error
  } finally {
    deadline?.cancel()
    listener.stop()
    // Cleanup only, so it must not change or delay the outcome. While the broker is
    // offline the client queues the unsubscribe until it reconnects.
    void client.unsubscribeAsync(responseTopic).catch(error =>
      logger?.info(`.: [!] Unsubscribe failed: ${JSON.stringify({ responseTopic, reason: reason(error) })}`)
    )
  }
}

function listenForReply(replies: EventEmitter, key: string) {
  const listening = new AbortController()
  const reply = once(replies, key, { signal: listening.signal })
    .then(([hex]): SignerResult => ({ kind: "answered", payload: hex }))
  // Stopping the listener rejects 'reply'; that is expected and not an error.
  reply.catch(() => undefined)
  return { reply, stop: () => listening.abort() }
}

interface Deadline {
  timedOut: Promise<SignerResult>,
  cancel: () => void,
}

function startDeadline(ms: number): Deadline {
  let timer: NodeJS.Timeout | undefined
  const timedOut = new Promise<SignerResult>(res => {
    timer = setTimeout(() => res({ kind: "timedOut" }), ms)
  })
  return { timedOut, cancel: () => clearTimeout(timer) }
}

function logOutcome(logger: Logger | undefined, result: SignerResult, deviceId: string, requestId: string) {
  if (result.kind === "timedOut") {
    logger?.info(`.: [!] Request timed out: ${JSON.stringify({ deviceId, requestId })}`)
  } else if (result.kind === "answered") {
    logger?.info(`.: [b] Responding with: ${JSON.stringify({ deviceId, requestId, payload: `${result.payload.length / 2} bytes` })}`)
  }
}
