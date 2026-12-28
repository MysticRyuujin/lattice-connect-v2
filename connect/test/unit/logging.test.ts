import { test } from "node:test"
import assert from "node:assert/strict"
import { once } from "node:events"
import { createServer, AddressInfo } from "node:net"
import { PassThrough } from "node:stream"
import { pinoHttp } from "pino-http"
import { BrokerClient, connectBroker, createSigner } from "../../src/clients/createSigner"

/** The logger the relay uses, writing to memory. pino drops arguments that its message has no placeholder for. */
function captureLogs() {
  const stream = new PassThrough()
  let output = ""
  stream.on("data", chunk => { output += chunk })
  return { logger: pinoHttp({}, stream).logger, output: () => output }
}

test("a failed request logs its IDs and the reason", async () => {
  const logs = captureLogs()
  const client: BrokerClient = {
    on: () => undefined,
    subscribeAsync: async () => { throw new Error("connection closed") },
    publishAsync: async () => undefined,
    unsubscribeAsync: async () => { throw new Error("unsubscribe refused") },
  }

  await assert.rejects(createSigner(client, logs.logger).sendForApproval(Buffer.from([1]), "dev1", "req1"))
  await new Promise(setImmediate)
  assert.match(logs.output(), /Processing request.*dev1.*req1/)
  assert.match(logs.output(), /Error.*connection closed/)
  assert.match(logs.output(), /Unsubscribe failed.*unsubscribe refused/)
})

test("a refused broker connection logs the reason", async () => {
  // Take a free port, then close it, so that the connection is refused.
  const server = createServer().listen(0, "127.0.0.1")
  await once(server, "listening")
  const { port } = server.address() as AddressInfo
  server.close()
  await once(server, "close")

  const logs = captureLogs()
  const client = connectBroker({ host: "127.0.0.1", port, protocol: "mqtt" }, logs.logger)
  // Not once(): it rejects when the client emits "error".
  await new Promise<void>(resolve => client.on("close", resolve))
  await client.endAsync(true)
  assert.match(logs.output(), /MQTT client error.*ECONNREFUSED/)
})
