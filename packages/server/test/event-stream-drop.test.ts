import { expect } from "bun:test"
import { NodeHttpServer } from "@effect/platform-node"
import { Bus } from "@opencode/core/bus"
import { InstallationEvent } from "@opencode/schema/installation-event"
import { type Cause, Context, Deferred, Effect, Layer, Logger, Queue, Stream } from "effect"
import { HttpRouter, HttpServer } from "effect/http"
import { createServer } from "node:http"
import { connect } from "node:net"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { it } from "../../core/test/lib/effect"
import { EventFeed } from "../src/event-feed"
import { createRoutes } from "../src/routes"

const authorization = `Basic ${btoa("opencode:secret")}`
const SilentClient = "silent-client"
const EventBytes = 1024 * 1024
const MostEvents = 4 * (EventFeed.SubscriberByteCapacity / EventBytes)
const EventPath = `/api/event?types=${InstallationEvent.UpdateAvailable.type}`
const DropMessage = "Dropped an event stream client that fell behind"

const serve = Effect.gen(function* () {
  const directory = (yield* tmpdirScoped("opencode-event-stream-")).path
  const context = yield* Layer.build(
    createRoutes({
      password: "secret",
      app: { version: "test-version" },
      database: { path: ":memory:" },
      models: { fetch: false },
      config: { directory, project: false, content: "{}" },
      fs: { filewatcher: false },
    }).pipe(Layer.provideMerge(NodeHttpServer.layerHttpServices)),
  )
  const server = createServer()
  const silentClosed = yield* Deferred.make<void>()
  server.on("request", (request) => {
    if (request.headers["user-agent"] !== SilentClient) return
    request.socket.once("close", () => Deferred.doneUnsafe(silentClosed, Effect.void))
  })
  const http = yield* NodeHttpServer.make(() => server, { port: 0, host: "127.0.0.1" })
  yield* Effect.addFinalizer(() => Effect.sync(() => server.closeAllConnections()))
  yield* http
    .serve(Context.get(context, HttpRouter.HttpRouter).asHttpEffect())
    .pipe(Effect.provide(NodeHttpServer.layerHttpServices))
  return {
    base: new URL(HttpServer.formatAddress(http.address)),
    bus: Context.get(context, Bus.Service),
    /** Completes when the server's own end of the silent client's connection closes. */
    silentClosed: Deferred.await(silentClosed),
  }
})

/** Opens the event stream on a raw socket, and reads nothing more once the stream has started. */
const openSilent = Effect.fnUntraced(function* (base: URL) {
  const closed = yield* Deferred.make<void>()
  const socket = yield* Effect.acquireRelease(
    Effect.sync(() => connect(Number(base.port), base.hostname)),
    (socket) => Effect.sync(() => socket.destroy()),
  )
  socket.on("error", () => {})
  socket.on("close", () => Deferred.doneUnsafe(closed, Effect.void))
  yield* Effect.callback<void>((resume) => {
    const received = new Array<string>()
    const onData = (chunk: Buffer) => {
      received.push(chunk.toString())
      if (!received.join("").includes("server.connected")) return
      socket.off("data", onData)
      socket.pause()
      resume(Effect.void)
    }
    socket.on("data", onData)
    socket.write(
      `GET ${EventPath} HTTP/1.1\r\nHost: ${base.host}\r\nAuthorization: ${authorization}\r\nUser-Agent: ${SilentClient}\r\n\r\n`,
    )
  })
  return { resume: Effect.sync(() => void socket.resume()), closed: Deferred.await(closed) }
})

/** Opens the event stream and returns an effect that takes its next event. */
const openReading = Effect.fnUntraced(function* (base: URL) {
  const response = yield* Effect.promise(() => fetch(new URL(EventPath, base), { headers: { authorization } }))
  const body = response.body
  if (!body) return yield* Effect.die(new Error("Event response has no body"))
  const events = yield* Queue.unbounded<string, Error | Cause.Done>()
  yield* Stream.fromReadableStream({
    evaluate: () => body,
    onError: (cause) => new Error("The reading client was disconnected", { cause }),
  }).pipe(
    Stream.decodeText(),
    Stream.splitLines,
    Stream.filter((line) => line.startsWith("data: ")),
    Stream.runIntoQueue(events),
    Effect.forkScoped,
  )
  return Queue.take(events)
})

it.live(
  "closes the connection of a client that stops reading, logs it once, and keeps a reading client",
  () => {
    const drops = new Array<unknown>()
    const logger = Logger.make((entry) => {
      if (Array.isArray(entry.message) && entry.message[0] === DropMessage) drops.push(entry.message)
    })
    return Effect.gen(function* () {
      const server = yield* serve
      const silent = yield* openSilent(server.base)
      const next = yield* openReading(server.base)
      expect(yield* next).toContain("server.connected")

      const received = new Array<number>()
      const publish = Effect.gen(function* () {
        const version = `${received.length}:${"x".repeat(EventBytes)}`
        yield* server.bus.publish(InstallationEvent.UpdateAvailable, { version })
        received.push(Number(/"version":"(\d+):/.exec(yield* next)?.[1]))
      })
      while (drops.length === 0 && received.length < MostEvents) yield* publish
      yield* publish
      expect(received).toEqual(Array.from(received, (_, index) => index))

      expect(drops).toEqual([
        [
          DropMessage,
          {
            address: "127.0.0.1",
            userAgent: SilentClient,
            limit: "bytes",
            events: expect.any(Number),
            bytes: expect.any(Number),
          },
        ],
      ])
      const [, held] = drops[0] as [string, { events: number; bytes: number }]
      // Every event held is a little larger than its version, and one more would have passed the limit.
      expect(Math.floor(held.bytes / EventBytes)).toBe(held.events)
      expect(held.bytes).toBeLessThanOrEqual(EventFeed.SubscriberByteCapacity)
      expect(held.bytes).toBeGreaterThan(EventFeed.SubscriberByteCapacity - 2 * EventBytes)

      // The client has still read nothing more.
      yield* server.silentClosed
      yield* silent.resume
      yield* silent.closed
    }).pipe(Effect.provide(Logger.layer([logger])))
  },
  // Covers building the server's routes and sending a client more than 64 MB in 1 MB events over a real socket.
  { timeout: 30_000 },
)
