export * as EventFeed from "./event-feed"

import { Bus } from "@opencode/core/bus"
import { Event } from "@opencode/schema/event"
import { isOpenCodeEvent, type OpenCodeEvent } from "@opencode/protocol/groups/event"
import { Cause, Context, Effect, Exit, Layer, Queue, Schema, Scope, Stream } from "effect"

export const SubscriberCapacity = 4_096
export const SubscriberByteCapacity = 64 * 1024 * 1024

// Events read together are written to the client as one chunk. Those are no longer counted, so a chunk stays small.
const ReadBytes = 64 * 1024

export class SubscriberOverflowError extends Schema.TaggedError<SubscriberOverflowError>()(
  "EventFeed.SubscriberOverflow",
  { limit: Schema.Literals(["events", "bytes"]), events: Schema.Int, bytes: Schema.Int },
) {}

export class EncodingError extends Schema.TaggedError<EncodingError>()("EventFeed.EncodingError", {
  eventID: Event.ID,
  eventType: Schema.String,
  cause: Schema.Defect(),
}) {}

export type Error = SubscriberOverflowError | EncodingError

/** The client a stream is sent to. `disconnect` must end its connection even while a write to it is waiting. */
export interface Client {
  readonly address: string | undefined
  readonly userAgent: string | undefined
  readonly disconnect: Effect.Effect<void>
}

export interface Interface {
  /**
   * Opens a stream of encoded events, with the random ID that addresses it, e.g. to subscribe it to more events. Once
   * its unread events pass the event or byte capacity they are discarded, the stream fails and `client` is disconnected.
   */
  readonly subscribe: (
    types?: ReadonlyArray<string>,
    client?: Client,
  ) => Effect.Effect<{ readonly id: string; readonly events: Stream.Stream<string, Error> }, never, Scope.Scope>
}

/**
 * Adds events from outside the bus. `open` runs once for each stream, with its ID and a `send` that reaches that
 * stream, whatever its `types`, until the stream closes along with the scope `open` gets.
 */
export interface Extension {
  readonly open: (
    stream: string,
    send: (event: OpenCodeEvent) => Effect.Effect<void>,
  ) => Effect.Effect<void, never, Scope.Scope>
}

export class Service extends Context.Service<Service, Interface>()("@opencode/server/EventFeed") {}

interface Frame {
  readonly text: string
  readonly bytes: number
}

interface Subscriber {
  readonly queue: Queue.Queue<Frame, Error>
  readonly types: ReadonlySet<string> | undefined
  readonly client: Client | undefined
  bytes: number
}

export function frame(event: OpenCodeEvent) {
  return `data: ${JSON.stringify(event)}\n\n`
}

export const make = Effect.fn("EventFeed.make")(function* (
  observe: (subscriber: Bus.Subscriber) => Effect.Effect<Bus.Unsubscribe>,
  options?: {
    readonly capacity?: number
    readonly byteCapacity?: number
    readonly encode?: (event: OpenCodeEvent) => string
    readonly extensions?: ReadonlyArray<Extension>
  },
) {
  const capacity = options?.capacity ?? SubscriberCapacity
  const byteCapacity = options?.byteCapacity ?? SubscriberByteCapacity
  const render = (event: OpenCodeEvent): Frame => {
    const text = (options?.encode ?? frame)(event)
    return { text, bytes: Buffer.byteLength(text) }
  }
  const subscribers = new Set<Subscriber>()

  const fail = (error: Error) =>
    Effect.sync(() => {
      const current = Array.from(subscribers)
      subscribers.clear()
      for (const subscriber of current) Queue.failCauseUnsafe(subscriber.queue, Cause.fail(error))
    })

  const drop = (subscriber: Subscriber, limit: SubscriberOverflowError["limit"]) =>
    Effect.suspend(() => {
      if (!subscribers.delete(subscriber)) return Effect.void
      const held = { limit, events: Queue.sizeUnsafe(subscriber.queue), bytes: subscriber.bytes }
      Queue.failCauseUnsafe(subscriber.queue, Cause.fail(new SubscriberOverflowError(held)))
      // A failed queue keeps its events for its reader, which may never read again.
      Queue.shutdownUnsafe(subscriber.queue)
      return (subscriber.client?.disconnect ?? Effect.void).pipe(
        Effect.andThen(
          Effect.logWarning("Dropped an event stream client that fell behind", {
            address: subscriber.client?.address,
            userAgent: subscriber.client?.userAgent,
            ...held,
          }),
        ),
      )
    })

  const offer = (subscriber: Subscriber, encoded: Frame) =>
    Effect.suspend(() => {
      if (subscriber.bytes + encoded.bytes > byteCapacity) return drop(subscriber, "bytes")
      if (!Queue.offerUnsafe(subscriber.queue, encoded)) return drop(subscriber, "events")
      subscriber.bytes += encoded.bytes
      return Effect.void
    })

  const read = (subscriber: Subscriber) =>
    Queue.take(subscriber.queue).pipe(
      Effect.map((first) => {
        const batch: [string, ...Array<string>] = [first.text]
        let bytes = first.bytes
        while (bytes < ReadBytes) {
          const next = Queue.takeUnsafe(subscriber.queue)
          if (next === undefined || Exit.isFailure(next)) break
          batch.push(next.value.text)
          bytes += next.value.bytes
        }
        subscriber.bytes -= bytes
        return batch
      }),
    )

  const publish = Effect.fnUntraced(function* (event: Event.Payload) {
    if (!isOpenCodeEvent(event)) return
    let encoded: Frame | undefined
    for (const subscriber of subscribers) {
      if (subscriber.types && !subscriber.types.has(event.type)) continue
      encoded ??= yield* Effect.try({
        try: () => render(event),
        catch: (cause) => new EncodingError({ eventID: event.id, eventType: event.type, cause }),
      }).pipe(
        Effect.catch((error) =>
          Effect.logError("Failed to encode public event", {
            eventID: error.eventID,
            eventType: error.eventType,
            cause: error.cause,
          }).pipe(Effect.andThen(fail(error)), Effect.as(undefined)),
        ),
      )
      if (encoded === undefined) return
      yield* offer(subscriber, encoded)
    }
  })

  const unsubscribe = yield* observe(publish)
  yield* Effect.addFinalizer(() => unsubscribe)

  return Service.of({
    subscribe: (types, client) =>
      Effect.gen(function* () {
        const subscriber = yield* Effect.acquireRelease(
          Queue.dropping<Frame, Error>(capacity).pipe(
            Effect.map(
              (queue): Subscriber => ({ queue, types: types?.length ? new Set(types) : undefined, client, bytes: 0 }),
            ),
            Effect.tap((subscriber) => Effect.sync(() => subscribers.add(subscriber))),
          ),
          (subscriber) =>
            Effect.sync(() => subscribers.delete(subscriber)).pipe(
              Effect.andThen(Queue.shutdown(subscriber.queue)),
              Effect.asVoid,
            ),
        )
        const id = crypto.randomUUID()
        // An extension never fails the stream: an event it cannot encode is dropped, and a failed `open` only loses
        // that extension's events for this stream.
        const send = (event: OpenCodeEvent) =>
          Effect.suspend(() => {
            if (!subscribers.has(subscriber)) return Effect.void
            return Effect.try(() => render(event)).pipe(
              Effect.flatMap((encoded) => offer(subscriber, encoded)),
              Effect.catchCause((cause) =>
                Effect.logError("Failed to encode extension event", { type: event.type, cause }),
              ),
            )
          })
        const scope = yield* Scope.Scope
        yield* Effect.forEach(
          options?.extensions ?? [],
          (extension) =>
            Effect.gen(function* () {
              const child = yield* Scope.fork(scope)
              yield* extension.open(id, send).pipe(
                Scope.provide(child),
                Effect.catchCause((cause) =>
                  Effect.logError("Event stream extension failed", { cause }).pipe(
                    Effect.andThen(Scope.close(child, Exit.void)),
                  ),
                ),
              )
            }),
          { discard: true },
        )
        return { id, events: Stream.fromPull(Effect.succeed(read(subscriber))) }
      }),
  })
})

export const layer = <R>(...extensions: ReadonlyArray<Effect.Effect<Extension, never, R>>) =>
  Layer.effect(
    Service,
    Effect.gen(function* () {
      const bus = yield* Bus.Service
      return yield* make(bus.listen, { extensions: yield* Effect.all(extensions) })
    }),
  )
