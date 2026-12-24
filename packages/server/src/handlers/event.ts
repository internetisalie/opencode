import { NodeHttpServerRequest } from "@effect/platform-node"
import { Event } from "@opencode/schema/event"
import { Effect, Option, Stream } from "effect"
import { type HttpServerRequest, HttpServerResponse } from "effect/http"
import { HttpApiBuilder } from "effect/http-api"
import { IncomingMessage } from "node:http"
import { Api } from "../api"
import { EventFeed } from "../event-feed"

export const EventHandler = HttpApiBuilder.group(Api, "server.event", (handlers) =>
  Effect.gen(function* () {
    const feed = yield* EventFeed.Service
    return handlers.handleRaw("event.subscribe", (ctx) =>
      Effect.gen(function* () {
        const output = Stream.unwrap(
          feed
            .subscribe(ctx.query.types, client(ctx.request))
            .pipe(
              Effect.map((subscription) =>
                Stream.make(
                  EventFeed.frame({
                    id: Event.ID.create(),
                    type: "server.connected",
                    data: { stream: subscription.id },
                  }),
                ).pipe(Stream.concat(subscription.events)),
              ),
            ),
        )
        const heartbeat = Stream.tick("15 seconds").pipe(Stream.map(() => ": heartbeat\n\n"))
        return HttpServerResponse.stream(
          output.pipe(Stream.merge(heartbeat, { haltStrategy: "left" }), Stream.encodeText),
          {
            contentType: "text/event-stream",
            headers: {
              "Cache-Control": "no-cache, no-transform",
              "X-Accel-Buffering": "no",
              "X-Content-Type-Options": "nosniff",
            },
          },
        )
      }),
    )
  }),
)

function client(request: HttpServerRequest.HttpServerRequest): EventFeed.Client {
  return {
    address: Option.getOrUndefined(request.remoteAddress),
    userAgent: request.headers["user-agent"],
    disconnect: Effect.sync(() => {
      // Embedded routes have no socket. Their response reads the stream only when the client does, and then fails.
      if (!(NodeHttpServerRequest.toIncomingMessage(request) instanceof IncomingMessage)) return
      // Closing the response interrupts its fiber, which is otherwise waiting for the socket to accept a write.
      NodeHttpServerRequest.toServerResponse(request).destroy()
    }),
  }
}
