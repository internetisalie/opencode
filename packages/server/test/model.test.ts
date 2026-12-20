import fs from "node:fs/promises"
import path from "node:path"
import { expect } from "bun:test"
import { SdkPlugins } from "@opencode/core/plugin/sdk"
import { define } from "@opencode/plugin/effect/plugin"
import { Clock, Context, Deferred, Duration, Effect, Fiber } from "effect"
import { HttpEffect, HttpRouter } from "effect/http"
import { tmpdir, tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { it } from "../../core/test/lib/effect"
import { serveRoutes } from "./fixture/routes"

const defaultOptions = {
  database: { path: ":memory:" },
  models: { fetch: false, snapshot: false },
  fs: { filewatcher: false },
} as const

function catalogueURL(directory: string, route: string = "/api/model/default"): URL {
  const url = new URL(route, "http://opencode.local")
  url.searchParams.set("location[directory]", directory)
  return url
}

const catalogueReads = [
  { route: "/api/model", list: true, identity: { id: "chat", providerID: "custom" } },
  { route: "/api/agent", list: true, identity: { id: "reviewer" } },
  { route: "/api/provider", list: true, identity: { id: "custom" } },
  { route: "/api/model/default", list: false, identity: { id: "chat", providerID: "custom" } },
] as const

const readCases = catalogueReads.flatMap((read) =>
  (["settles", "stalls"] as const).map((state) => ({ ...read, state })),
)

for (const { route, list, identity, state } of readCases) {
  it.live(`first GET ${route} when activation ${state}`, () =>
    Effect.gen(function* () {
      const location = yield* tmpdirScoped()
      const release = yield* Deferred.make<void>()
      const waiting = yield* Deferred.make<void>()
      const deadline = yield* Deferred.make<void>()
      const server = yield* serveRoutes({
        ...defaultOptions,
        config: {
          directory: location.path,
          project: false,
          content: JSON.stringify({
            model: "custom/chat",
            agents: { reviewer: { description: "Reviews changes" } },
            providers: {
              custom: {
                package: "@opencode/ai/providers/openai-compatible/responses",
                settings: { apiKey: "fixture" },
                models: { chat: {} },
              },
            },
          }),
        },
      })
      yield* Effect.addFinalizer(() => Deferred.succeed(release, undefined))
      yield* Context.get(server.context, SdkPlugins.Service).register(
        define({ id: "gated-activation", effect: () => Deferred.await(release) }),
      )
      const live = yield* Clock.Clock
      // Hold plugin activation until the request starts its deadline (or answers early).
      const clock: Clock.Clock = {
        currentTimeMillisUnsafe: () => live.currentTimeMillisUnsafe(),
        currentTimeMillis: live.currentTimeMillis,
        currentTimeNanosUnsafe: () => live.currentTimeNanosUnsafe(),
        currentTimeNanos: live.currentTimeNanos,
        monotonicTimeNanosUnsafe: () => live.monotonicTimeNanosUnsafe(),
        monotonicTimeNanos: live.monotonicTimeNanos,
        sleep: (duration) =>
          Duration.toMillis(duration) === 5_000
            ? Deferred.succeed(waiting, undefined).pipe(Effect.andThen(Deferred.await(deadline)))
            : live.sleep(duration),
      }
      const handler = Context.get(server.context, HttpRouter.HttpRouter)
        .asHttpEffect()
        .pipe(HttpEffect.toWebHandlerWith(Context.add(server.context, Clock.Clock, clock)))
      const request = yield* Effect.promise((signal) =>
        handler(new Request(catalogueURL(location.path, route), { signal })),
      ).pipe(Effect.forkScoped)
      yield* Effect.raceFirst(Deferred.await(waiting), Fiber.await(request).pipe(Effect.asVoid))
      yield* Deferred.succeed(state === "settles" ? release : deadline, undefined)

      const response = yield* Fiber.join(request)
      const text = yield* Effect.promise(() => response.text())
      expect(response.status, text).toBe(state === "settles" ? 200 : 503)
      const body: unknown = JSON.parse(text)
      if (state === "stalls") {
        expect(body).toEqual({
          _tag: "ServiceUnavailableError",
          message: "Location plugins did not finish activating",
          service: "plugin",
        })
        return
      }
      if (!isRecord(body) || !isRecord(body["location"])) throw new Error(`Expected a located response: ${text}`)
      expect(body["location"]["directory"]).toBe(location.path)
      const data = body["data"]
      expect(Array.isArray(data)).toBe(list)
      const entries = Array.isArray(data) ? data : [data]
      const configured = entries.filter(isRecord).filter((entry) => entry["id"] === identity.id)
      expect(
        configured.map((entry) =>
          "providerID" in identity ? { id: entry["id"], providerID: entry["providerID"] } : { id: entry["id"] },
        ),
      ).toEqual([identity])
    }),
  )
}

it.live("returns null when no default exists after a plugin fails to activate", () =>
  Effect.gen(function* () {
    const location = yield* tmpdirScoped()
    const attempted = yield* Deferred.make<void>()
    const server = yield* serveRoutes({
      ...defaultOptions,
      config: { directory: location.path, project: false },
    })
    yield* Context.get(server.context, SdkPlugins.Service).register(
      define({
        id: "failed-activation",
        effect: () => Deferred.succeed(attempted, undefined).pipe(Effect.andThen(Effect.die("fixture activation failed"))),
      }),
    )
    const response = yield* Effect.promise(() => server.fetch(catalogueURL(location.path)))

    expect(response.status).toBe(200)
    expect(yield* Effect.promise(() => response.json())).toMatchObject({
      location: { directory: location.path },
      data: null,
    })
    expect(yield* Deferred.isDone(attempted)).toBe(true)
  }),
)

it.live("lists configured models filtered by type", () =>
  Effect.gen(function* () {
    const tmp = yield* Effect.acquireDisposable(Effect.promise(() => tmpdir("opencode-model-endpoint-")))
    yield* Effect.promise(() =>
      fs.writeFile(
        path.join(tmp.path, "opencode.json"),
        JSON.stringify({
          providers: {
            custom: {
              package: "aisdk:@ai-sdk/openai-compatible",
              settings: { apiKey: "secret" },
              models: { chat: {} },
            },
          },
        }),
      ),
    )
    const server = yield* serveRoutes({
      database: { path: ":memory:" },
      config: { directory: tmp.path },
      fs: { filewatcher: false },
      models: { fetch: false },
    })
    yield* server.pluginsLoaded(tmp.path)
    const url = new URL("/api/model", "http://opencode.local")
    url.searchParams.set("location[directory]", tmp.path)
    const response = yield* Effect.promise(() => server.fetch(url))

    expect(response.status).toBe(200)
    const body: unknown = yield* Effect.promise(() => response.json())
    if (!isRecord(body) || !Array.isArray(body["data"])) throw new Error("Expected a model list response")
    expect(
      body["data"].some((model) => isRecord(model) && model["providerID"] === "custom" && model["id"] === "chat"),
    ).toBeTrue()

    url.searchParams.set("types", "image")
    const images = yield* Effect.promise(() => server.fetch(url))
    expect(images.status).toBe(200)
    const imageBody: unknown = yield* Effect.promise(() => images.json())
    if (!isRecord(imageBody) || !Array.isArray(imageBody["data"])) throw new Error("Expected a model list response")
    expect(imageBody["data"].some((model) => isRecord(model) && model["providerID"] === "custom")).toBeFalse()

    url.searchParams.append("types", "chat")
    const both = yield* Effect.promise(() => server.fetch(url))
    expect(both.status).toBe(200)
    const bothBody: unknown = yield* Effect.promise(() => both.json())
    if (!isRecord(bothBody) || !Array.isArray(bothBody["data"])) throw new Error("Expected a model list response")
    expect(bothBody["data"].some((model) => isRecord(model) && model["id"] === "chat")).toBeTrue()
  }),
)

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
}
