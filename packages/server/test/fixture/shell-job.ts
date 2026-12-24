import path from "node:path"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { Job } from "@opencode/core/job"
import { Event } from "@opencode/schema/job"
import { makeGlobalNode } from "@opencode/util/effect/app-node"
import { Context, Deferred, Effect, Fiber, Layer, Option, Schema, Stream } from "effect"
import type { Cause, Scope } from "effect"
import { tmpdirScoped } from "../../../core/test/fixture/tmpdir"
import { ServerFetch } from "../../src/fetch"

type ShellInput = { readonly command: string; readonly title?: string | null; readonly background: true }
type ScopedFixture<A, E = Error> = Effect.Effect<A, E, Scope.Scope>
type RunningJob = (sessionID: string) => Effect.Effect<Effect.Effect<string>, never, Scope.Scope>

interface ShellJobFixture {
  readonly handler: (request: Request) => Promise<Response>
  readonly input: ShellInput
  readonly location: { readonly directory: string }
  readonly advertised: Effect.Effect<unknown>
  readonly release: Effect.Effect<void>
  readonly running: RunningJob
  readonly completed: Effect.Effect<string>
  readonly deliverCompletion: Effect.Effect<void>
}

interface CommandGate {
  readonly directory: string
  readonly command: string
  readonly release: Effect.Effect<void>
}

const decodeRequest = Schema.decodeUnknownSync(
  Schema.Struct({
    tools: Schema.optionalKey(
      Schema.Array(Schema.Struct({ function: Schema.Struct({ name: Schema.String, parameters: Schema.Unknown }) })),
    ),
  }),
)

function fixtureModel(
  input: ShellInput,
  advertise: (parameters: unknown) => void,
): (input: Request | URL | string, init?: RequestInit) => Promise<Response> {
  let sent = false
  return async (source, init) => {
    const request = new Request(source, init)
    if (request.url !== "https://fixture.invalid/v1/chat/completions") return new Response(null, { status: 404 })
    const body = decodeRequest(await request.json())
    const call = sent ? undefined : body.tools?.find((tool) => tool.function.name === "shell")
    if (call) {
      sent = true
      advertise(call.function.parameters)
    }
    const delta = call
      ? {
          tool_calls: [
            {
              index: 0,
              id: "call_job_title",
              type: "function",
              function: { name: "shell", arguments: JSON.stringify(input) },
            },
          ],
        }
      : { content: "Done" }
    const chunk = { id: "fixture", choices: [{ index: 0, delta, finish_reason: call ? "tool_calls" : "stop" }] }
    return new Response(`data: ${JSON.stringify(chunk)}\n\ndata: [DONE]\n\n`, {
      headers: { "content-type": "text/event-stream" },
    })
  }
}

const commandGate: ScopedFixture<CommandGate, Cause.UnknownError> = Effect.gen(function* (): Effect.fn.Return<
  CommandGate,
  Cause.UnknownError,
  Scope.Scope
> {
  const directory = (yield* tmpdirScoped("opencode-shell-job-")).path
  const release = Promise.withResolvers<void>()
  const server = yield* Effect.acquireRelease(
    Effect.sync(() =>
      Bun.serve({
        hostname: "127.0.0.1",
        port: 0,
        async fetch() {
          await release.promise
          return new Response("shell fixture output")
        },
      }),
    ),
    (server) => Effect.promise(() => server.stop(true)),
  )
  yield* Effect.promise(() =>
    Bun.write(
      path.join(directory, "gate.js"),
      `const response = await fetch(${JSON.stringify(server.url.href)}, { signal: AbortSignal.timeout(20000) })
if (!response.ok) throw new Error(response.statusText)
process.stdout.write(await response.text())
`,
    ),
  )
  const bun = process.execPath
  const command =
    process.platform === "win32"
      ? `& '${bun.replaceAll("'", "''")}' gate.js`
      : `'${bun.replaceAll("'", "'\\''")}' gate.js`
  return { directory, command, release: Effect.sync(() => release.resolve()) }
})

function* openShellJobFixture(title: ShellInput["title"]): Effect.fn.Return<ShellJobFixture, Error, Scope.Scope> {
  const gate = yield* commandGate
  const completed = yield* Deferred.make<string>()
  const notify = yield* Deferred.make<void>()
  const notified = yield* Deferred.make<void>()
  const jobNode = makeGlobalNode({
    service: Job.Service,
    layer: Layer.effect(
      Job.Service,
      Job.make.pipe(
        Effect.map(
          (jobs): Job.Interface => ({
            ...jobs,
            // Keep the real completion in the list until the test has read it.
            deliver: (id) =>
              Deferred.succeed(completed, id).pipe(
                Effect.andThen(Deferred.await(notify)),
                Effect.andThen(jobs.deliver(id)),
              ),
            completeBackground: (id, wakeParent) =>
              jobs.completeBackground(id, wakeParent).pipe(Effect.tap(() => Deferred.succeed(notified, undefined))),
          }),
        ),
      ),
    ),
    deps: [Database.node, Bus.node],
  })
  const input: ShellInput = { command: gate.command, background: true, ...(title === undefined ? {} : { title }) }
  const advertised = Promise.withResolvers<unknown>()
  const { handler, context } = yield* ServerFetch.makeWithContext(
    {
      app: { version: "test" },
      database: { path: ":memory:" },
      config: {
        directory: gate.directory,
        project: false,
        claude: false,
        content: JSON.stringify({
          experimental: { full_codemode: false },
          model: "fixture/chat",
          providers: {
            fixture: {
              package: "@opencode/ai/providers/openai-compatible",
              settings: { baseURL: "https://fixture.invalid/v1", apiKey: "fixture" },
              models: { chat: { capabilities: { tools: true } } },
            },
          },
        }),
      },
      fetch: fixtureModel(input, advertised.resolve),
      models: { fetch: false, snapshot: false },
      fs: { filewatcher: false },
    },
    { overrides: [Job.node.replace(jobNode)] },
  )
  yield* Effect.addFinalizer(() => gate.release.pipe(Effect.andThen(Deferred.succeed(notify, undefined))))
  const running: RunningJob = (sessionID: string): Effect.Effect<Effect.Effect<string>, never, Scope.Scope> =>
    Context.get(context, Bus.Service)
      .subscribe(Event.Updated)
      .pipe(
        Stream.filter(({ data }) => data.info.sessionID === sessionID && data.info.status === "running"),
        Stream.runHead,
        Effect.map((result) => Option.getOrThrow(result).data.info.id),
        Effect.forkScoped({ startImmediately: true }),
        Effect.map((fiber) => Fiber.join(fiber)),
      )
  return {
    handler,
    input,
    location: { directory: gate.directory },
    advertised: Effect.promise(() => advertised.promise),
    release: gate.release,
    running,
    completed: Deferred.await(completed),
    deliverCompletion: Deferred.succeed(notify, undefined).pipe(Effect.andThen(Deferred.await(notified))),
  }
}

export const shellJobFixture: (title: ShellInput["title"]) => ScopedFixture<ShellJobFixture> =
  Effect.fnUntraced(openShellJobFixture)
