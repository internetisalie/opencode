import { NodeFileSystem } from "@effect/platform-node"
import { Job } from "@opencode/core/job"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { OpenCode } from "@opencode/client"
import { expect } from "bun:test"
import path from "path"
import { Context, Effect } from "effect"
import { HttpServer } from "effect/http"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { testEffect } from "../../core/test/lib/effect"
import { ServerFetch } from "../src/fetch"
import { ServerProcess } from "../src/process"

const it = testEffect(NodeFileSystem.layer)

it.live("an unmanaged server settles a shell job whose command died with the last server", () =>
  Effect.gen(function* () {
    const root = (yield* tmpdirScoped("opencode-server-job-restart-")).path
    const directory = AbsolutePath.make(path.join(root, "project"))
    yield* Effect.promise(() => Bun.write(path.join(directory, "README.md"), ""))
    const options = {
      app: { version: "test" },
      database: { path: path.join(root, "opencode.db") },
      config: { directory, project: false },
      models: { fetch: false },
      fs: { filewatcher: false },
    }

    const sessionID = yield* Effect.scoped(
      Effect.gen(function* () {
        const { handler, context } = yield* ServerFetch.makeWithContext(options)
        const client = OpenCode.make({
          baseUrl: "http://opencode.local",
          fetch: Object.assign(
            (input: string | URL | Request, init?: RequestInit) => handler(new Request(input, init)),
            { preconnect: fetch.preconnect },
          ),
        })
        const session = yield* Effect.promise(() => client.session.create({ location: { directory } }))
        const sessionID = Session.ID.make(session.id)
        yield* Context.get(context, Job.Service).start({
          id: "sh_gone",
          type: "shell",
          recovery: { kind: "shell", sessionID, shellID: "sh_gone", command: "sleep 60" },
          run: Effect.never,
          background: true,
        })
        return sessionID
      }),
    )

    // No lifecycle, as `opencode serve` runs it.
    const server = yield* ServerProcess.start<never, never>({
      ...options,
      hostname: "127.0.0.1",
      port: 0,
      password: "secret",
    })
    const api = OpenCode.make({
      baseUrl: HttpServer.formatAddress(server.address),
      headers: { authorization: `Basic ${btoa("opencode:secret")}` },
    })
    // Recovery runs beside the server, so poll until a deadline and let the assertion report what is left.
    const deadline = Date.now() + 3_000
    const jobs = yield* Effect.promise(() => api.experimental.job.list({ sessionID })).pipe(
      Effect.tap(() => Effect.sleep("10 millis")),
      Effect.repeat({ until: (listed) => listed.length === 0 || Date.now() > deadline }),
    )

    expect(jobs).toEqual([])
    expect(yield* Effect.promise(() => api.session.inbox.list({ sessionID }))).toMatchObject([
      { type: "synthetic", payload: { text: expect.stringContaining("Command cancelled because the server restarted") } },
    ])
  }),
)
