import { expect } from "bun:test"
import { Location } from "@opencode/core/location"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { PluginHost } from "@opencode/core/plugin/host"
import { ShellEnvPlugin } from "@opencode/core/plugin/shell-env"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import type { SessionDomain } from "@opencode/plugin/effect/session"
import type { ShellCreateBefore } from "@opencode/plugin/effect/shell"
import type { SessionMetadata } from "@opencode/schema/session-metadata"
import { Cause, Effect, Exit, Logger, type Scope } from "effect"
import { withTempDir } from "../fixture/tmpdir"
import { testEffect } from "../lib/effect"
import { PluginTestLayer } from "./fixture"

const it = testEffect(PluginTestLayer)
type ShellEnvironment = ShellCreateBefore["env"]
type SessionCreation = ReturnType<Session.Interface["create"]>
type SetupServices = Effect.Services<ReturnType<typeof PluginHost.make>> | Plugin.Service | Scope.Scope
type Lookup = SessionDomain["get"]

interface HookHarness {
  readonly create: (directory: string, metadata?: SessionMetadata) => SessionCreation
  readonly shellEnv: (sessionID?: Session.ID, env?: ShellEnvironment) => Effect.Effect<ShellEnvironment>
}

interface SetupOptions {
  readonly platform?: NodeJS.Platform
  readonly lookup?: (input: Parameters<Lookup>[0], native: Lookup) => ReturnType<Lookup>
}

const runtime = (sessionID: Session.ID): ShellEnvironment => ({ LOOM_SESSION_ID: sessionID, LOOM_HARNESS: "opencode" })
const inherited = {
  PATH: "/bin",
  LOOM_SERVICE_URL: "https://example.test",
  LOOM_SESSION_ID: "ambient",
  LOOM_HARNESS: "ambient",
  OPENCODE_SESSION_ID: "native",
}

const setup = (options: SetupOptions = {}): Effect.Effect<HookHarness, never, SetupServices> =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const sessions = yield* Session.Service
    const hooks = yield* PluginHooks.Service
    const context = yield* PluginHost.make(plugins, "test")
    const plugin = options.platform === undefined ? ShellEnvPlugin.Plugin : ShellEnvPlugin.make(options.platform)
    yield* plugin.effect({
      ...context,
      session: {
        ...context.session,
        get: (input) => options.lookup?.(input, context.session.get) ?? context.session.get(input),
      },
    })
    const create = (directory: string, metadata?: SessionMetadata): SessionCreation =>
      sessions.create({
        title: "unrelated.title",
        location: Location.Ref.make({ directory: AbsolutePath.make(directory) }),
        metadata,
      })
    const shellEnv = (
      sessionID?: Session.ID,
      env: ShellEnvironment = { ...inherited },
    ): Effect.Effect<ShellEnvironment> =>
      hooks
        .trigger("shell", "create.before", { command: "true", cwd: ".", timeout: 0, shell: "sh", env, sessionID })
        .pipe(Effect.map((event) => event.env))
    return { create, shellEnv }
  })

function observeWarnings<A, E, R>(
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<{ exit: Exit.Exit<A, E>; warnings: readonly unknown[] }, never, R> {
  return Effect.gen(function* () {
    const warnings: unknown[] = []
    const logger = Logger.make((entry) => {
      if (entry.logLevel === "Warn") warnings.push(entry.message)
    })
    const exit = yield* effect.pipe(Effect.provide(Logger.layer([logger])), Effect.exit)
    return { exit, warnings }
  })
}

it.live("projects a dispatch item and new scalar fields from loom only", () =>
  withTempDir((tmp) =>
    Effect.gen(function* () {
      const { create, shellEnv } = yield* setup()
      const seat = yield* create(tmp.path, {
        other: { project: "ignore", onlyHere: true },
        loom: {
          lane: "loom.catalog",
          role: "planner",
          workspace: "/work/sample",
          project: "explicit-project",
          item: { repository: "loom/loom", register: "docs/backlog/catalog", id: "LCT-021" },
          HTTPServer: { retryCount: 0, dry_run: false, "source-name": "", payload: "$(printf literal)" },
          ignoredNull: null,
          ignoredArray: [{ name: "not-object-fields" }],
          ignoredObject: {},
          invalidValue: "bad\0value",
          "invalid.key": { ignored: true },
          "invalid=key": "no",
          "": "no",
          "---": { ignored: true },
        },
      })
      expect(yield* shellEnv(seat.id)).toEqual({
        ...inherited,
        ...runtime(seat.id),
        LOOM_LANE: "loom.catalog",
        LOOM_ROLE: "planner",
        LOOM_WORKSPACE: "/work/sample",
        LOOM_PROJECT: "explicit-project",
        LOOM_ITEM_REPOSITORY: "loom/loom",
        LOOM_ITEM_REGISTER: "docs/backlog/catalog",
        LOOM_ITEM_ID: "LCT-021",
        LOOM_HTTP_SERVER_RETRY_COUNT: "0",
        LOOM_HTTP_SERVER_DRY_RUN: "false",
        LOOM_HTTP_SERVER_SOURCE_NAME: "",
        LOOM_HTTP_SERVER_PAYLOAD: "$(printf literal)",
      })
    }),
  ),
)

it.live("projects a chore and a lane lead independently in the same workspace", () =>
  withTempDir((tmp) =>
    Effect.gen(function* () {
      const { create, shellEnv } = yield* setup()
      const chore = yield* create(tmp.path, {
        loom: { lane: "sample.catalog", role: "implementer", workspace: "/work/chore", item: null },
      })
      const lead = yield* create(tmp.path, { loom: { lane: "other.dashboard", role: "lead" } })
      const results = yield* Effect.all([shellEnv(chore.id), shellEnv(lead.id)], { concurrency: "unbounded" })
      expect(results).toEqual([
        {
          ...inherited,
          ...runtime(chore.id),
          LOOM_LANE: "sample.catalog",
          LOOM_PROJECT: "sample",
          LOOM_ROLE: "implementer",
          LOOM_WORKSPACE: "/work/chore",
        },
        { ...inherited, ...runtime(lead.id), LOOM_LANE: "other.dashboard", LOOM_PROJECT: "other", LOOM_ROLE: "lead" },
      ])
    }),
  ),
)

it.live("keeps runtime fields authoritative over direct and nested spellings", () =>
  withTempDir((tmp) =>
    Effect.gen(function* () {
      const { create, shellEnv } = yield* setup()
      const direct = yield* create(tmp.path, {
        loom: {
          item: { id: "nested" },
          itemID: "direct",
          "item-id": "direct-kebab",
          session: { id: "nested" },
          sessionID: "camel",
          SESSION_ID: "snake",
          "session-id": "kebab",
          HARNESS: "fake-direct",
          LOOM_SESSION_ID: "prefixed-id",
          LOOM_HARNESS: "prefixed-harness",
        },
      })
      const nested = yield* create(tmp.path, { loom: { session: { id: "nested-only" }, harness: "fake-nested-case" } })
      expect([yield* shellEnv(direct.id), yield* shellEnv(nested.id)]).toEqual([
        {
          ...inherited,
          ...runtime(direct.id),
          LOOM_ITEM_ID: "direct-kebab",
          LOOM_LOOM_SESSION_ID: "prefixed-id",
          LOOM_LOOM_HARNESS: "prefixed-harness",
        },
        { ...inherited, ...runtime(nested.id) },
      ])
    }),
  ),
)

for (const platform of ["win32", "linux"] as const) {
  it.live(`handles assigned environment case aliases on ${platform}`, () =>
    withTempDir((tmp) =>
      Effect.gen(function* () {
        const { create, shellEnv } = yield* setup({ platform })
        const seat = yield* create(tmp.path, { loom: { lane: "sample.catalog", item: { id: "LCT-021" } } })
        const kept = { ...inherited, Path: "/p", loom_service_url: "url", loom_workspace: "ws", LOOM_HARNEß: "keep" }
        const aliases = {
          loom_session_id: "ambient-id",
          LoOm_HaRnEsS: "ambient-harness",
          loom_project: "ambient-project",
          loom_item_id: "ambient-item",
        }
        expect(yield* shellEnv(seat.id, { ...kept, ...aliases })).toEqual({
          ...kept,
          ...(platform === "linux" ? aliases : {}),
          ...runtime(seat.id),
          LOOM_PROJECT: "sample",
          LOOM_LANE: "sample.catalog",
          LOOM_ITEM_ID: "LCT-021",
        })
      }),
    ),
  )
}

it.live("derives a project only from a valid projected lane, and preserves an explicit empty project", () =>
  withTempDir((tmp) =>
    Effect.gen(function* () {
      const { create, shellEnv } = yield* setup()
      const ambient = { ...inherited, LOOM_LANE: "ambient.lane" }
      const cases: { metadata?: SessionMetadata; projected?: Record<string, string> }[] = [
        {},
        { metadata: { other: { lane: "other.lane" } } },
        { metadata: { loom: null } },
        { metadata: { loom: [{ lane: "array.lane" }] } },
        { metadata: { loom: "scalar" } },
        { metadata: { loom: { lane: "too.many.parts" } }, projected: { LOOM_LANE: "too.many.parts" } },
        { metadata: { loom: { lane: "sample.lane\n" } }, projected: { LOOM_LANE: "sample.lane\n" } },
        {
          metadata: { loom: { lane: "sample.lane", project: "" } },
          projected: { LOOM_LANE: "sample.lane", LOOM_PROJECT: "" },
        },
      ]
      for (const { metadata, projected } of cases) {
        const seat = yield* create(tmp.path, metadata)
        expect(yield* shellEnv(seat.id, { ...ambient })).toEqual({ ...ambient, ...projected, ...runtime(seat.id) })
      }
    }),
  ),
)

it.live("walks deep metadata without recursing or projecting inherited members", () =>
  withTempDir((tmp) =>
    Effect.gen(function* () {
      const depth = 12_000
      let branch: SessionMetadata = { leaf: "value" }
      for (let i = 0; i < depth; i++) branch = { step: branch }
      // Supply the deep JSON at the lookup boundary, independently of the database encoder.
      const metadata = { loom: { __proto__: { role: "inherited" }, ...branch } }
      const { create, shellEnv } = yield* setup({
        lookup: (input, native) => native(input).pipe(Effect.map((session) => ({ ...session, metadata }))),
      })
      const seat = yield* create(tmp.path)
      expect(yield* shellEnv(seat.id)).toEqual({
        ...inherited,
        ...runtime(seat.id),
        [`LOOM_${"STEP_".repeat(depth)}LEAF`]: "value",
      })
    }),
  ),
)

it.live("leaves no-session calls untouched and warns when the native session is missing", () =>
  Effect.gen(function* () {
    const { shellEnv } = yield* setup()
    const missing = Session.ID.make("ses_missing_shell_env")
    expect(yield* observeWarnings(shellEnv())).toEqual({ exit: Exit.succeed(inherited), warnings: [] })
    expect(yield* observeWarnings(shellEnv(missing))).toEqual({
      exit: Exit.succeed({ ...inherited, ...runtime(missing) }),
      warnings: [
        [
          "shell environment could not read the session",
          { sessionID: missing, error: expect.stringContaining("Session.NotFoundError") },
        ],
      ],
    })
  }),
)

it.live("warns and keeps the shell runnable when the native lookup defects", () =>
  Effect.gen(function* () {
    const { shellEnv } = yield* setup({ lookup: () => Effect.die(new Error("session store read failed")) })
    const id = Session.ID.make("ses_defect_shell_env")
    expect(yield* observeWarnings(shellEnv(id))).toEqual({
      exit: Exit.succeed({ ...inherited, ...runtime(id) }),
      warnings: [
        [
          "shell environment could not read the session",
          { sessionID: id, error: expect.stringContaining("session store read failed") },
        ],
      ],
    })
  }),
)

it.live("preserves lookup interruption even when the cause also records a defect", () =>
  Effect.gen(function* () {
    const interruption = Cause.interrupt()
    const cause = Cause.combine(Cause.die(new Error("interrupted session store read")), interruption)
    const { shellEnv } = yield* setup({ lookup: () => Effect.failCause(cause) })
    const env = { ...inherited }
    const result = yield* observeWarnings(shellEnv(Session.ID.make("ses_interrupted_shell_env"), env))
    expect(result).toEqual({ exit: Exit.failCause(interruption), warnings: [] })
    expect(env).toEqual(inherited)
  }),
)
