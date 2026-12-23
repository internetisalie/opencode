import { expect } from "bun:test"
import { Location } from "@opencode/core/location"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { PluginHost } from "@opencode/core/plugin/host"
import { ShellEnvPlugin } from "@opencode/core/plugin/shell-env"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import type { SessionMetadata } from "@opencode/schema/session-metadata"
import { Effect } from "effect"
import { withTempDir } from "../fixture/tmpdir"
import { testEffect } from "../lib/effect"
import { PluginTestLayer } from "./fixture"

const it = testEffect(PluginTestLayer)
const runtime = (sessionID: Session.ID) => ({ LOOM_SESSION_ID: sessionID, LOOM_HARNESS: "opencode" })
const inherited = {
  PATH: "/bin",
  LOOM_SERVICE_URL: "https://example.test",
  LOOM_SESSION_ID: "ambient",
  LOOM_HARNESS: "ambient",
  OPENCODE_SESSION_ID: "native",
}

const setup = (metadataOverride?: SessionMetadata) =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const sessions = yield* Session.Service
    const hooks = yield* PluginHooks.Service
    const context = yield* PluginHost.make(plugins, "test")
    yield* ShellEnvPlugin.Plugin.effect(
      metadataOverride === undefined
        ? context
        : {
            ...context,
            session: {
              ...context.session,
              get: (input) =>
                context.session.get(input).pipe(Effect.map((session) => ({ ...session, metadata: metadataOverride }))),
            },
          },
    )
    const create = (directory: string, metadata?: SessionMetadata) =>
      sessions.create({
        title: "unrelated.title",
        location: Location.Ref.make({ directory: AbsolutePath.make(directory) }),
        metadata,
      })
    const shellEnv = (sessionID?: Session.ID, env: Record<string, string | undefined> = { ...inherited }) =>
      Effect.gen(function* () {
        const payload = { command: "true", cwd: ".", timeout: 0, shell: "sh", env, sessionID }
        yield* hooks.trigger("shell", "create.before", payload)
        return payload.env
      })
    return { create, shellEnv }
  })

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
      const { create, shellEnv } = yield* setup({ loom: { __proto__: { role: "inherited" }, ...branch } })
      const seat = yield* create(tmp.path)
      expect(yield* shellEnv(seat.id)).toEqual({
        ...inherited,
        ...runtime(seat.id),
        [`LOOM_${"STEP_".repeat(depth)}LEAF`]: "value",
      })
    }),
  ),
)

it.live("leaves no-session calls untouched and still sets runtime variables on lookup failure", () =>
  Effect.gen(function* () {
    const { shellEnv } = yield* setup()
    const missing = Session.ID.make("ses_missing_shell_env")
    expect(yield* shellEnv()).toEqual(inherited)
    expect(yield* shellEnv(missing)).toEqual({ ...inherited, ...runtime(missing) })
  }),
)
