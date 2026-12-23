import fs from "fs/promises"
import path from "path"
import { expect } from "bun:test"
import { Session } from "@opencode/core/session"
import type { SessionMetadata } from "@opencode/schema/session-metadata"
import { Effect } from "effect"
import { testEffect } from "../lib/effect"
import { withTempDir } from "../fixture/tmpdir"
import { PluginTestLayer } from "./fixture"
import { dispatchContext, setup, withWarnings, workspace } from "./shell-env-fixture"

const it = testEffect(PluginTestLayer)

// What a shell call still gets when the workspace gives no project: the session and the harness.
const noProject = (sessionID: Session.ID) => ({ LOOM_SESSION_ID: sessionID, LOOM_HARNESS: "opencode" })

const inherited = {
  LOOM_LANE: "stale.lane",
  LOOM_PROJECT: "stale",
  LOOM_ROLE: "stale",
  LOOM_WORKSPACE: "stale",
  LOOM_ITEM_REPOSITORY: "stale",
  LOOM_ITEM_REGISTER: "stale",
  LOOM_ITEM_ID: "stale",
  LOOM_SESSION_ID: "stale",
  LOOM_HARNESS: "stale",
  PATH: "/bin",
}

it.live("a seat with invalid dispatch context reads its project from the workspace manifest and has no lane", () =>
  withTempDir((tmp) =>
    Effect.gen(function* () {
      const { create, shellEnv } = yield* setup
      yield* workspace(tmp.path, "loom-delivery")
      const seat = yield* create("implementer", path.join(tmp.path, "project-member", "subdir"), {
        loom: { ...dispatchContext, workspace: 1 },
      })
      expect(yield* shellEnv(seat.id)).toEqual({
        LOOM_PROJECT: "loom-delivery",
        LOOM_SESSION_ID: seat.id,
        LOOM_HARNESS: "opencode",
      })
    }),
  ),
)

it.live("concurrent shell calls in different workspaces each read their own session and project", () =>
  withTempDir((tmp) =>
    Effect.gen(function* () {
      const { create, shellEnv } = yield* setup
      const first = path.join(tmp.path, "first")
      const second = path.join(tmp.path, "second")
      yield* workspace(first, "alpha")
      yield* workspace(second, "beta")
      const a = yield* create("seat a", first)
      const b = yield* create("seat b", second)
      const results = yield* Effect.all(
        Array.from({ length: 20 }, (_, index) => shellEnv(index % 2 === 0 ? a.id : b.id)),
        { concurrency: "unbounded" },
      )
      expect(results).toEqual(
        Array.from({ length: 20 }, (_, index) =>
          index % 2 === 0
            ? { LOOM_PROJECT: "alpha", LOOM_SESSION_ID: a.id, LOOM_HARNESS: "opencode" }
            : { LOOM_PROJECT: "beta", LOOM_SESSION_ID: b.id, LOOM_HARNESS: "opencode" },
        ),
      )
    }),
  ),
)

it.live("dispatch item and chore shell calls map only their own context", () =>
  withTempDir((tmp) =>
    Effect.gen(function* () {
      const { create, shellEnv } = yield* setup
      yield* workspace(tmp.path, "from-manifest")
      const item = yield* create("different.lane", tmp.path, {
        loom: { ...dispatchContext, finished: true, PATH: "/not-exported", LOOM_EXTRA: "not-exported" },
      })
      const chore = yield* create("different.lane", tmp.path, {
        loom: { ...dispatchContext, lane: "loom.dashboard", role: "implementer", workspace: "/work/chore", item: null },
      })
      const results = yield* Effect.all([shellEnv(item.id, { ...inherited }), shellEnv(chore.id, { ...inherited })], {
        concurrency: "unbounded",
      })
      expect(results).toEqual([
        {
          ...noProject(item.id),
          PATH: "/bin",
          LOOM_PROJECT: "from-manifest",
          LOOM_LANE: "loom.catalog",
          LOOM_ROLE: "planner",
          LOOM_WORKSPACE: "/work/sample",
          LOOM_ITEM_REPOSITORY: "loom/loom",
          LOOM_ITEM_REGISTER: "docs/backlog/catalog",
          LOOM_ITEM_ID: "LCT-021",
        },
        {
          ...noProject(chore.id),
          PATH: "/bin",
          LOOM_PROJECT: "from-manifest",
          LOOM_LANE: "loom.dashboard",
          LOOM_ROLE: "implementer",
          LOOM_WORKSPACE: "/work/chore",
        },
      ])
    }),
  ),
)

it.live("a session with no manifest and no lane title has no project and no lane", () =>
  withTempDir((tmp) =>
    Effect.gen(function* () {
      const { create, shellEnv } = yield* setup
      const plain = yield* create("Fix the README.md", tmp.path)
      expect(yield* shellEnv(plain.id, { ...inherited })).toEqual({
        PATH: "/bin",
        ...noProject(plain.id),
      })
    }),
  ),
)

it.live("missing and malformed dispatch contexts leave lane titles authoritative", () =>
  withTempDir((tmp) =>
    Effect.gen(function* () {
      const { create, shellEnv } = yield* setup
      yield* workspace(tmp.path, "from-manifest")
      const partial = { lane: "loom.catalog", role: "planner", workspace: "/work/sample" }
      const malformed: SessionMetadata[string][] = [
        null,
        [],
        "not-an-object",
        { laneLead: "other.lane", finished: true },
        partial,
        { ...dispatchContext, role: 1 },
        { ...dispatchContext, lane: "" },
        { ...dispatchContext, workspace: "/work/\0invalid" },
        { ...dispatchContext, item: { repository: "loom/loom", register: "docs/backlog/catalog" } },
        { ...dispatchContext, item: { ...dispatchContext.item, id: "LCT-\0invalid" } },
      ]
      for (const loom of malformed) {
        const lead = yield* create("loom.opencode", tmp.path, { loom })
        expect(yield* shellEnv(lead.id, { ...inherited })).toEqual({
          ...noProject(lead.id),
          PATH: "/bin",
          LOOM_LANE: "loom.opencode",
          LOOM_PROJECT: "loom",
        })
      }
    }),
  ),
)

it.live("a shell call with no session id leaves the environment unchanged", () =>
  Effect.gen(function* () {
    const { shellEnv } = yield* setup
    expect(yield* shellEnv(undefined, { ...inherited })).toEqual(inherited)
  }),
)

type Warned = { message: string; file: string; detail: unknown }

// A workspace file the plugin cannot use never stops the shell call: the session and the harness are still set, the
// session has no project, and one warning names the file and what was wrong with it. `warned` is the whole warning,
// with `file` relative to the workspace root; undefined where nothing may be logged.
const unusable = (
  name: string,
  files: { manifest?: string; card?: string },
  warned: Warned | undefined,
  damage: (root: string) => Promise<void> = async () => {},
  repair: (root: string) => Promise<void> = async () => {},
  test: typeof it.live.skip = it.live,
) =>
  test(`${name} leaves the shell call running with no project`, () =>
    withTempDir((tmp) =>
      Effect.gen(function* () {
        const { create, shellEnv } = yield* setup
        yield* workspace(tmp.path, "loom-delivery", files)
        yield* Effect.promise(() => damage(tmp.path))
        const seat = yield* create("implementer", path.join(tmp.path, "project-member"))
        const result = yield* withWarnings(shellEnv(seat.id)).pipe(
          Effect.ensuring(Effect.promise(() => repair(tmp.path))),
        )
        expect(result.value).toEqual(noProject(seat.id))
        expect(result.warnings).toEqual(
          warned === undefined
            ? []
            : [[warned.message, { file: path.join(tmp.path, warned.file), detail: warned.detail }]],
        )
      }),
    ),
  )

const MANIFEST = ".supervisor/manifest.json"
const CARD = "project-member/.loom.yml"

unusable(
  "a card with a YAML syntax error",
  { card: "profile:\n  project: { name: x\n  bad: [unclosed\n" },
  { message: "shell environment could not use a card", file: CARD, detail: expect.stringContaining("YAMLException") },
)
unusable(
  "a card without profile.project.name",
  { card: "profile:\n  harness: opencode\n" },
  { message: "shell environment could not use a card", file: CARD, detail: expect.stringContaining("project") },
)
unusable(
  "a manifest that is not JSON",
  { manifest: "{ not json" },
  { message: "shell environment could not use a manifest", file: MANIFEST, detail: expect.stringContaining("JSON") },
)
unusable(
  "a manifest whose members are not a list",
  { manifest: JSON.stringify({ members: "project-member" }) },
  { message: "shell environment could not use a manifest", file: MANIFEST, detail: expect.stringContaining("members") },
)
unusable(
  "a manifest with two project members",
  {
    manifest: JSON.stringify({
      members: [
        { dir: "project-member", role: "project" },
        { dir: "base-member", role: "project" },
      ],
    }),
  },
  { message: "shell environment found a manifest without one project member", file: MANIFEST, detail: "2 project members" },
)
unusable(
  "a manifest with no project member",
  { manifest: JSON.stringify({ members: [{ dir: "base-member", role: "base" }] }) },
  { message: "shell environment found a manifest without one project member", file: MANIFEST, detail: "0 project members" },
)
unusable(
  "a manifest that cannot be read",
  {},
  { message: "shell environment could not read a file", file: MANIFEST, detail: expect.any(String) },
  async (root) => {
    await fs.rm(path.join(root, ".supervisor", "manifest.json"))
    await fs.mkdir(path.join(root, ".supervisor", "manifest.json"))
  },
)
unusable(
  "a card that cannot be read",
  {},
  { message: "shell environment could not read a file", file: CARD, detail: expect.any(String) },
  async (root) => {
    await fs.rm(path.join(root, "project-member", ".loom.yml"))
    await fs.mkdir(path.join(root, "project-member", ".loom.yml"))
  },
)
unusable(
  "a card that does not exist",
  {},
  { message: "shell environment could not read a file", file: CARD, detail: expect.stringContaining("NotFound") },
  async (root) => {
    await fs.rm(path.join(root, "project-member", ".loom.yml"))
  },
)

// Permission modes do not bind root.
const permissioned = process.getuid?.() === 0 ? it.live.skip : it.live
unusable(
  "a manifest the process may not read",
  {},
  { message: "shell environment could not read a file", file: MANIFEST, detail: expect.stringContaining("PermissionDenied") },
  (root) => fs.chmod(path.join(root, ".supervisor", "manifest.json"), 0),
  (root) => fs.chmod(path.join(root, ".supervisor", "manifest.json"), 0o644),
  permissioned,
)
unusable(
  "a card the process may not read",
  {},
  { message: "shell environment could not read a file", file: CARD, detail: expect.stringContaining("PermissionDenied") },
  (root) => fs.chmod(path.join(root, "project-member", ".loom.yml"), 0),
  (root) => fs.chmod(path.join(root, "project-member", ".loom.yml"), 0o644),
  permissioned,
)
// The search for the manifest fails where a directory on the way cannot be searched; the warning names the session's
// directory, the search's start.
unusable(
  "a workspace directory the process may not search",
  {},
  { message: "shell environment could not search for a manifest", file: "project-member", detail: expect.stringContaining("PermissionDenied") },
  (root) => fs.chmod(path.join(root, ".supervisor"), 0),
  (root) => fs.chmod(path.join(root, ".supervisor"), 0o755),
  permissioned,
)

// A title is a lane address only when the whole title is `<project>.<lane>`.
for (const title of ["x.y z", "a.b.c", "see x.y"]) {
  it.live(`the title "${title}" is not a lane address`, () =>
    withTempDir((tmp) =>
      Effect.gen(function* () {
        const { create, shellEnv } = yield* setup
        const session = yield* create(title, tmp.path)
        expect(yield* shellEnv(session.id)).toEqual(noProject(session.id))
      }),
    ),
  )
}

it.live("a session id that names no session leaves the shell call running with the session and harness", () =>
  Effect.gen(function* () {
    const { shellEnv } = yield* setup
    const missing = Session.ID.make("ses_missing_shell_env")
    expect(yield* shellEnv(missing)).toEqual(noProject(missing))
  }),
)
