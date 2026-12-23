import fs from "fs/promises"
import path from "path"
import { Location } from "@opencode/core/location"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { PluginHost } from "@opencode/core/plugin/host"
import { ShellEnvPlugin } from "@opencode/core/plugin/shell-env"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import type { SessionMetadata } from "@opencode/schema/session-metadata"
import { Effect, Logger } from "effect"

export const dispatchContext = {
  lane: "loom.catalog",
  role: "planner",
  workspace: "/work/sample",
  item: { repository: "loom/loom", register: "docs/backlog/catalog", id: "LCT-021" },
} as const

// A workspace as materialization leaves it: a manifest under .supervisor and the project member's card.
export const workspace = (
  root: string,
  project: string,
  files: { manifest?: string; card?: string } = {},
): Effect.Effect<void> =>
  Effect.promise(async () => {
    await fs.mkdir(path.join(root, ".supervisor"), { recursive: true })
    await fs.mkdir(path.join(root, "base-member"), { recursive: true })
    await fs.mkdir(path.join(root, "project-member"), { recursive: true })
    await fs.writeFile(
      path.join(root, ".supervisor", "manifest.json"),
      files.manifest ??
        JSON.stringify({
          version: 1,
          members: [
            { dir: "base-member", role: "base" },
            { dir: "project-member", role: "project" },
          ],
        }),
    )
    await fs.writeFile(
      path.join(root, "project-member", ".loom.yml"),
      files.card ?? `profile:\n  project: { name: ${project}, repository: ${project} }\n`,
    )
  })

type Env = Record<string, string | undefined>

export const setup = Effect.gen(function* () {
  const plugins = yield* Plugin.Service
  const sessions = yield* Session.Service
  const hooks = yield* PluginHooks.Service
  const context = yield* PluginHost.make(plugins, "test")
  yield* ShellEnvPlugin.Plugin.effect(context)
  const create = (title: string, directory: string, metadata?: SessionMetadata) =>
    sessions.create({ title, location: Location.Ref.make({ directory: AbsolutePath.make(directory) }), metadata })
  const shellEnv = (sessionID: Session.ID | undefined, env: Env = {}) =>
    Effect.gen(function* () {
      const payload = { command: "true", cwd: ".", timeout: 0, shell: "sh", env, ...(sessionID ? { sessionID } : {}) }
      yield* hooks.trigger("shell", "create.before", payload)
      return payload.env
    })
  return { create, shellEnv }
})

// The warnings an effect logs, each as the logged values: the message, then its fields.
export const withWarnings = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.gen(function* () {
    const warnings: unknown[] = []
    const value = yield* effect.pipe(
      Effect.provide(
        Logger.layer([
          Logger.make((entry) => {
            if (entry.logLevel === "Warn") warnings.push(entry.message)
          }),
        ]),
      ),
    )
    return { value, warnings }
  })
