export * as ShellEnvPlugin from "./shell-env.js"

import { define } from "@opencode/plugin/effect/plugin"
import type { ShellCreateBefore } from "@opencode/plugin/effect/shell"
import { Effect } from "effect"

const LANE_ADDRESS = /^([a-z0-9-]+)\.[a-z0-9-]+$/

export const Plugin = define({
  id: "opencode.shell.env",
  effect: Effect.fn("ShellEnvPlugin")(function* (ctx) {
    yield* ctx.shell.hook("create.before", (event: ShellCreateBefore) =>
      Effect.gen(function* () {
        if (event.sessionID === undefined) return
        const session = yield* ctx.session.get({ sessionID: event.sessionID }).pipe(
          Effect.catch((error) =>
            Effect.logWarning("shell environment could not read the session", {
              sessionID: event.sessionID,
              error: String(error),
            }).pipe(Effect.as(undefined)),
          ),
        )
        Object.assign(event.env, projectEnvironment(session?.metadata), {
          LOOM_SESSION_ID: event.sessionID,
          LOOM_HARNESS: "opencode",
        })
      }),
    )
  }),
})

function projectEnvironment(metadata: unknown): Record<string, string> {
  if (!isObject(metadata) || !Object.hasOwn(metadata, "loom") || !isObject(metadata.loom)) return {}
  const projected = new Map<string, string>()
  const pending = [{ prefix: "LOOM", object: metadata.loom }]
  // Shorter paths take precedence; sibling keys break ties in lexical order.
  for (const { prefix, object } of pending) {
    for (const key of Object.keys(object).sort()) {
      const segment = environmentSegment(key)
      if (!segment) continue
      const name = `${prefix}_${segment}`
      const value = object[key]
      if (isObject(value)) {
        pending.push({ prefix: name, object: value })
        continue
      }
      const scalar = environmentValue(value)
      if (scalar !== undefined && !projected.has(name)) projected.set(name, scalar)
    }
  }
  if (!projected.has("LOOM_PROJECT")) {
    const project = LANE_ADDRESS.exec(projected.get("LOOM_LANE") ?? "")?.[1]
    if (project !== undefined) projected.set("LOOM_PROJECT", project)
  }
  return Object.fromEntries(projected)
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
}

function environmentSegment(key: string): string {
  if (!/^[a-zA-Z0-9_-]+$/.test(key)) return ""
  return key
    .replace(/([A-Z])([A-Z][a-z])/g, "$1_$2")
    .replace(/([a-z0-9])([A-Z])/g, "$1_$2")
    .replace(/[_-]+/g, "_")
    .replace(/^_|_$/g, "")
    .toUpperCase()
}

function environmentValue(value: unknown): string | undefined {
  if (typeof value === "string") return value.includes("\0") ? undefined : value
  if (typeof value === "boolean" || (typeof value === "number" && Number.isFinite(value))) return String(value)
  return undefined
}
