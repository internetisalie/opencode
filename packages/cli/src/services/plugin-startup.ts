import type { OpenCodeClient } from "@opencode/client"
import { Effect, Schedule } from "effect"

// Model, agent, and provider lists and the default-model read wait for activation; other reads return snapshots.
// A cold Location can return an empty plugin list. This helper polls that list before a one-shot command reads.
export const waitForPlugins = (client: OpenCodeClient, directory: string) =>
  Effect.tryPromise((signal) => client.plugin.list({ location: { directory } }, { signal })).pipe(
    Effect.repeat({
      until: (plugins) => plugins.data.length > 0,
      schedule: Schedule.spaced("25 millis").pipe(Schedule.upTo({ duration: "5 seconds" })),
    }),
    Effect.ignore,
  )
