// Model, agent, and provider lists and the default-model read wait for activation; command reads return snapshots.
// This fixture returns empty lists to test the home and model picker with no entries.
import { defineApp, HOME_PLACEHOLDER } from "../../lib/app"

const empty = { json: { location: { directory: "/tmp/opencode/packages/tui" }, data: [] } }
// The home prompt's placeholder row: its example is random.
const prompt = [HOME_PLACEHOLDER]

export default defineApp({
  routes: ["/api/agent", "/api/model", "/api/provider", "/api/command"].map((path) => ({ path, ...empty })),
  steps: [
    { checkpoint: "home", until: "Ask anything", masks: prompt },
    { keys: ["ctrl+x", "m"] },
    { checkpoint: "models", until: "Free models" },
  ],
})
