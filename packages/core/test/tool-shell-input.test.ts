import { expect, test } from "bun:test"
import { ShellTool } from "@opencode/core/tool/plugin/shell"
import { Schema } from "effect"

test("rejects shell titles other than strings or null", (): void => {
  const decode = Schema.decodeUnknownSync(ShellTool.Input)
  for (const title of [42, false, [], {}]) {
    expect(() => decode({ command: "echo hello", title })).toThrow(/title/)
  }
})
