import { describe, expect, test } from "bun:test"
import { chmod, readFile, realpath, stat, writeFile } from "node:fs/promises"
import path from "path"
import { Effect, Layer } from "effect"
import { Database } from "@opencode/core/database/database"
import { Global } from "@opencode/util/global"
import { tmpdir } from "./fixture/tmpdir"

// Read while the connection is open: SQLite may remove the sidecars on close.
const openModes = (filename: string) =>
  Effect.runPromise(
    Effect.gen(function* () {
      yield* Layer.build(Database.layer({ path: filename }))
      return yield* Effect.promise(() =>
        Promise.all(["", "-wal", "-shm"].map(async (suffix) => (await stat(filename + suffix)).mode & 0o777)),
      )
    }).pipe(Effect.scoped, Effect.provideService(Global.Service, Global.make({ data: path.dirname(filename) }))),
  )

describe.skipIf(process.platform === "win32")("Database file permissions", () => {
  test("claims a relative database before the data home exists", async () => {
    await using tmp = await tmpdir()
    const data = path.join(tmp.path, "fresh", "opencode")
    const owned = await Effect.runPromise(Effect.scoped(Database.own({ path: "opencode.db" }, data)))
    expect(owned.path).toBe(await realpath(path.join(data, "opencode.db")))
    expect(await Bun.file(owned.path).exists()).toBeTrue()
  })

  test("reading the owner sidecar cannot release the server lock to a second process", async () => {
    await using tmp = await tmpdir()
    const file = path.join(tmp.path, "opencode.db")
    const probe = `
      import { Database } from "@opencode/core/database/database"
      import { Cause, Effect, Exit } from "effect"
      const result = await Effect.runPromiseExit(Effect.scoped(Database.own({ path: process.argv[1] }, ".")))
      if (Exit.isFailure(result)) {
        if (!(Cause.squash(result.cause) instanceof Database.OwnershipError)) throw Cause.squash(result.cause)
        console.log("conflict")
      } else console.log("acquired")
    `
    const check = async () => {
      const child = Bun.spawn([process.execPath, "-e", probe, file], { cwd: path.join(import.meta.dir, "..") })
      const output = await new Response(child.stdout).text()
      expect(await child.exited).toBe(0)
      return output.trim()
    }
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          yield* Database.own({ path: file }, ".")
          yield* Effect.promise(() => readFile(`${file}.owner`))
          expect(yield* Effect.promise(check)).toBe("conflict")
        }),
      ),
    )
    expect(await check()).toBe("acquired")
  }, 30_000)

  test("creates the database and sidecars readable only by the owner", async () => {
    await using tmp = await tmpdir()

    expect(await openModes(path.join(tmp.path, "opencode.db"))).toEqual([0o600, 0o600, 0o600])
  })

  test("tightens an existing database and sidecars", async () => {
    await using tmp = await tmpdir()
    const filename = path.join(tmp.path, "opencode.db")
    await Promise.all(
      ["", "-wal", "-shm"].map(async (suffix) => {
        await writeFile(filename + suffix, "")
        await chmod(filename + suffix, 0o644)
      }),
    )

    expect(await openModes(filename)).toEqual([0o600, 0o600, 0o600])
  })
})
