import { SQLiteError } from "bun:sqlite"
import { SqliteClient } from "@effect/sql-sqlite-bun"
import { Layer } from "effect"
import type { SqlClient } from "effect/sql"

// Match fs-native-extensions in Node without shipping a native addon in the Bun executable.
export async function tryOwnerLock(fd: number) {
  const { dlopen } = await import("bun:ffi")
  if (process.platform === "darwin") {
    const lib = dlopen("/usr/lib/libSystem.B.dylib", { flock: { args: ["i32", "i32"], returns: "i32" } })
    try {
      return lib.symbols.flock(fd, 2 | 4) === 0 // LOCK_EX | LOCK_NB
    } finally {
      lib.close()
    }
  }
  if (process.platform !== "linux" || !["x64", "arm64"].includes(process.arch))
    throw new Error("Unsupported platform for OpenCode database ownership")
  const lib = dlopen("libc.so.6", { fcntl: { args: ["i32", "i32", "ptr"], returns: "i32" } })
  try {
    // Linux x86_64/aarch64 struct flock: F_WRLCK, SEEK_SET, start 0, length 0 (through EOF), pid 0.
    const lock = new Int16Array(16)
    lock[0] = 1
    return lib.symbols.fcntl(fd, 37, lock) === 0 // F_OFD_SETLK
  } finally {
    lib.close()
  }
}

// Opening the database can only fail on a broken file or a lock held past
// busyTimeout; Database.layer treats both as fatal.
export const sqliteLayer = (config: SqliteClient.SqliteClientConfig): Layer.Layer<SqlClient.SqlClient> =>
  Layer.orDie(SqliteClient.layer(config))

// bun:sqlite throws SQLiteError, whose errno is SQLite's extended result code.
export const resultCode = (cause: unknown) => (cause instanceof SQLiteError ? cause.errno : undefined)
