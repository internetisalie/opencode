import { eq, sql } from "drizzle-orm"
import { Effect } from "effect"
import type { Database } from "../../database/database.js"
import type { Promotable } from "../inbox.js"
import type { SessionSchema } from "../schema.js"
import { SessionInboxTable } from "../sql.js"

type NoticeWakes = Map<SessionSchema.ID, Promotable>

export function noticeWakes(
  db: Database.Interface["db"],
  suspended: ReadonlySet<SessionSchema.ID>,
): Effect.Effect<NoticeWakes> {
  return db
    .select({
      id: SessionInboxTable.session_id,
      input: sql<number>`max(CASE WHEN ${SessionInboxTable.type} = 'synthetic'
        AND ${SessionInboxTable.delivery} = 'steer'
        AND json_extract(${SessionInboxTable.payload}, '$.metadata.source') = 'subagent' THEN 0 ELSE 1 END)`,
    })
    .from(SessionInboxTable)
    .where(eq(SessionInboxTable.wake_on_restart, true))
    .groupBy(SessionInboxTable.session_id)
    .all()
    .pipe(
      Effect.orDie,
      Effect.map(
        (rows) => new Map(rows.filter(({ id }) => !suspended.has(id)).map(({ id, input }) => [
          id,
          input === 0 ? "steer" : "input",
        ])),
      ),
    )
}
