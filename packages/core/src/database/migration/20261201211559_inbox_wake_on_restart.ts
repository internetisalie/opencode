import type { DatabaseMigration } from "../migration.js"

const migration: DatabaseMigration.Migration = {
  id: "20261201211559_inbox_wake_on_restart",
  statements: [
    `ALTER TABLE \`session_inbox\` ADD \`wake_on_restart\` integer DEFAULT false NOT NULL;`,
    `UPDATE session_inbox SET wake_on_restart = 1
      WHERE type = 'synthetic' AND delivery = 'steer'
        AND json_extract(payload, '$.metadata.source') = 'subagent'
        AND EXISTS (
          SELECT 1 FROM session_v2
          WHERE id = session_inbox.session_id AND (idle_outcome IS NULL OR idle_outcome <> 'failed')
        );`,
  ],
}

export default migration
