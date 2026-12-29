# Client MCP and durable progress

**Draft decision for the Internetisalie fork.** A client can offer tools that
need an open window. Following a build should continue after the window closes.
This proposal separates those lifetimes and describes how a client can recover
the current state without asking the model to poll.

```text
Desktop window ── Client MCP ──► OpenCode ──► session tool catalogue
                                   │
Desktop progress view ◄── snapshots and revisions
                                   │
                         durable registrations
                                   │
                         shared execution observer
                                   │
                         configured provider ──► external run
```

## What exists

Source inspection of [OpenCode 2.6.4-internetisalie.5](https://github.com/internetisalie/opencode/tree/fcfb113c93990e650440c9f91973ec3e6a72820f)
establishes the following boundaries. The proposed integrations below still
need runtime verification.

- The [client helper](../../packages/client/src/mcp.ts) serves tools over a
  WebSocket. Calls can carry the session ID. The helper returns text or images
  and omits server instructions from its initialization response.
- The [MCP registry](../../packages/core/src/mcp/index.ts) scopes attachments
  to a Location. The newest live registration under a name serves its tools.
  A custom responder can supply initialization instructions. The
  [guidance loader](../../packages/core/src/mcp/instructions.ts) includes them
  when a session can reach a tool from that server.
- [Configured connections](../../packages/core/src/mcp/client.ts) support
  Skills, opt-in Apps and Events push. Attached connections lack the equivalent
  negotiation and routing. The tool caller expects a final result and discards
  progress updates. The pinned SDK lacks modern Tasks handling.
- [Automations](../../packages/core/src/automation.ts) can follow a configured
  event source and wake a session. The [job service](../../packages/core/src/job.ts)
  keeps live progress in memory and couples job cancellation to the session.
  Neither provides a durable progress history for an independent external run.

## What belongs to a window

Keep the [upstream attachment model](https://github.com/anomalyco/opencode/pull/57504).
Use a shared client router per server and Location. Bind each sensitive action
to an authorized session, window and connection generation before disclosing
its arguments. Refuse ambiguous destinations. A tab gaining focus supplies
no authority. Invalidate outstanding bindings on disconnect or replacement.

Use [registration instructions](https://github.com/anomalyco/opencode/pull/67382)
for general tool guidance. For example, a Desktop registration can describe
its preview tool. A later TUI request in the same Location may see that
guidance too. Presentation preferences that must expire with one request need
a separate binding to the admitted input. Activate it on delivery, preserve
it across tool continuations and recovery, and clear it on terminal outcome
or a new user input without preferences. First admission wins on retry.
The last delivered user input in a steering batch selects the shared format.

Extend the attached path only when both peers negotiate the capability:

- [Skills](https://modelcontextprotocol.io/extensions/skills/overview):
  distribute instructions that depend on the connected tools. For example,
  `loom-offer-preview` could explain how to use `loom_present` and handle a
  lost acknowledgement. Keep general review procedures in Jacquard. Bind
  selection and approval to server identity, URI and manifest. Verify files
  on demand. A replacement connection cannot serve an earlier binding.
- [Apps](https://modelcontextprotocol.io/extensions/apps/overview):
  preserve tool view metadata and route `ui://` reads and app calls to their
  originating registration. Retain sandbox and permission checks. Return a
  meaningful text result when the client cannot draw the view.

These are fork proposals. Upstream discussions of
[invocation identity and progress](https://github.com/anomalyco/opencode/issues/63257),
[GUI tools](https://github.com/anomalyco/opencode/issues/63642) and
[registration identity](https://github.com/anomalyco/opencode/issues/64325)
describe needs; they do not establish a committed upstream API.

## What survives a window

For an existing Actions run, a server-side provider resolves the authorized
forge, repository, run, attempt and revision. It parses the forge response
and validates source-specific evidence. OpenCode makes the final verification
decision and owns the session anchor, registration and authorized snapshot
reads. Registering a watch never dispatches a build.

Persist the binding and initial snapshot before acknowledging registration.
Resolve a retry by caller, session and registration ID before looking up a
new attempt. Reject a changed source under the same ID. Share one observer
only within the same authorization scope and execution identity. If attempts
cannot be distinguished, report run-level status only.

Stopping observation detaches one registration. The last detach retires the
observer. A subsequent registration gets a new generation and handle, so a
delayed cancellation cannot stop its replacement. Closing a window, interrupting
the agent or cancelling a watch leaves the external run alone.

Persist each snapshot with its source position and revision. On reconnect,
serve changes since the reader's cursor or a fresh snapshot if replay expired.
Reconcile with the source on startup, reconnect, suspected gaps and periodically
while monitoring. An OpenCode outage may leave gaps if the source expires its
history. Show the last successful observation and any gap explicitly.
If evidence is still missing after the run or MCP task ends, continue
checking at a reduced frequency while access remains authorized and the
finished run is retained. Late evidence updates the snapshot without
reopening the task.

### Where MCP helps

[Tasks](https://modelcontextprotocol.io/extensions/tasks/overview) can supply
an optional handle for an external observer. Before creating the observer,
persist an idempotency key for its generation, separate from each caller's
registration ID. If the creation reply is lost, the provider must support
lookup or idempotent creation with that same key. Rotate the key when the
observer retires so a delayed stop cannot target its replacement. The modern
protocol has no generic lookup by that key. Keep the local identity independent
of task expiry. Negotiate the protocol revision explicitly: the modern
`tasks/get` carries terminal results, while the legacy protocol uses a
separate `tasks/result`. Do not retry an arbitrary tool call to recover a watch.

[Events](https://modelcontextprotocol.io/extensions/events/overview) can
prompt an earlier refresh. The fork's default replay horizon is one hour;
its recent event IDs are held in memory. A quiet gap may produce no later
notification. Treat a push as a hint and re-read authoritative state.
Routine progress updates should trigger zero model calls.

An intentional wake-up, such as unread lane mail, has different requirements.
Reconcile unread items on startup and reconnect, deduplicate by lane and
message ID durably, and acknowledge only after recording the action taken.
An advanced event cursor alone cannot prove that the agent handled a message.

### What a successful observation means

Report monitor health, execution conclusion and verification separately.
A healthy observer can report failed CI. A passing workflow can still lack
evidence. For Loom qualification, compare the stored CTRF with every target
from the selected commit. A commit-scoped result alone cannot identify a
particular attempt. Only claim attempt-level verification when a trusted
record binds that attempt to the report digest.

The distinguishing recovery case is a restart midway through a run with
two windows following it. Both should recover the same progress without
redispatching CI, duplicating an agent wake or losing a late report.
An expired cursor, a replacement registration and a report from another
attempt must each remain distinguishable.
