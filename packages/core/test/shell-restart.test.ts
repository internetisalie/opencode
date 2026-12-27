// A foreground shell call across a graceful restart, through the whole app: server 1 runs the turn, prepares a
// handoff and is torn down mid-call, server 2 recovers the command from the same process daemon and resumes the session.
import { describe, expect } from "bun:test"
import path from "path"
import { Context, Deferred, Effect, Exit, Fiber, Layer, Scope, Stream } from "effect"
import type { ChildProcess } from "effect/process"
import { AI } from "@opencode/ai/effect"
import { ChatCompletions } from "@opencode/ai/apis"
import { TestLLM } from "@opencode/ai/testing"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { Flag } from "@opencode/core/flag"
import { Job } from "@opencode/core/job"
import { JobTable } from "@opencode/core/job/sql"
import { Job as JobSchema } from "@opencode/schema/job"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Model } from "@opencode/core/model"
import { Permission } from "@opencode/core/permission"
import { PersistentPty } from "@opencode/core/persistent-pty"
import { Plugin } from "@opencode/core/plugin"
import { Provider } from "@opencode/core/provider"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionStore } from "@opencode/core/session/store"
import { SessionRestart } from "@opencode/core/session/execution/restart"
import { SessionRunnerModel } from "@opencode/core/session/runner/model"
import { Shell } from "@opencode/core/shell"
import { Tool, CallID, durablePhases } from "@opencode/core/tool"
import { Environment } from "@opencode/core/environment/index"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { fakeDaemon } from "./fixture/persistent-pty-daemon"
import { recordingEnvironmentLayer } from "./fixture/environment"
import { tempGlobalLayer } from "./fixture/global"
import { offlineModels } from "./fixture/models"
import { tmpdirScoped } from "./fixture/tmpdir"
import { testEffect } from "./lib/effect"
import { permissionLayer } from "./lib/permission"
import { noToolCalls, toolIdentity } from "./lib/tool"
import { languageModel } from "../../ai/test/lib/model"

const it = testEffect(tempGlobalLayer)
const idleCommand = process.platform === "win32" ? "Start-Sleep -Seconds 60" : "sleep 60"

const model = SessionRunnerModel.node.replace(
  Layer.succeed(SessionRunnerModel.Service, {
    select: (session) => Effect.fail(new SessionRunnerModel.ModelNotSelectedError({ sessionID: session.id })),
    resolve: () =>
      Effect.succeed(
        SessionRunnerModel.resolved(
          languageModel({
            id: "restart",
            provider: "test",
            api: ChatCompletions.with({ baseURL: "https://api.openai.com/v1", metadataKey: "openai" }),
          }),
          {
            capabilities: { tools: true, input: ["text"], output: ["text"] },
            cost: [],
            limit: { context: 200_000, output: 32_000 },
          },
        ),
      ),
  }),
)

// Everything both servers share: the process daemon, the data directory, the database and the model.
const world = Effect.gen(function* () {
  const daemon = yield* fakeDaemon()
  const root = (yield* tmpdirScoped()).path
  const data = path.join(root, "data")
  const global = Global.layerWith({
    data,
    cache: path.join(root, "cache"),
    config: path.join(root, "config"),
    state: path.join(root, "state"),
    tmp: path.join(root, "tmp"),
    bin: path.join(root, "cache", "bin"),
    log: path.join(data, "log"),
    repos: path.join(data, "repos"),
  })
  const database = yield* Layer.build(Database.layer())
  const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
  const project = (yield* tmpdirScoped()).path
  // Every command the servers spawn instead of handing to the daemon.
  const spawns: ChildProcess.Command[] = []
  // A server: the whole app on the shared pieces, torn down when its scope closes. The daemon comes first, as in the
  // server's routes, so it is released after the sessions and jobs.
  const server = (scope: Scope.Scope, flags?: string) => {
    const app = AppNodeBuilder.build(
      LayerNode.group([
        Bus.node,
        Database.node,
        Job.node,
        PersistentPty.node,
        Shell.daemonNode,
        Session.node,
        SessionStore.node,
        LocationServiceMap.node,
        SessionRestart.node,
      ]),
      [
        Global.node.replace(global),
        Database.node.replace(Layer.succeedContext(database)),
        LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.pick(AI.Service)(llm))),
        PersistentPty.node.replace(PersistentPty.configured(daemon.options)),
        Environment.node.replace(recordingEnvironmentLayer(spawns)),
        Permission.node.replace(permissionLayer({ assert: () => Effect.void })),
        Watcher.node.replace(Watcher.configured({ enabled: false })),
        offlineModels,
        model,
      ],
    )
    return Layer.buildWithScope(
      flags === undefined ? app : Layer.provide(app, Layer.succeed(Flag.Overrides, flags)),
      scope,
    )
  }
  const shellSpawns = () => spawns.filter((spawn) => JSON.stringify(spawn).includes(idleCommand))
  return { daemon, llm: Context.get(llm, TestLLM.Test), project, server, shellSpawns }
})

const shellCall = (sessions: Session.Interface, sessionID: Session.ID) =>
  sessions
    .context(sessionID)
    .pipe(
      Effect.map((messages) =>
        messages.flatMap((message) =>
          message.type === "assistant" ? message.content.filter((part) => part.type === "tool") : [],
        ),
      ),
    )

const until = (check: () => boolean) =>
  Effect.gen(function* () {
    while (!check()) yield* Effect.sleep(5)
  })

// A persistent shell left running by a server that handed its daemon over, and the next server, not yet swept.
const handedOver = Effect.gen(function* () {
  const { daemon, llm, project, server } = yield* world
  const first = yield* Scope.make()
  const one = yield* server(first, "subagent_join")
  const session = yield* Context.get(one, Session.Service).create({
    location: { directory: AbsolutePath.make(project) },
    agent: Agent.ID.make("build"),
    model: Model.Ref.make({ id: Model.ID.make("restart"), providerID: Provider.ID.make("test") }),
  })
  const shellPhases = (app: typeof one) =>
    Effect.gen(function* () {
      const services = Context.get(app, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      const tools = yield* Tool.Service.use((tools) => tools.list()).pipe(Effect.provide(services))
      return durablePhases(tools.find((tool) => tool.id === "shell")!.execute)!
    })
  const context: Tool.Context = {
    sessionID: session.id,
    agent: toolIdentity.agent,
    messageID: toolIdentity.messageID,
    id: CallID.make("call-handed-over"),
    progress: () => Effect.void,
    tool: noToolCalls,
  }
  const data = yield* (yield* shellPhases(one)).start({ command: idleCommand, persistent: true }, context)
  const shellID = String((data as { shellID: string }).shellID)
  // Jobs only the database will hold for the next server: a command that is gone, and a subagent.
  const child = yield* Context.get(one, Session.Service).create({
    parentID: session.id,
  })
  yield* Context.get(one, Job.Service).start({
    id: "sh_gone",
    type: "shell",
    recovery: { kind: "shell", sessionID: session.id, shellID: "sh_gone", command: "sleep 60" },
    run: Effect.never,
    background: true,
  })
  yield* Context.get(one, Job.Service).start({
    id: child.id,
    type: "subagent",
    recovery: {
      kind: "subagent",
      parentSessionID: session.id,
      childSessionID: child.id,
      agent: "general",
      description: "Look around",
    },
    run: Effect.never,
    background: true,
  })
  expect(yield* Context.get(one, PersistentPty.Service).handoff()).not.toBeNull()
  yield* Scope.close(first, Exit.void)

  const second = yield* Scope.make()
  yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
  const two = yield* server(second, "subagent_join")
  const command = daemon.processes.find((item) => item.mode === "pipe" && item.pipe?.metadata.id === shellID)!
  expect(command.lifecycle.status).toBe("running")
  return { daemon, llm, two, session, shellID, child, command, data, context, shellPhases }
})

const running = (jobs: Job.Interface) =>
  Effect.map(jobs.backgroundJobs, (items) => items.filter((item) => item.status === "running").map((item) => item.id))

// A shell notice is either still in the inbox or promoted into the session's messages after delivery woke it.
const shellNotices = (sessions: Session.Interface, sessionID: Session.ID, jobID: string) =>
  Effect.gen(function* () {
    const [inbox, messages] = yield* Effect.all([sessions.inbox(sessionID), sessions.context(sessionID)])
    const notices = [
      ...inbox.flatMap((item) =>
        item.type === "synthetic" &&
        item.payload.metadata?.source === "shell" &&
        item.payload.metadata?.jobID === jobID
          ? [{ id: item.id, metadata: item.payload.metadata }]
          : [],
      ),
      ...messages.flatMap((message) =>
        message.type === "synthetic" &&
        message.metadata?.source === "shell" &&
        message.metadata?.jobID === jobID
          ? [{ id: message.id, metadata: message.metadata }]
          : [],
      ),
    ]
    return [...new Map(notices.map((notice) => [notice.id, notice])).values()]
  })

describe("stored shell jobs after a restart", () => {
  it.live("a cancel before the sweep stops a command that still runs", () =>
    Effect.gen(function* () {
      const { two, shellID, command } = yield* handedOver
      const jobs = Context.get(two, Job.Service)

      expect((yield* jobs.cancel(shellID))?.status).toBe("cancelled")
      yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
      yield* jobs.cancel(shellID)

      yield* until(() => command.lifecycle.status === "exited")
      expect(yield* running(jobs)).not.toContain(shellID)
    }),
  )

  // The managed server runs the whole sweep and an unmanaged one only its shell jobs.
  for (const name of ["resumeSuspendedSessions", "recoverShellJobs"] as const)
  it.live(`a cancel while ${name} waits for the location stops the command and stays cancelled`, () =>
    Effect.gen(function* () {
      const { daemon, two, shellID, command } = yield* handedOver
      const jobs = Context.get(two, Job.Service)
      const listed = daemon.ops.filter((op) => op === "list").length
      let release = () => {}
      daemon.holdList.until = new Promise<void>((resolve) => (release = resolve))

      const sweep = yield* Context.get(two, SessionRestart.Service)[name].pipe(
        Effect.forkChild({ startImmediately: true }),
      )
      yield* until(() => daemon.ops.filter((op) => op === "list").length > listed)
      const cancel = yield* jobs.cancel(shellID).pipe(Effect.forkChild({ startImmediately: true }))
      daemon.holdList.until = undefined
      release()

      expect((yield* Fiber.join(cancel))?.status).toBe("cancelled")
      yield* Fiber.join(sweep)
      yield* until(() => command.lifecycle.status === "exited")
      expect(yield* running(jobs)).not.toContain(shellID)
    }),
  )

  it.live("a shell call's cancel stops a command taken over from the last server", () =>
    Effect.gen(function* () {
      const { two, session, shellID, command, data, context, shellPhases } = yield* handedOver
      const jobs = Context.get(two, Job.Service)
      const sessions = Context.get(two, Session.Service)

      yield* (yield* shellPhases(two)).cancel!(data, context)

      yield* until(() => command.lifecycle.status === "exited")
      // The cancel phase stops the shell itself; the stored row stays running for the sweep to settle with one notice.
      expect((yield* jobs.backgroundJobs).find((item) => item.id === shellID)).toMatchObject({ status: "running" })
      expect(yield* shellNotices(sessions, session.id, shellID)).toEqual([])

      yield* Context.get(two, SessionRestart.Service).recoverShellJobs
      let notices = yield* shellNotices(sessions, session.id, shellID)
      for (let attempt = 0; attempt < 1_000 && notices.length === 0; attempt++) {
        notices = yield* shellNotices(sessions, session.id, shellID)
        if (notices.length === 0) yield* Effect.sleep(5)
      }
      expect(notices).toHaveLength(1)
      expect(notices[0]!.metadata).toMatchObject({ source: "shell", jobID: shellID })
      expect((yield* jobs.backgroundJobs).find((item) => item.id === shellID)).toBeUndefined()
    }),
  )

  it.live("recovering shell jobs keeps a command that still runs, and publishes one that is gone", () =>
    Effect.gen(function* () {
      const { daemon, two, shellID } = yield* handedOver
      const jobs = Context.get(two, Job.Service)
      const seen: Array<JobSchema.Info> = []
      yield* Context.get(two, Bus.Service)
        .subscribe(JobSchema.Event.Updated)
        .pipe(
          Stream.runForEach((event) => Effect.sync(() => void seen.push(event.data.info))),
          Effect.forkScoped({ startImmediately: true }),
        )

      yield* Context.get(two, SessionRestart.Service).recoverShellJobs

      expect(yield* running(jobs)).toContain(shellID)
      expect((yield* jobs.get(shellID))?.status).toBe("running")
      expect(yield* running(jobs)).not.toContain("sh_gone")
      yield* until(() => seen.some((info) => info.id === "sh_gone"))
      expect(seen).toContainEqual(expect.objectContaining({ id: "sh_gone", status: "cancelled" }))
      expect(daemon.ops).not.toContain("signal")
      yield* jobs.cancel(shellID, { quiet: true })
    }),
  )

  it.live("recovering shell jobs leaves a job this server is running alone", () =>
    Effect.gen(function* () {
      const { two, session } = yield* handedOver
      const jobs = Context.get(two, Job.Service)
      yield* jobs.start({
        id: "sh_mine",
        type: "shell",
        recovery: { kind: "shell", sessionID: session.id, shellID: "sh_mine", command: "sleep 60" },
        run: Effect.never,
        background: true,
      })

      yield* Context.get(two, SessionRestart.Service).recoverShellJobs

      expect((yield* jobs.get("sh_mine"))?.status).toBe("running")
    }),
  )

  it.live("a cancel of a stored shell job that nothing runs gives its notice at once", () =>
    Effect.gen(function* () {
      const { two, session, shellID } = yield* handedOver
      const jobs = Context.get(two, Job.Service)
      const sessions = Context.get(two, Session.Service)

      expect((yield* jobs.cancel("sh_gone"))?.status).toBe("cancelled")

      const notices = JSON.stringify(yield* sessions.inbox(session.id))
      expect(notices).toContain("sh_gone")
      expect((yield* jobs.pendingBackground).map((item) => item.id)).not.toContain("sh_gone")
      expect((yield* jobs.pendingBackground).map((item) => item.id)).toContain(shellID)
      yield* jobs.cancel(shellID, { quiet: true })
    }),
  )

  it.live("a cancel of a stored shell job during the sweep waits, then gives one correct notice", () =>
    Effect.gen(function* () {
      const { daemon, two, session, shellID, command } = yield* handedOver
      const jobs = Context.get(two, Job.Service)
      const sessions = Context.get(two, Session.Service)
      const listed = daemon.ops.filter((op) => op === "list").length
      let release = () => {}
      daemon.holdList.until = new Promise<void>((resolve) => (release = resolve))
      yield* Effect.gen(function* () {
        const sweep = yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions.pipe(
          Effect.forkChild({ startImmediately: true }),
        )
        yield* until(() => daemon.ops.filter((op) => op === "list").length > listed)
        const cancelStarted = yield* Deferred.make<void>()
        const cancel = yield* Effect.gen(function* () {
          yield* Deferred.succeed(cancelStarted, undefined)
          return yield* jobs.cancel(shellID)
        }).pipe(Effect.forkChild({ startImmediately: true }))
        yield* Deferred.await(cancelStarted)
        yield* Effect.yieldNow
        expect(cancel.pollUnsafe()).toBeUndefined()

        daemon.holdList.until = undefined
        release()
        yield* Fiber.join(sweep)
        expect((yield* Fiber.join(cancel))?.status).toBe("cancelled")
      }).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            daemon.holdList.until = undefined
            release()
          }),
        ),
      )
      yield* until(() => command.lifecycle.status === "exited")
      let notices = yield* shellNotices(sessions, session.id, shellID)
      for (let attempt = 0; attempt < 1_000 && notices.length === 0; attempt++) {
        notices = yield* shellNotices(sessions, session.id, shellID)
        if (notices.length === 0) yield* Effect.sleep(5)
      }
      expect(notices).toHaveLength(1)
      expect(notices[0]!.metadata).toMatchObject({ source: "shell", jobID: shellID, state: "cancelled" })
      expect((yield* jobs.get(shellID))?.status).not.toBe("running")
    }),
  )

  it.live("a cancel waits for recoverShellJobs and then its shell row gets one notice", () =>
    Effect.gen(function* () {
      const { daemon, two, shellID } = yield* handedOver
      const jobs = Context.get(two, Job.Service)
      const sessions = Context.get(two, Session.Service)
      const other = yield* sessions.create({
        location: { directory: AbsolutePath.make((yield* tmpdirScoped()).path) },
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: Model.ID.make("restart"), providerID: Provider.ID.make("test") }),
      })
      const services = Context.get(two, LocationServiceMap.Service).get(other.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      const db = Context.get(two, Database.Service).db
      const rowID = "sh_cancel_other"
      yield* db
        .insert(JobTable)
        .values({
          notification_id: SessionMessage.ID.create(),
          id: rowID,
          session_id: other.id,
          child_session_id: null,
          kind: "shell",
          title: idleCommand,
          status: "running",
          recovery: { kind: "shell", sessionID: other.id, shellID: "sh_missing_other", command: idleCommand },
          time_created: 9_000_000_000_000,
          time_updated: 9_000_000_000_000,
        })
        .run()
        .pipe(Effect.orDie)

      const listed = daemon.ops.filter((op) => op === "list").length
      let release = () => {}
      daemon.holdList.until = new Promise<void>((resolve) => (release = resolve))
      yield* Effect.gen(function* () {
        const sweep = yield* Context.get(two, SessionRestart.Service).recoverShellJobs.pipe(
          Effect.forkChild({ startImmediately: true }),
        )
        yield* until(() => daemon.ops.filter((op) => op === "list").length > listed)
        const cancelStarted = yield* Deferred.make<void>()
        const cancel = yield* Effect.gen(function* () {
          yield* Deferred.succeed(cancelStarted, undefined)
          return yield* jobs.cancel(rowID)
        }).pipe(Effect.forkChild({ startImmediately: true }))
        yield* Deferred.await(cancelStarted)
        for (let attempt = 0; attempt < 100 && cancel.pollUnsafe() === undefined; attempt++) yield* Effect.yieldNow
        expect(cancel.pollUnsafe()).toBeUndefined()

        daemon.holdList.until = undefined
        release()
        yield* Fiber.join(sweep)
        yield* Fiber.join(cancel)
      }).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            daemon.holdList.until = undefined
            release()
          }),
        ),
      )
      let notices = yield* shellNotices(sessions, other.id, rowID)
      for (let attempt = 0; attempt < 1_000 && notices.length === 0; attempt++) {
        notices = yield* shellNotices(sessions, other.id, rowID)
        if (notices.length === 0) yield* Effect.sleep(5)
      }
      expect(notices).toHaveLength(1)
      expect(notices[0]!.metadata).toMatchObject({ source: "shell", jobID: rowID, state: "cancelled" })
      expect((yield* jobs.pendingBackground).map((item) => item.id)).not.toContain(rowID)
      yield* jobs.cancel(shellID, { quiet: true })
    }),
  )
})

describe("shell commands across a graceful restart", () => {
  for (const finished of [false, true])
    it.live(
      `settles a foreground call ${finished ? "whose command finished during the restart" : "whose command still runs"} and resumes its session`,
      () =>
        Effect.gen(function* () {
          const { daemon, llm, project, server } = yield* world
          let turns = 0
          yield* llm.serve((request) =>
            request.tools.some((tool) => tool.name === "shell") && turns++ === 0
              ? TestLLM.toolCall("call-restart", "shell", { command: idleCommand, title: "Wait for release" })
              : TestLLM.text("Done", "done"),
          )

          const first = yield* Scope.make()
          const one = yield* server(first)
          const sessions = Context.get(one, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: Model.ID.make("restart"), providerID: Provider.ID.make("test") }),
          })
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(
            Effect.provide(Context.get(one, LocationServiceMap.Service).get(session.location)),
          )
          yield* sessions.prompt({ sessionID: session.id, text: "run it" })
          yield* until(() => daemon.processes.length === 1 && daemon.waiters(daemon.processes[0]!.id) > 0)
          const command = daemon.processes[0]!
          // A graceful restart: the server hands its daemon over to the next one, then shuts down.
          expect(yield* Context.get(one, PersistentPty.Service).handoff()).not.toBeNull()
          yield* Scope.close(first, Exit.void)

          expect(command.lifecycle.status).toBe("running")
          expect(daemon.ops).not.toContain("signal")
          expect(turns).toBe(1)
          if (finished) {
            daemon.output(command.id, "finished output\n")
            daemon.exit(command.id, 0)
          }

          const second = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
          const two = yield* server(second)
          const resumed = Context.get(two, Session.Service)
          yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
          yield* until(() => turns >= 2)
          const shellID = String(command.pipe?.metadata.id)
          expect(yield* shellCall(resumed, session.id)).toMatchObject([
            {
              id: "call-restart",
              state: {
                status: "completed",
                content: [
                  {
                    type: "text",
                    text: expect.stringContaining(`Command moved to the background (shell ID: ${shellID})`),
                  },
                  { type: "text", text: expect.stringContaining("You will be notified automatically") },
                ],
              },
            },
          ])
          if (!finished) {
            const jobs = Context.get(two, Job.Service)
            expect(yield* jobs.backgroundJobs).toMatchObject([
              { shellID, status: "running", title: "Wait for release", command: idleCommand },
            ])
            yield* resumed.wait(session.id)
            expect(turns).toBe(2)
            daemon.exit(command.id, 0)
            yield* until(() => turns >= 3)
          }
          // Either way the session hears how it ended.
          const notices = Effect.map(resumed.context(session.id), (messages) =>
            messages.filter((message) => message.type === "synthetic" && message.metadata?.source === "shell"),
          )
          while ((yield* notices).length === 0) yield* Effect.sleep(5)
          expect((yield* notices)[0]).toMatchObject({ metadata: { shellID, state: "completed" } })
          if (finished) expect((yield* notices)[0]).toMatchObject({ text: expect.stringContaining("finished output") })
          yield* resumed.wait(session.id)
        }),
    )

  // Without a handoff nothing takes the commands over: the shutdown stops them, while the daemon is still reachable.
  for (const starting of [false, true])
    it.live(
      `stops a command ${starting ? "still being created" : "a foreground call waits on"} when the server shuts down without a handoff`,
      () =>
        Effect.gen(function* () {
          const { daemon, llm, project, server, shellSpawns } = yield* world
          let turns = 0
          yield* llm.serve((request) =>
            request.tools.some((tool) => tool.name === "shell") && turns++ === 0
              ? TestLLM.toolCall("call-shutdown", "shell", { command: idleCommand })
              : TestLLM.text("Done", "done"),
          )
          let release = () => {}
          if (starting) daemon.holdCreate.until = new Promise<void>((resolve) => (release = resolve))

          const first = yield* Scope.make()
          const one = yield* server(first)
          const sessions = Context.get(one, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: Model.ID.make("restart"), providerID: Provider.ID.make("test") }),
          })
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(
            Effect.provide(Context.get(one, LocationServiceMap.Service).get(session.location)),
          )
          yield* sessions.prompt({ sessionID: session.id, text: "run it" })
          if (starting) yield* until(() => daemon.ops.includes("create_pipe"))
          else yield* until(() => daemon.processes.length === 1 && daemon.waiters(daemon.processes[0]!.id) > 0)

          const closing = yield* Scope.close(first, Exit.void).pipe(Effect.forkChild({ startImmediately: true }))
          if (starting) {
            yield* Effect.sleep(20)
            daemon.holdCreate.until = undefined
            release()
          }
          yield* Fiber.join(closing)

          // The command reached the daemon, and the shutdown stopped it there; nothing was spawned instead.
          const command = daemon.processes[0]
          expect(command).toBeDefined()
          expect(daemon.requests).toContainEqual(
            expect.objectContaining({ op: "signal", id: command?.id, signal: "SIGTERM" }),
          )
          expect(command?.lifecycle.status).toBe("exited")
          expect(shellSpawns()).toEqual([])

          // The call was settled on the way down, and the next server resumes the session.
          const second = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
          const two = yield* server(second)
          const resumed = Context.get(two, Session.Service)
          expect(yield* shellCall(resumed, session.id)).toMatchObject([
            {
              id: "call-shutdown",
              state: { status: "error", error: { type: "aborted", message: "Tool execution interrupted" } },
            },
          ])
          yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
          yield* until(() => turns >= 2)
          yield* resumed.wait(session.id)
        }),
    )

  it.live("keeps a running Code Mode persistent shell after its execute call completed across a graceful restart", () =>
    Effect.gen(function* () {
      const { daemon, llm, project, server } = yield* world
      const persistentCommand = process.platform === "win32" ? "Start-Sleep -Seconds 120" : "sleep 120"
      let persistentStarted = false
      let firstFinished = false
      let holdStarted = false
      yield* llm.serve((request) => {
        if (!request.tools.some((tool) => tool.name === "execute" || tool.name === "shell"))
          return TestLLM.text("Done", "done")
        const body = JSON.stringify(request.messages)
        if (body.includes("hold turn")) {
          if (!holdStarted) {
            holdStarted = true
            return TestLLM.toolCall("call-holding-shell", "execute", {
              code: "return await tools.shell(" + JSON.stringify({ command: idleCommand }) + ")",
            })
          }
          return TestLLM.text("Done", "done")
        }
        if (body.includes("start persistent")) {
          if (!persistentStarted) {
            persistentStarted = true
            return TestLLM.toolCall("call-persistent-codemode", "execute", {
              code:
                "return await tools.shell(" +
                JSON.stringify({ command: persistentCommand, persistent: true }) +
                ")",
            })
          }
          firstFinished = true
          return TestLLM.text("Done", "done")
        }
        return TestLLM.text("Done", "done")
      })

      const first = yield* Scope.make()
      const one = yield* server(first, "full_codemode,subagent_join")
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: Model.ID.make("restart"), providerID: Provider.ID.make("test") }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* sessions.prompt({ sessionID: session.id, text: "start persistent" })
      yield* until(() => firstFinished)
      yield* sessions.wait(session.id)
      yield* until(() =>
        daemon.processes.some(
          (item) =>
            item.mode === "pipe" &&
            item.lifecycle.status === "running" &&
            item.pipe?.metadata.command === persistentCommand,
        ),
      )
      const persistentProcess = daemon.processes.find(
        (item) => item.mode === "pipe" && item.pipe?.metadata.command === persistentCommand,
      )!
      const shellID = String(persistentProcess.pipe?.metadata.id)
      expect(yield* shellCall(sessions, session.id)).toContainEqual(
        expect.objectContaining({ id: "call-persistent-codemode", state: expect.objectContaining({ status: "completed" }) }),
      )
      expect((yield* Context.get(one, Job.Service).get(shellID))?.status).toBe("running")

      // A later suspended turn puts the session through the Code Mode shell sweep on the next boot.
      yield* sessions.prompt({ sessionID: session.id, text: "hold turn" })
      yield* until(() =>
        daemon.processes.some(
          (item) =>
            item.mode === "pipe" &&
            item.lifecycle.status === "running" &&
            item.pipe?.metadata.command === idleCommand,
        ),
      )
      expect(yield* Context.get(one, PersistentPty.Service).handoff()).not.toBeNull()
      yield* Scope.close(first, Exit.void)
      expect(persistentProcess.lifecycle.status).toBe("running")

      const second = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
      const two = yield* server(second, "full_codemode,subagent_join")
      yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
      const restartedJobs = Context.get(two, Job.Service)
      for (let attempt = 0; attempt < 1_000; attempt++) {
        if ((yield* restartedJobs.get(shellID))?.status === "running") break
        yield* Effect.sleep(5)
      }
      expect(yield* restartedJobs.get(shellID)).toMatchObject({
        status: "running",
        metadata: { persistent: true },
      })
      expect(persistentProcess.lifecycle.status).toBe("running")
      expect(
        daemon.requests.some((request) => request.op === "signal" && request.id === persistentProcess.id),
      ).toBe(false)
      yield* restartedJobs.cancel(shellID, { quiet: true })
    }))

  it.live("reattaches a persistent shell through reconnect with a fresh Job.Service instead of orphaning it", () =>
    Effect.gen(function* () {
      const { daemon, project, server } = yield* world
      const first = yield* Scope.make()
      const one = yield* server(first, "subagent_join")
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: Model.ID.make("restart"), providerID: Provider.ID.make("test") }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      const shellTool = yield* Tool.Service.use((tools) => tools.list()).pipe(
        Effect.provide(services),
        Effect.map((tools) => tools.find((tool) => tool.id === "shell")!),
      )
      const phases = durablePhases(shellTool.execute)!
      const context: Tool.Context = {
        sessionID: session.id,
        agent: toolIdentity.agent,
        messageID: toolIdentity.messageID,
        id: CallID.make("call-persistent-reconnect"),
        progress: () => Effect.void,
        tool: noToolCalls,
      }
      const data = yield* phases.start({ command: idleCommand, persistent: true }, context)
      const shellID = String((data as { shellID: string }).shellID)
      expect((yield* Context.get(one, Job.Service).backgroundJobs).find((job) => job.id === shellID)).toMatchObject({
        kind: "shell",
        persistent: true,
      })
      expect(yield* Context.get(one, PersistentPty.Service).handoff()).not.toBeNull()
      yield* Scope.close(first, Exit.void)
      const command = daemon.processes.find(
        (item) => item.mode === "pipe" && item.pipe?.metadata.id === shellID,
      )!
      expect(command.lifecycle.status).toBe("running")

      // A fresh server and Job.Service, with no restart sweep: wait must reconnect and register the job.
      const second = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
      const two = yield* server(second, "subagent_join")
      const services2 = Context.get(two, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services2))
      const shellTool2 = yield* Tool.Service.use((tools) => tools.list()).pipe(
        Effect.provide(services2),
        Effect.map((tools) => tools.find((tool) => tool.id === "shell")!),
      )
      const stages2 = durablePhases(shellTool2.execute)!
      const result = yield* stages2.wait(data, context)
      expect(result.output).toMatchObject({
        shellID,
        pid: expect.any(Number),
        fullOutputPath: expect.any(String),
      })
      const restartedJobs = Context.get(two, Job.Service)
      expect((yield* restartedJobs.get(shellID))?.status).toBe("running")
      expect((yield* restartedJobs.backgroundJobs).find((job) => job.id === shellID)).toMatchObject({
        kind: "shell",
        persistent: true,
      })
      expect((yield* restartedJobs.pendingBackground).filter((item) => item.id === shellID)).toMatchObject([
        { id: shellID, recovery: { kind: "shell", persistent: true } },
      ])
      yield* restartedJobs.cancel(shellID, { quiet: true })
    }))
})
