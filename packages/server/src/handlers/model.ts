import { Model } from "@opencode/core/model"
import { Plugin } from "@opencode/core/plugin/service"
import { ServiceUnavailableError } from "@opencode/protocol/errors"
import { Effect } from "effect"
import { HttpApiBuilder } from "effect/http-api"
import { Api } from "../api"
import { response } from "../location"

export const ModelHandler = HttpApiBuilder.group(Api, "server.model", (handlers) =>
  Effect.gen(function* () {
    return handlers
      .handle(
        "model.list",
        Effect.fnUntraced(function* (ctx) {
          const models = yield* Model.Service
          return yield* response(models.available(ctx.query.types))
        }),
      )
      .handle(
        "model.default",
        Effect.fnUntraced(function* () {
          yield* Plugin.awaitActivation.pipe(
            Effect.timeoutOrElse({
              duration: "5 seconds",
              orElse: () =>
                Effect.fail(
                  new ServiceUnavailableError({
                    message: "Location plugins did not finish activating",
                    service: "plugin",
                  }),
                ),
            }),
          )
          const models = yield* Model.Service
          return yield* response(models.default())
        }),
      )
  }),
)
