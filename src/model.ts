import type { ModelRef } from "@earendil-works/pi-durable";
import { createModels, type Models } from "@earendil-works/pi-ai";
import { opencodeProvider } from "@earendil-works/pi-ai/providers/opencode";
import { Config, Context, Effect, Layer } from "effect";

export const agentOn = (model: ModelRef) =>
  ({ model, thinkingLevel: "low", maxTurns: 100 }) as const;

export class Model extends Context.Service<
  Model,
  { readonly models: Models; readonly ref: ModelRef; readonly contextWindow: number }
>()("eltoro/Model") {
  static readonly layer = Layer.effect(
    Model,
    Effect.gen(function* () {
      const model = yield* Config.String("ELTORO_MODEL").pipe(
        Config.withDefault("deepseek-v4.1-flash"),
      );
      yield* Config.Redacted("OPENCODE_API_KEY");
      const models = createModels();
      models.setProvider(opencodeProvider());
      const found = models.getModel("opencode", model);
      if (!found) return yield* Effect.die(`OpenCode Zen has no model named ${model}`);
      return {
        models,
        ref: { provider: "opencode", modelId: model },
        contextWindow: found.contextWindow,
      };
    }),
  );
}
