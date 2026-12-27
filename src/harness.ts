import { BACKGROUND_CONTEXT as background } from "@earendil-works/chord/context";
import {
  createRegistry,
  defineExtension,
  Harness as PiHarness,
  section,
  type Tx,
} from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { Context, Effect, FileSystem, Layer, Path, Schema } from "effect";
import { Channels } from "./documents.ts";
import { Model } from "./model.ts";
import { people } from "./people.ts";
import { Settings } from "./settings.ts";
import { text, tool } from "./tool.ts";

export class HarnessError extends Schema.TaggedError<HarnessError>()("HarnessError", {
  cause: Schema.Defect(),
}) {}

const ACTIVE_CONTEXT_TOKENS = 100_000;
const MIN_RESERVE_TOKENS = 16_384;
export const STAY_SILENT = "stay_silent";

const channel = Effect.gen(function* () {
  const { openChannels, personaPath } = yield* Settings;
  const files = yield* FileSystem.FileSystem;
  const persona = yield* files.readFileString(personaPath);
  return defineExtension({
    name: "channel",
    tools: [
      yield* tool({
        name: STAY_SILENT,
        description:
          "End your turn without posting anything. Only where the channel section allows it.",
        parameters: {},
        repeatable: true,
        run: () =>
          Effect.succeed({ output: text("Nothing posted."), control: { terminate: true } }),
      }),
    ],
    sections: [
      section("persona", () => persona, { tag: false }),
      section("channel", async ({ conversationId, read }, context) => {
        const channels = await read.snapshot(Channels, context);
        const open = Object.entries(channels?.byId ?? {}).some(
          ([id, { conversationId: own }]) => own === conversationId && openChannels.has(id),
        );
        return open
          ? "You see every message in this channel, and most are not for you. Silence is the default: call stay_silent unless you are mentioned or named, nobody else is answering a question, or you have a real correction, answer or punchline. Never just acknowledge, agree or summarise."
          : "You were mentioned or replied to, so answer. Earlier messages that nobody addressed to you are context.";
      }),
    ],
  });
});

export class Harness extends Context.Service<
  Harness,
  {
    readonly use: <A>(
      run: (harness: PiHarness, context: typeof background) => Promise<A>,
    ) => Effect.Effect<A, HarnessError>;
    readonly commit: <A>(change: (tx: Tx) => Promise<A>) => Effect.Effect<A, HarnessError>;
  }
>()("eltoro/Harness") {
  static readonly layer = Layer.effect(
    Harness,
    Effect.gen(function* () {
      const { statePath } = yield* Settings;
      const model = yield* Model;
      const files = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      yield* files.makeDirectory(path.dirname(statePath), { recursive: true });

      const registry = createRegistry();
      for (const extension of [yield* channel, yield* people]) registry.install(extension);

      const report = Effect.runForkWith(yield* Effect.context());
      const attempt = <A>(run: () => Promise<A>) =>
        Effect.tryPromise({ try: run, catch: (cause) => new HarnessError({ cause }) });
      const harness = yield* Effect.acquireRelease(
        attempt(async () =>
          PiHarness.open(
            await openNodeSqliteStorage(statePath),
            {
              models: model.models,
              registry,
              settings: {
                compaction: {
                  reserveTokens: Math.max(
                    MIN_RESERVE_TOKENS,
                    model.contextWindow - ACTIVE_CONTEXT_TOKENS,
                  ),
                },
              },
              onReport: (problem) => report(Effect.logWarning("harness", problem)),
            },
            background,
          ),
        ),
        (open) => Effect.promise(() => open.close(background)),
      );
      return {
        use: (run) => attempt(() => run(harness, background)),
        commit: (change) => attempt(() => harness.commit(change, background)),
      };
    }),
  );
}
