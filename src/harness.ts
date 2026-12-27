import { BACKGROUND_CONTEXT as background } from "@earendil-works/chord/context";
import { createRegistry, Harness as PiHarness, type Tx } from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { Context, Effect, FileSystem, Layer, Path, Schema } from "effect";
import { channel } from "./channel.ts";
import { cachedCompaction, compactionSettings } from "./compaction.ts";
import { Model } from "./model.ts";
import { people } from "./people.ts";
import { schedules } from "./schedules.ts";
import { Settings } from "./settings.ts";
import { web } from "./web.ts";
import { workspace } from "./workspace.ts";

export class HarnessError extends Schema.TaggedError<HarnessError>()("HarnessError", {
  cause: Schema.Defect(),
}) {}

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
      yield* files.makeDirectory(path.dirname(statePath), { recursive: true, mode: 0o700 });

      const registry = createRegistry();
      for (const extension of [
        yield* channel,
        yield* people,
        yield* workspace,
        yield* web,
        yield* schedules,
      ])
        registry.install(extension);

      const report = Effect.runForkWith(yield* Effect.context());
      registry.install(
        cachedCompaction(
          () => harness,
          (cached, input) => report(Effect.logInfo("compacting", { input, cached })),
        ),
      );
      const attempt = <A>(run: () => Promise<A>) =>
        Effect.tryPromise({ try: run, catch: (cause) => new HarnessError({ cause }) });
      const harness: PiHarness = yield* Effect.acquireRelease(
        attempt(async () =>
          PiHarness.open(
            await openNodeSqliteStorage(statePath),
            {
              models: model.models,
              registry,
              settings: {
                afterFailedRun: "continue",
                compaction: compactionSettings(model.contextWindow),
              },
              onReport: (problem) => report(Effect.logWarning("harness", problem)),
            },
            background,
          ),
        ),
        (open) => Effect.promise(() => open.close(background)),
      );
      // Pi Durable stops for good on a storage error, so the process must start afresh.
      yield* Effect.promise(() => harness.closed).pipe(
        Effect.flatMap((end) =>
          end.kind === "failed"
            ? Effect.andThen(
                Effect.logFatal("storage failed", end),
                Effect.sync(() => process.exit(1)),
              )
            : Effect.void,
        ),
        Effect.forkDetach,
      );
      return {
        use: (run) => attempt(() => run(harness, background)),
        commit: (change) => attempt(() => harness.commit(change, background)),
      };
    }),
  );
}
