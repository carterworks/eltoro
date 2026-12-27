import { DateTime, Effect, Layer, Schedule } from "effect";
import { Schedules } from "./documents.ts";
import { Harness } from "./harness.ts";
import { nextRun } from "./schedules.ts";
import { Sessions } from "./sessions.ts";
import { Settings } from "./settings.ts";

/** Starts due tasks. One missed while the bot was down runs once when it is back. */
export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const { timeZone } = yield* Settings;
    const harness = yield* Harness;
    const sessions = yield* Sessions;

    const startDue = Effect.gen(function* () {
      const now = DateTime.toEpochMillis(yield* DateTime.now);
      const doc = yield* harness.use((h, context) => h.snapshot(Schedules, context));
      const due = Object.entries(doc?.byId ?? {}).filter(
        ([, task]) => !task.paused && task.nextAt <= now,
      );
      yield* Effect.forEach(due, ([id, task]) =>
        nextRun(task.when, now, timeZone).pipe(
          Effect.flatMap((next) => sessions.runTask(id, task.nextAt, next)),
          Effect.catchCause((cause) => Effect.logError("task not started", id, cause)),
        ),
      );
    });

    yield* startDue.pipe(
      Effect.catchCause((cause) => Effect.logError("scheduled tasks not started", cause)),
      Effect.repeat(Schedule.spaced("1 second")),
      Effect.forkScoped,
    );
  }),
);
