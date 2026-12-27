import { defineExtension } from "@earendil-works/pi-durable";
import { Cron, DateTime, Duration, Effect, Iterable, Option, Result, Schema } from "effect";
import { here } from "./channel.ts";
import { type ScheduleRecord, Schedules } from "./documents.ts";
import { bareId } from "./people.ts";
import { Settings } from "./settings.ts";
import { Call, tool, ToolError } from "./tool.ts";

const MAX_SCHEDULES = 50;
const MIN_GAP = Duration.minutes(5);
const GAPS_CHECKED = 100;
const HAS_OFFSET = /T.*(?:Z|[+-]\d{2}:?\d{2})$/i;

const parse = (cron: string, zone: DateTime.TimeZone) =>
  Effect.fromResult(
    Result.mapError(
      Cron.parse(cron, zone),
      (error) => new ToolError({ message: `Not a cron expression: ${error.message}` }),
    ),
  );
const runsAfter = (cron: Cron.Cron, now: number, count: number) =>
  Effect.try({
    try: () => [...Iterable.take(Cron.sequence(cron, now), count)].map((run) => run.getTime()),
    catch: () => new ToolError({ message: "That cron expression never runs." }),
  });

/** The first run after `now`; undefined when there is none. */
export const nextRun = Effect.fnUntraced(function* (
  when: ScheduleRecord["when"],
  now: number,
  zone: DateTime.TimeZone,
) {
  if ("cron" in when) return (yield* runsAfter(yield* parse(when.cron, zone), now, 1))[0];
  const at = DateTime.makeZoned(when.at, {
    timeZone: zone,
    adjustForTimeZone: !HAS_OFFSET.test(when.at),
  });
  if (Option.isNone(at))
    return yield* new ToolError({ message: `"${when.at}" is not a date and time` });
  return at.value.epochMilliseconds > now ? at.value.epochMilliseconds : undefined;
});

const checkGap = Effect.fnUntraced(function* (cron: string, now: number, zone: DateTime.TimeZone) {
  const runs = yield* runsAfter(yield* parse(cron, zone), now, GAPS_CHECKED);
  if (runs.some((run, index) => index > 0 && run - runs[index - 1]! < Duration.toMillis(MIN_GAP)))
    return yield* new ToolError({ message: "Tasks can run at most every 5 minutes." });
});

const timing = {
  cron: Schema.optionalKey(
    Schema.NonEmptyString.annotate({
      description: "To repeat: five cron fields, such as `0 9 * * 1-5` for weekdays at 9:00",
    }),
  ),
  at: Schema.optionalKey(
    Schema.NonEmptyString.annotate({
      description: "To run once: local time, such as `2026-12-31T18:30:00`",
    }),
  ),
};
const requestedBy = Schema.String.annotate({
  description: "Discord ID of the person who asked for this",
});
const id = Schema.String.annotate({ description: "The task's number" });

const whenFrom = (args: { readonly cron?: string; readonly at?: string }) =>
  args.cron !== undefined && args.at === undefined
    ? Effect.succeed({ cron: args.cron })
    : args.at !== undefined && args.cron === undefined
      ? Effect.succeed({ at: args.at })
      : new ToolError({ message: "Give either cron or at." });

export const schedules = Effect.gen(function* () {
  const { timeZone } = yield* Settings;
  const now = Effect.map(DateTime.now, DateTime.toEpochMillis);

  const upcoming = Effect.fnUntraced(function* (when: ScheduleRecord["when"]) {
    const from = yield* now;
    if ("cron" in when) yield* checkGap(when.cron, from, timeZone);
    const next = yield* nextRun(when, from, timeZone);
    return next ?? (yield* new ToolError({ message: "That time has already passed." }));
  });
  const describe = (key: string, task: ScheduleRecord) => {
    const next = DateTime.makeZonedUnsafe(task.nextAt, { timeZone });
    return JSON.stringify({
      id: key,
      task: task.prompt,
      channel: `<#${task.channelId}>`,
      ...task.when,
      next: task.paused ? "paused" : DateTime.formatIsoOffset(next),
      created_by: `<@${task.createdBy}>`,
      ...(task.changedBy && { last_changed_by: `<@${task.changedBy}>` }),
    });
  };
  const missing = (key: string) => new ToolError({ message: `There is no task ${key}.` });

  const create = tool({
    name: "schedule_task",
    description:
      "Set up a task that you will carry out later in this channel, once or repeatedly. Use it for reminders too.",
    parameters: {
      task: Schema.NonEmptyString.annotate({
        description: "What to do then, complete enough to follow without this conversation",
      }),
      ...timing,
      requested_by: requestedBy,
    },
    repeatable: true,
    run: Effect.fnUntraced(function* (args) {
      const { api, commit } = yield* Call;
      const madeBy = String(api.taskId);
      const when = yield* whenFrom(args);
      const nextAt = yield* upcoming(when);
      const channelId = yield* here;
      const made = yield* commit(async (tx) => {
        const doc = await tx.doc(Schedules);
        const already = Object.entries(doc.byId).find(([, task]) => task.madeBy === madeBy);
        if (already) return describe(...already);
        if (Object.keys(doc.byId).length >= MAX_SCHEDULES) return undefined;
        const key = String(++doc.lastId);
        const createdBy = bareId(args.requested_by);
        const prompt = args.task;
        const record = { channelId, prompt, when, nextAt, paused: false, createdBy, madeBy };
        doc.byId[key] = record;
        return describe(key, record);
      });
      return made ?? (yield* new ToolError({ message: "There are too many tasks; delete some." }));
    }),
  });

  const list = tool({
    name: "list_tasks",
    description: "List every scheduled task in the server.",
    parameters: {},
    repeatable: true,
    run: Effect.fnUntraced(function* () {
      const { api, context } = yield* Call;
      const doc = yield* Effect.promise(() => api.snapshot(Schedules, context));
      const lines = Object.entries(doc?.byId ?? {}).map(([key, task]) => describe(key, task));
      return lines.join("\n") || "There are no scheduled tasks.";
    }),
  });

  const change = tool({
    name: "change_task",
    description:
      "Change, pause or resume a scheduled task. Anyone may change any task. Leave out what stays the same.",
    parameters: {
      id,
      task: Schema.optionalKey(Schema.NonEmptyString),
      ...timing,
      paused: Schema.optionalKey(Schema.Boolean),
      requested_by: requestedBy,
    },
    repeatable: true,
    run: Effect.fnUntraced(function* (args) {
      const { api, commit, context } = yield* Call;
      const doc = yield* Effect.promise(() => api.snapshot(Schedules, context));
      const old = doc?.byId[args.id];
      if (!old) return yield* missing(args.id);
      const timed = args.cron !== undefined || args.at !== undefined;
      const when = timed ? yield* whenFrom(args) : { ...old.when };
      const paused = args.paused ?? old.paused;
      const nextAt = paused && !timed ? old.nextAt : yield* upcoming(when);
      const changed = yield* commit(async (tx) => {
        const task = (await tx.doc(Schedules)).byId[args.id];
        if (!task) return undefined;
        Object.assign(task, {
          prompt: args.task ?? task.prompt,
          when,
          paused,
          nextAt,
          changedBy: bareId(args.requested_by),
        });
        return describe(args.id, task);
      });
      return changed ?? (yield* missing(args.id));
    }),
  });

  const remove = tool({
    name: "delete_task",
    description: "Delete a scheduled task. Anyone may delete any task.",
    parameters: { id, requested_by: requestedBy },
    run: Effect.fnUntraced(function* (args) {
      const { commit } = yield* Call;
      const deleted = yield* commit(async (tx) => {
        const { byId } = await tx.doc(Schedules);
        const task = byId[args.id];
        const description = task && describe(args.id, task);
        delete byId[args.id];
        return description;
      });
      if (!deleted) return yield* missing(args.id);
      yield* Effect.logInfo("task deleted", { by: args.requested_by, task: deleted });
      return `Deleted: ${deleted}`;
    }),
  });

  return defineExtension({
    name: "schedules",
    tools: [yield* create, yield* list, yield* change, yield* remove],
  });
});
