import { expect, it } from "@effect/vitest";
import { DateTime, Effect } from "effect";
import { nextRun } from "../src/schedules.ts";

const zone = DateTime.zoneMakeNamedUnsafe("America/Denver");
const now = Date.parse("2026-12-27T22:00:00Z");

it.effect.each([
  { at: "2026-12-31T18:30:00", runs: "2027-01-01T01:30:00.000Z" },
  { at: "2026-12-31T18:30:00-07:00", runs: "2027-01-01T01:30:00.000Z" },
  { at: "2026-12-31T18:30:00Z", runs: "2026-12-31T18:30:00.000Z" },
  { at: "2026-12-31", runs: "2026-12-31T07:00:00.000Z" },
  { cron: "0 9 * * *", runs: "2026-12-28T16:00:00.000Z" },
])("reads $at$cron as $runs", ({ runs, ...when }) =>
  Effect.gen(function* () {
    const next = yield* nextRun(when as Parameters<typeof nextRun>[0], now, zone);
    expect(new Date(next!).toISOString()).toBe(runs);
  }),
);
