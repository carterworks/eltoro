import { DatabaseSync } from "node:sqlite";
import { expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { importHermes } from "../src/import-hermes.ts";
import { amy, BOT, bob, ids, importer } from "./fakes.ts";
import { makeWorld } from "./world.ts";

const NOON = Date.parse("2026-10-01T18:00:00Z") / 1000;

const hermes = (file: string) => {
  const db = new DatabaseSync(file);
  db.exec(`create table sessions (id text, source text, chat_id text);
    create table messages (id integer primary key, session_id text, role text, content text,
      platform_message_id text, timestamp real)`);
  const session = db.prepare("insert into sessions values (?, 'discord', ?)");
  const message = db.prepare("insert into messages values (null, ?, ?, ?, ?, ?)");
  let minutes = 0;
  return {
    session: (id: string, channelId: string) => session.run(id, channelId),
    add: (sessionId: string, role: string, content: string, messageId: string | null = null) =>
      message.run(sessionId, role, content, messageId, NOON + 60 * minutes++),
    close: () => db.close(),
  };
};

it.live(
  "imports Hermes's chats once, and the bot carries on from the latest session",
  () =>
    Effect.gen(function* () {
      const { directory, discord, model, options, replies, restart } = yield* makeWorld;
      const file = `${directory}/state.db`;
      const old = hermes(file);
      const asked = discord.past(ids.general, bob, "and now?");
      old.session("old", ids.general);
      old.add("old", "user", "long ago", "11");
      old.add("old", "assistant", "an old answer");
      old.session("new", ids.general);
      old.add(
        "new",
        "user",
        "[Recent channel messages]\n[Amy] it is down\n\n[New message]\n[Bob] and now?",
        asked,
      );
      old.add("new", "assistant", "");
      old.add("new", "tool", "secret tool output");
      old.add("new", "assistant", "up again");
      old.add("new", "user", "[Zed] deleted since", "404404");
      old.close();

      const run = importHermes(file).pipe(Effect.scoped, Effect.provide(importer(options)));
      yield* restart("SIGTERM", Effect.andThen(run, run).pipe(Effect.orDie));

      yield* discord.say(ids.general, amy, `<@${BOT}> hi`);
      yield* replies(1);
      const [request] = model.requests;
      expect(request!.users.slice(0, -1)).toEqual([
        "[system] What came before the next message:\n[Recent channel messages]\n[Amy] it is down",
        `[2026-10-01 12:02] Bob <@302> (message ${asked})\nand now?`,
        "[system] A message whose sender's ID is unknown:\n[Zed] deleted since",
      ]);
      expect(request!.assistants).toEqual(["up again"]);
    }),
  25_000,
);
