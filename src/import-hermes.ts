import { DatabaseSync } from "node:sqlite";
import { BACKGROUND_CONTEXT as background } from "@earendil-works/chord/context";
import {
  createRegistry,
  type EntryDraft,
  Harness as PiHarness,
  ResetEntry,
} from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { DiscordREST } from "dfx";
import { Array, Cache, Console, DateTime, Effect, Schema } from "effect";
import { refused } from "./discord.ts";
import { Channels, People } from "./documents.ts";
import { person, type User } from "./gateway.ts";
import { transcribe } from "./message.ts";
import { agentOn, Model } from "./model.ts";
import { remember } from "./people.ts";
import { Settings } from "./settings.ts";

const Row = Schema.Struct({
  id: Schema.Int,
  channelId: Schema.String,
  sessionId: Schema.String,
  role: Schema.Literals(["user", "assistant"]),
  content: Schema.String,
  messageId: Schema.NullOr(Schema.String),
  seconds: Schema.Finite,
});
type Row = typeof Row.Type;

const SPOKEN = `
  select m.id, s.chat_id as channelId, s.id as sessionId, m.role,
    m.content, m.platform_message_id as messageId, m.timestamp as seconds
  from messages m join sessions s on s.id = m.session_id
  where s.source = 'discord' and m.role in ('user', 'assistant') and trim(m.content) <> ''
  order by m.timestamp, m.id`;

const readChats = (file: string) =>
  Effect.acquireUseRelease(
    Effect.sync(() => new DatabaseSync(file, { readOnly: true })),
    (db) => Schema.decodeUnknownEffect(Schema.Array(Row))(db.prepare(SPOKEN).all()),
    (db) => Effect.sync(() => db.close()),
  );

const NEW_MESSAGE = "\n[New message]\n";

/** Hermes put what it had missed in the channel in front of the message it was answering. */
const unwrap = (content: string) => {
  const cut = content.lastIndexOf(NEW_MESSAGE);
  const said = cut < 0 ? content : content.slice(cut + NEW_MESSAGE.length);
  return {
    missed: cut < 0 ? "" : content.slice(0, cut).trim(),
    said: said.replace(/^\[[^\]\n]+\] /, ""),
  };
};

const NO_USAGE = {
  input: 0,
  output: 0,
  cacheRead: 0,
  cacheWrite: 0,
  totalTokens: 0,
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
};

export const importHermes = Effect.fn("importHermes")(function* (file: string) {
  const { guildId, statePath, timeZone } = yield* Settings;
  const model = yield* Model;
  const rest = yield* DiscordREST;
  // Below, a refusal means a deleted message or a person who left, so a bad token must fail here.
  yield* rest.getMyUser();

  const unlessRefused = <A, E extends object, R>(request: Effect.Effect<A, E, R>) =>
    request.pipe(Effect.catchIf(refused, () => Effect.undefined));
  const members = yield* Cache.make({
    capacity: Infinity,
    lookup: Effect.fnUntraced(function* (id: string) {
      const member = yield* unlessRefused(rest.getGuildMember(guildId, id));
      if (member) return person(member.user, member);
      const user: User | undefined = yield* unlessRefused(rest.getUser(id));
      return user && person(user);
    }),
  });
  /** Pages of history, because Discord allows only about one single-message read a second. */
  const authorsIn = Effect.fnUntraced(function* (channelId: string, chat: readonly Row[]) {
    const authors = new Map<string, string>();
    for (const { messageId } of chat) {
      if (!messageId || authors.has(messageId)) continue;
      const page = yield* unlessRefused(
        rest.listMessages(channelId, { around: messageId, limit: 100 }),
      );
      for (const { id, author } of page ?? []) authors.set(id, author.id);
    }
    return authors;
  });

  const convert = Effect.fnUntraced(function* (row: Row, authors: ReadonlyMap<string, string>) {
    const timestamp = Math.round(row.seconds * 1000);
    const data = { hermesId: row.id };
    if (row.role === "assistant") {
      const entry: EntryDraft = {
        kind: "eltoro.imported",
        data,
        model: [
          {
            role: "assistant",
            content: [{ type: "text", text: row.content }],
            api: "openai-completions",
            provider: model.ref.provider,
            model: "hermes",
            usage: NO_USAGE,
            stopReason: "stop",
            timestamp,
          },
        ],
      };
      return { row, entries: [entry], author: undefined };
    }
    const authorId = row.messageId && authors.get(row.messageId);
    const author = authorId ? yield* Cache.get(members, authorId) : undefined;
    const { missed, said } = unwrap(row.content);
    const heard = author && {
      id: row.messageId!,
      author,
      text: said,
      sentAt: DateTime.makeUnsafe(timestamp),
      mentions: [],
      files: [],
    };
    const texts = heard
      ? [
          ...(missed ? [`[system] What came before the next message:\n${missed}`] : []),
          transcribe(heard, timeZone, []),
        ]
      : [`[system] A message whose sender's ID is unknown:\n${row.content}`];
    const entries = texts.map((content): EntryDraft => ({
      kind: "eltoro.imported",
      data,
      model: [{ role: "user", content, timestamp }],
    }));
    return { row, entries, author };
  });

  const rows = yield* readChats(file);
  const chats = yield* Effect.forEach(
    Object.entries(Array.groupBy(rows, (row) => row.channelId)),
    Effect.fnUntraced(function* ([channelId, chat]) {
      const authors = yield* authorsIn(channelId, chat);
      return { channelId, chat: yield* Effect.forEach(chat, (row) => convert(row, authors)) };
    }),
    { concurrency: 8 },
  );

  const harness = yield* Effect.acquireRelease(
    Effect.promise(async () =>
      PiHarness.open(
        await openNodeSqliteStorage(statePath),
        { models: model.models, registry: createRegistry() },
        background,
      ),
    ),
    (open) => Effect.promise(() => open.close(background)),
  );
  const existing = yield* Effect.promise(() => harness.snapshot(Channels, background));

  for (const { channelId, chat } of chats) {
    if (existing?.byId[channelId]) {
      yield* Console.log(`${channelId}: skipped, it already has a session`);
      continue;
    }
    const current = chat.at(-1)!.row.sessionId;
    const active = chat.filter(({ row }) => row.sessionId === current);
    const older = chat.filter(({ row }) => row.sessionId !== current);
    yield* Effect.promise(() =>
      harness.createConversation(
        {
          ownership: { kind: "ownerless" },
          agent: agentOn(model.ref),
          init: async (tx, conversationId) => {
            (await tx.doc(Channels)).byId[channelId] = { conversationId };
            await remember(
              tx,
              chat.flatMap(({ author }) => author ?? []),
            );
            for (const { entries } of older)
              for (const entry of entries) await tx.appendEntry(conversationId, entry);
            if (older.length) await tx.appendEntry(ResetEntry, conversationId, { head: "self" });
            for (const { entries } of active)
              for (const entry of entries) await tx.appendEntry(conversationId, entry);
          },
        },
        background,
      ),
    );
    yield* Console.log(`${channelId}: ${active.length} messages, and ${older.length} older ones`);
  }
  const unknown = chats
    .flatMap(({ chat }) => chat)
    .filter(({ row, author }) => row.role === "user" && !author).length;
  yield* Console.log(`${rows.length} messages read, ${unknown} without a known sender`);
});
