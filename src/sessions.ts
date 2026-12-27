import { readFile, mkdir } from "node:fs/promises";
import { dirname } from "node:path";
import { BACKGROUND_CONTEXT as background } from "@earendil-works/chord/context";
import {
  AssistantEntry,
  type Conversation,
  createRegistry,
  defineExtension,
  defineTool,
  type EntryDraft,
  Harness,
  section,
  type SettledSubmissionRecord,
} from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { obj } from "@earendil-works/pi-schema";
import { Context, Effect, FiberSet, Layer, PartitionedSemaphore, Schema } from "effect";
import { Channels, OwedReplies, type OwedReply } from "./documents.ts";
import { type Heard, type Incoming, transcribe } from "./message.ts";
import { Model } from "./model.ts";
import { Outbound } from "./outbound.ts";
import { PeopleExtension, remember, text } from "./people.ts";
import { Settings } from "./settings.ts";

export class SessionError extends Schema.TaggedError<SessionError>()("SessionError", {
  cause: Schema.Defect(),
}) {}

const attempt = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => new SessionError({ cause }) });

const ACTIVE_CONTEXT_TOKENS = 100_000;
const MIN_RESERVE_TOKENS = 16_384;
const TYPING_REFRESH = "8 seconds";
const EXPECTED_ENDINGS = new Set(["aborted", "reset"]);

const staySilent = defineTool({
  name: "stay_silent",
  description: "End your turn without posting anything. Only where the channel section allows it.",
  parameters: obj({}),
  replay: "safe",
  execute: async () => ({ output: text("Nothing posted."), control: { terminate: true } }),
});

const channelExtension = (openChannels: ReadonlySet<string>, persona: string) =>
  defineExtension({
    name: "channel",
    tools: [staySilent],
    sections: [
      section("persona", () => persona, { tag: false }),
      section("channel", async ({ conversationId, read }, context) => {
        const channels = await read.snapshot(Channels, context);
        const open = Object.entries(channels?.byId ?? {}).some(
          ([id, channel]) => channel.conversationId === conversationId && openChannels.has(id),
        );
        return open
          ? "You see every message in this channel, and most are not for you. Silence is the default: call stay_silent unless you are mentioned or named, nobody else is answering a question, or you have a real correction, answer or punchline. Never just acknowledge, agree or summarise."
          : "You were mentioned or replied to, so answer. Earlier messages that nobody addressed to you are context.";
      }),
    ],
  });

export class Sessions extends Context.Service<
  Sessions,
  {
    receive(message: Incoming): Effect.Effect<void, SessionError>;
    stop(channelId: string): Effect.Effect<boolean, SessionError>;
    reset(channelId: string): Effect.Effect<void, SessionError>;
  }
>()("eltoro/Sessions") {
  static readonly layer = Layer.effect(
    Sessions,
    Effect.gen(function* () {
      const settings = yield* Settings;
      const model = yield* Model;
      const outbound = yield* Outbound;

      const persona = yield* attempt(() => readFile(settings.personaPath, "utf8"));
      const registry = createRegistry();
      registry.install(channelExtension(settings.openChannels, persona));
      registry.install(PeopleExtension);

      const services = yield* Effect.context();
      const report = Effect.runForkWith(services);
      const harness = yield* Effect.acquireRelease(
        attempt(async () => {
          await mkdir(dirname(settings.statePath), { recursive: true });
          return Harness.open(
            await openNodeSqliteStorage(settings.statePath),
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
          );
        }),
        (open) => Effect.promise(() => open.close(background)),
      );

      const entryFor = (heard: Heard): EntryDraft => ({
        kind: "eltoro.heard",
        data: { messageId: heard.id, authorId: heard.author.id },
        model: [
          {
            role: "user",
            content: transcribe(heard, settings.timeZone),
            timestamp: heard.sentAt.getTime(),
          },
        ],
      });

      const existing = Effect.fn("Sessions.existing")(function* (channelId: string) {
        const channels = yield* attempt(() => harness.snapshot(Channels, background));
        const id = channels?.byId[channelId]?.conversationId;
        return id === undefined
          ? undefined
          : yield* attempt(() => harness.conversation(id, background));
      });

      const open = Effect.fn("Sessions.open")(function* (message: Incoming) {
        const found = yield* existing(message.channelId);
        if (found) return found;
        const starter = message.threadStarter ? yield* message.threadStarter : undefined;
        return yield* attempt(() =>
          harness.createConversation(
            {
              ownership: { kind: "ownerless" },
              agent: { model: model.ref, thinkingLevel: "low" },
              init: async (tx, conversationId) => {
                (await tx.doc(Channels)).byId[message.channelId] = { conversationId };
                if (starter) {
                  await remember(tx, starter);
                  await tx.appendEntry(conversationId, entryFor(starter));
                }
              },
            },
            background,
          ),
        );
      });

      const oneAtATime = yield* PartitionedSemaphore.make<string>({ permits: 1 });
      const deliveries = yield* FiberSet.make<void>();

      const replyTo = Effect.fn("Sessions.replyTo")(function* (
        settled: SettledSubmissionRecord,
        addressed: boolean,
      ) {
        if (settled.status === "unanswered")
          return EXPECTED_ENDINGS.has(settled.reason) || !addressed
            ? ""
            : `something broke on my end (${settled.reason}). try again?`;
        if (settled.type !== "input") return "";
        const answer = yield* attempt(() =>
          harness.commit((tx) => tx.entry(AssistantEntry, settled.answer), background),
        );
        const said = answer?.model?.[0];
        if (said?.role !== "assistant") return "";
        if (said.content.some((part) => part.type === "toolCall" && part.name === staySilent.name))
          return "";
        return said.content.map((part) => (part.type === "text" ? part.text : "")).join("");
      });

      const settle = Effect.fn("Sessions.settle")(function* (
        messageId: string,
        { channelId, addressed }: OwedReply,
        settled: SettledSubmissionRecord,
      ) {
        const answer = settled.type === "input" ? settled.answer : undefined;
        const channels = yield* attempt(() => harness.snapshot(Channels, background));
        const last = channels?.byId[channelId]?.lastAnswer;
        const posted = answer !== undefined && last !== undefined && answer <= last;
        const reply = posted ? "" : yield* replyTo(settled, addressed);
        if (reply.trim())
          yield* outbound.reply(channelId, messageId, reply).pipe(
            Effect.catchIf(
              (error) => error.permanent,
              (error) => Effect.logWarning("Discord refused a reply", { channelId, error }),
            ),
          );
        yield* attempt(() =>
          harness.commit(async (tx) => {
            delete (await tx.doc(OwedReplies)).byMessage[messageId];
            const channel = (await tx.doc(Channels)).byId[channelId];
            if (channel && answer !== undefined && !posted) channel.lastAnswer = answer;
          }, background),
        );
      });

      const deliver = (messageId: string, owed: OwedReply) => {
        const typing = outbound
          .typing(owed.channelId)
          .pipe(Effect.andThen(Effect.sleep(TYPING_REFRESH)), Effect.forever);
        const settled = attempt(async () => {
          const submission = await harness.submission(owed.submissionId, background);
          if (!submission) throw new Error(`Submission for message ${messageId} is gone`);
          return submission.wait(background);
        });
        return FiberSet.run(
          deliveries,
          (owed.addressed ? Effect.raceFirst(settled, typing) : settled).pipe(
            Effect.flatMap((record) =>
              PartitionedSemaphore.withPermit(
                oneAtATime,
                owed.channelId,
              )(settle(messageId, owed, record)),
            ),
            Effect.catch((error) => Effect.logError("reply not delivered", { messageId, error })),
          ),
        );
      };

      harness.resume();
      const owed = yield* attempt(() => harness.snapshot(OwedReplies, background));
      for (const [messageId, reply] of Object.entries(owed?.byMessage ?? {}))
        yield* deliver(messageId, reply);

      const overhear = (conversation: Conversation, message: Incoming) =>
        attempt(async () => {
          await harness.commit((tx) => remember(tx, message), background);
          await conversation.submit(
            { type: "write", requestId: message.id, entry: entryFor(message) },
            background,
          );
        });

      const answer = (conversation: Conversation, message: Incoming) =>
        attempt(() =>
          harness.commit(async (tx) => {
            const { byMessage } = await tx.doc(OwedReplies);
            const submissionId = await conversation.admit(tx, {
              type: "input",
              requestId: message.id,
              whenBusy: "steer",
              content: transcribe(message, settings.timeZone),
            });
            const reply = {
              channelId: message.channelId,
              submissionId,
              addressed: message.addressed,
            };
            byMessage[message.id] = reply;
            await remember(tx, message);
            return reply;
          }, background),
        ).pipe(Effect.flatMap((reply) => deliver(message.id, reply)));

      return {
        receive: Effect.fn("Sessions.receive")(function* (message) {
          const conversation = yield* open(message);
          yield* message.addressed || settings.openChannels.has(message.channelId)
            ? answer(conversation, message)
            : overhear(conversation, message);
        }),
        stop: Effect.fn("Sessions.stop")(function* (channelId) {
          const conversation = yield* existing(channelId);
          if (!conversation) return false;
          const waiting = yield* attempt(() => harness.snapshot(OwedReplies, background));
          yield* attempt(() => conversation.abort(background));
          return Object.values(waiting?.byMessage ?? {}).some((o) => o.channelId === channelId);
        }),
        reset: Effect.fn("Sessions.reset")(function* (channelId) {
          const conversation = yield* existing(channelId);
          if (!conversation) return;
          yield* attempt(async () => {
            await conversation.abort(background);
            await conversation.reset(undefined, background);
          });
        }),
      };
    }),
  );
}
