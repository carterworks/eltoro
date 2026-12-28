import {
  AssistantEntry,
  type Conversation,
  type EntryDraft,
  LiveDoc,
  type SettledSubmissionRecord,
  type Tx,
} from "@earendil-works/pi-durable";
import { Context, DateTime, Duration, Effect, FiberMap, FiberSet, Layer, Schedule } from "effect";
import { estimateContextTokens } from "@earendil-works/pi-ai/utils/estimate";
import type { AssistantMessage, ImageContent } from "@earendil-works/pi-ai";
import { Attachments } from "./attachments.ts";
import { STAY_SILENT } from "./channel.ts";
import { COMPACT_ABOVE_TOKENS } from "./compaction.ts";
import { Outbound } from "./discord.ts";
import { Channels, OwedReplies, type OwedReply, Schedules } from "./documents.ts";
import { Harness, HarnessError } from "./harness.ts";
import { inTurn } from "./in-turn.ts";
import {
  finishedParagraphs,
  type Heard,
  type Incoming,
  paragraphs,
  peopleIn,
  transcribe,
} from "./message.ts";
import { agentOn, Model } from "./model.ts";
import { remember } from "./people.ts";
import { Settings } from "./settings.ts";

const EXPIRY_MARGIN = 0.9;
/** Discord shows it for ten seconds, but stops at every post. */
const TYPING_REFRESH = "3 seconds";
const PARAGRAPH_CHECK = "300 millis";
const EXPECTED_ENDINGS = new Set(["aborted", "reset"]);

const textOf = ({ content }: Pick<AssistantMessage, "content">) =>
  content.map((part) => (part.type === "text" ? part.text : "")).join("");

export class Sessions extends Context.Service<
  Sessions,
  {
    receive(message: Incoming): Effect.Effect<void, HarnessError>;
    /** Starts a due task, unless it changed since. `nextAt` is its following run, if any. */
    runTask(
      id: string,
      dueAt: number,
      nextAt: number | undefined,
    ): Effect.Effect<void, HarnessError>;
    stop(channelId: string): Effect.Effect<boolean, HarnessError>;
    reset(channelId: string): Effect.Effect<void, HarnessError>;
    /** The last message each channel's session holds. `now` counts from the first start on. */
    heardUpTo(
      now: string,
    ): Effect.Effect<
      { readonly since: string; readonly byChannel: ReadonlyMap<string, string | undefined> },
      HarnessError
    >;
  }
>()("eltoro/Sessions") {
  static readonly layer = Layer.effect(
    Sessions,
    Effect.gen(function* () {
      const settings = yield* Settings;
      const model = yield* Model;
      const outbound = yield* Outbound;
      const harness = yield* Harness;
      const attachments = yield* Attachments;
      const turn = inTurn();
      const deliveries = yield* FiberSet.make<void>();
      /** What each channel has seen so far of the answer being written there. */
      const begun = new Map<
        string,
        {
          owner: OwedReply["submissionId"];
          startedAt: number;
          replyTo: string | undefined;
          posted: number;
          messageIds: string[];
        }
      >();
      const cacheWatches = yield* FiberMap.make<string, void>();

      const channelRecord = (channelId: string) =>
        harness
          .use((h, context) => h.snapshot(Channels, context))
          .pipe(Effect.map((channels) => channels?.byId[channelId]));
      const owedReplies = harness
        .use((h, context) => h.snapshot(OwedReplies, context))
        .pipe(Effect.map((owed) => Object.entries(owed?.byKey ?? {})));

      const entryFor = (heard: Heard, transcript: string): EntryDraft => ({
        kind: "eltoro.heard",
        data: { messageId: heard.id, authorId: heard.author.id },
        model: [
          {
            role: "user",
            content: transcript,
            timestamp: DateTime.toEpochMillis(heard.sentAt),
          },
        ],
      });

      const prepare = Effect.fn("Sessions.prepare")(function* (heard: Heard) {
        const { notes, images } = yield* attachments.save(heard);
        return { transcript: transcribe(heard, settings.timeZone, notes), images };
      });

      const existing = Effect.fn("Sessions.existing")(function* (channelId: string) {
        const record = yield* channelRecord(channelId);
        return (
          record &&
          (yield* harness.use((h, context) => h.conversation(record.conversationId, context)))
        );
      });

      const open = Effect.fn("Sessions.open")(function* (message: Incoming) {
        const found = yield* existing(message.channelId);
        if (found) return found;
        const starter = yield* message.threadStarter;
        const opening = starter && (yield* prepare(starter)).transcript;
        return yield* harness.use((h, context) =>
          h.createConversation(
            {
              ownership: { kind: "ownerless" },
              agent: agentOn(model.ref),
              init: async (tx, conversationId) => {
                (await tx.doc(Channels)).byId[message.channelId] = { conversationId };
                if (starter && opening) {
                  await remember(tx, peopleIn(starter));
                  await tx.appendEntry(conversationId, entryFor(starter, opening));
                }
              },
            },
            context,
          ),
        );
      });

      const replyTo = Effect.fn("Sessions.replyTo")(function* (
        settled: SettledSubmissionRecord,
        addressed: boolean,
      ) {
        if (settled.status === "unanswered")
          return EXPECTED_ENDINGS.has(settled.reason) || !addressed
            ? undefined
            : {
                text: `something broke on my end (${settled.reason}). try again?`,
                startedAt: settled.id,
              };
        if (settled.type !== "input") return undefined;
        const answer = yield* harness.commit((tx) => tx.entry(AssistantEntry, settled.answer));
        const said = answer?.model?.[0];
        if (said?.role !== "assistant") return undefined;
        const silent = said.content.some(
          (part) => part.type === "toolCall" && part.name === STAY_SILENT,
        );
        return silent ? undefined : { text: textOf(said), startedAt: said.timestamp };
      });

      const retract = Effect.fn("Sessions.retract")(function* (channelId: string) {
        const wrong = begun.get(channelId);
        if (wrong) yield* outbound.retract(channelId, wrong.messageIds);
        begun.delete(channelId);
      });

      const post = Effect.fn("Sessions.post")(function* (
        { channelId, replyTo, submissionId: owner }: OwedReply,
        startedAt: number,
        posts: readonly string[],
      ) {
        const before = begun.get(channelId);
        // The model failed or went on to use a tool: what it wrote before was not the answer.
        if (before && (before.startedAt !== startedAt || posts.length < before.posted))
          yield* retract(channelId);
        const answer = begun.get(channelId) ?? {
          owner,
          startedAt,
          replyTo,
          posted: 0,
          messageIds: [],
        };
        begun.set(channelId, answer);
        for (const text of posts.slice(answer.posted)) {
          yield* outbound.reply({
            channelId,
            // By answer: after a crash, another message it also answers may be the one to post it.
            key: `${channelId}-${startedAt}-${answer.posted}`,
            replyTo: answer.posted === 0 ? answer.replyTo : undefined,
            text,
            onPosted: (id) => answer.messageIds.push(id),
          });
          answer.posted++;
        }
      });

      const postAsWritten = Effect.fn("Sessions.postAsWritten")(function* (owed: OwedReply) {
        const conversation = yield* existing(owed.channelId);
        if (!conversation) return;
        yield* harness
          .use((h, context) => h.snapshot(LiveDoc, conversation.id, context))
          .pipe(
            Effect.flatMap((live) => {
              if (live?.run?.inputs[0] !== owed.submissionId) return Effect.void;
              // The answer before is still to be settled.
              if ((begun.get(owed.channelId)?.owner ?? owed.submissionId) !== owed.submissionId)
                return Effect.void;
              const writing = live.generation?.message as AssistantMessage | undefined;
              const calls = [
                ...(live.tools ?? []).map(({ name }) => name),
                ...(writing?.content ?? []).flatMap((part) =>
                  part.type === "toolCall" ? [part.name] : [],
                ),
              ];
              if (calls.some((name) => name !== "react")) return retract(owed.channelId);
              if (calls.length > 0) return Effect.void;
              const posts = writing ? finishedParagraphs(textOf(writing)) : [];
              return writing && posts.length > 0
                ? post(owed, writing.timestamp, posts)
                : Effect.void;
            }),
            turn(owed.channelId),
            Effect.repeat(Schedule.spaced(PARAGRAPH_CHECK)),
          );
      });

      const settle = Effect.fn("Sessions.settle")(function* (
        key: string,
        owed: OwedReply,
        settled: SettledSubmissionRecord,
      ) {
        const { channelId, addressed } = owed;
        const answer = settled.type === "input" ? settled.answer : undefined;
        const last = (yield* channelRecord(channelId))?.lastAnswer;
        const answered = answer !== undefined && last !== undefined && answer <= last;
        if (!answered) {
          const reply = yield* replyTo(settled, addressed);
          if (reply) yield* post(owed, reply.startedAt, paragraphs(reply.text));
          else if (settled.status !== "unanswered" || !EXPECTED_ENDINGS.has(settled.reason))
            yield* retract(channelId);
          begun.delete(channelId);
        }
        yield* harness.commit(async (tx) => {
          delete (await tx.doc(OwedReplies)).byKey[key];
          const channel = (await tx.doc(Channels)).byId[channelId];
          if (channel && answer !== undefined && !answered) channel.lastAnswer = answer;
        });
      });

      const compactBeforeExpiry = Effect.fn("Sessions.compactBeforeExpiry")(function* (
        channelId: string,
      ) {
        const conversation = yield* existing(channelId);
        if (!conversation) return;
        const context = harness.use((_, context) => conversation.context(context));
        const last = (yield* context).messages.findLast(({ role }) => role === "assistant");
        const lifetime = Duration.toMillis(model.cacheLifetime);
        const age = DateTime.toEpochMillis(yield* DateTime.now) - (last?.timestamp ?? 0);
        // Reading it all again at full price would save nothing; the next request caches it anew.
        if (age >= lifetime) return;
        yield* Effect.sleep(Math.max(0, lifetime * EXPIRY_MARGIN - age));
        if (estimateContextTokens((yield* context).messages).tokens <= COMPACT_ABOVE_TOKENS) return;
        const live = yield* harness.use((h, context) =>
          h.snapshot(LiveDoc, conversation.id, context),
        );
        if (live?.run || live?.compactions) return;
        yield* harness.use((_, context) => conversation.compact(undefined, context));
      });
      const watchCache = (channelId: string) =>
        compactBeforeExpiry(channelId).pipe(
          Effect.catch((error) => Effect.logError("not compacted", channelId, error)),
          FiberMap.run(cacheWatches, channelId),
        );

      const settlement = (owed: OwedReply) =>
        harness.use(async (h, context) => {
          const submission = await h.submission(owed.submissionId, context);
          if (!submission) throw new Error(`Submission ${owed.submissionId} is gone`);
          return submission.wait(context);
        });

      const whileTyping =
        (channelId: string) =>
        <A, E, R>(work: Effect.Effect<A, E, R>) =>
          Effect.raceFirst(
            work,
            outbound
              .typing(channelId)
              .pipe(Effect.repeat(Schedule.spaced(TYPING_REFRESH)), Effect.andThen(Effect.never)),
          );

      const deliver = (key: string, owed: OwedReply) =>
        settlement(owed).pipe(
          Effect.raceFirst(
            postAsWritten(owed).pipe(
              Effect.catch((error) => Effect.logWarning("cannot follow the answer", error)),
              Effect.andThen(Effect.never),
            ),
          ),
          whileTyping(owed.channelId),
          Effect.flatMap((record) => turn(owed.channelId)(settle(key, owed, record))),
          Effect.andThen(watchCache(owed.channelId)),
          Effect.catch((error) => Effect.logError("reply not delivered", error)),
          Effect.annotateLogs({ key, channelId: owed.channelId }),
          FiberSet.run(deliveries),
        );

      const noteHeard = async (tx: Tx, message: Incoming) => {
        await remember(tx, peopleIn(message));
        const channel = (await tx.doc(Channels)).byId[message.channelId];
        if (channel && BigInt(message.id) > BigInt(channel.lastHeard ?? 0))
          channel.lastHeard = message.id;
      };

      const overhear = Effect.fn("Sessions.overhear")(function* (
        conversation: Conversation,
        message: Incoming,
        transcript: string,
      ) {
        yield* harness.commit(async (tx) => {
          await conversation.admit(tx, {
            type: "write",
            requestId: message.id,
            entry: entryFor(message, transcript),
          });
          await noteHeard(tx, message);
        });
      });

      const answer = Effect.fn("Sessions.answer")(function* (
        conversation: Conversation,
        message: Incoming,
        transcript: string,
        images: readonly ImageContent[],
      ) {
        const owed = yield* harness.commit(async (tx) => {
          const submissionId = await conversation.admit(tx, {
            type: "input",
            requestId: message.id,
            whenBusy: "steer",
            content: [{ type: "text", text: transcript }, ...images],
          });
          const { channelId, addressed } = message;
          const reply = { channelId, submissionId, addressed, replyTo: message.id };
          (await tx.doc(OwedReplies)).byKey[message.id] = reply;
          await noteHeard(tx, message);
          return reply;
        });
        yield* deliver(message.id, owed);
      });

      yield* harness.use(async (h) => h.resume());
      yield* Effect.forEach(yield* owedReplies, ([key, owed]) => deliver(key, owed));
      const channels = yield* harness.use((h, context) => h.snapshot(Channels, context));
      yield* Effect.forEach(Object.keys(channels?.byId ?? {}), watchCache);

      return {
        receive: Effect.fn("Sessions.receive")(function* (message) {
          const answers = message.addressed || settings.openChannels.has(message.channelId);
          const conversation = yield* open(message);
          const { transcript, images } = yield* prepare(message).pipe(
            answers ? whileTyping(message.channelId) : (work) => work,
          );
          yield* answers
            ? answer(conversation, message, transcript, images)
            : overhear(conversation, message, transcript);
        }),
        runTask: Effect.fn("Sessions.runTask")(function* (id, dueAt, nextAt) {
          const doc = yield* harness.use((h, context) => h.snapshot(Schedules, context));
          const channelId = doc?.byId[id]?.channelId;
          const conversation = channelId && (yield* existing(channelId));
          if (!conversation) return;
          const key = `t${id}-${dueAt}`;
          const owed = yield* harness.commit(async (tx) => {
            const { byId } = await tx.doc(Schedules);
            const task = byId[id];
            if (!task || task.paused || task.nextAt !== dueAt) return undefined;
            const submissionId = await conversation.admit(tx, {
              type: "input",
              requestId: key,
              whenBusy: "followUp",
              content: `[system] Scheduled task ${id}, set up by <@${task.createdBy}>, is due. Carry it out now and post the result.\n${task.prompt}`,
            });
            const reply = { channelId, submissionId, addressed: true };
            (await tx.doc(OwedReplies)).byKey[key] = reply;
            if (nextAt === undefined) delete byId[id];
            else task.nextAt = nextAt;
            return reply;
          });
          if (owed) yield* deliver(key, owed);
        }),
        heardUpTo: Effect.fn("Sessions.heardUpTo")(function* (now) {
          return yield* harness.commit(async (tx) => {
            const channels = await tx.doc(Channels);
            const since = (channels.since ??= now);
            const byChannel = new Map(
              Object.entries(channels.byId).map(([id, { lastHeard }]) => [id, lastHeard]),
            );
            return { since, byChannel };
          });
        }),
        stop: Effect.fn("Sessions.stop")(function* (channelId) {
          const conversation = yield* existing(channelId);
          if (!conversation) return false;
          const waiting = yield* owedReplies;
          yield* harness.use((_, context) => conversation.abort(context));
          yield* watchCache(channelId);
          return waiting.some(([, owed]) => owed.channelId === channelId);
        }),
        reset: Effect.fn("Sessions.reset")(function* (channelId) {
          const conversation = yield* existing(channelId);
          if (!conversation) return;
          yield* harness.use(async (_, context) => {
            await conversation.abort(context);
            await conversation.reset(undefined, context);
          });
        }),
      };
    }),
  );
}
