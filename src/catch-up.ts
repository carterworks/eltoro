import { type Discord, DiscordREST } from "dfx";
import { DateTime, Duration, Effect } from "effect";
import { refused, untilDiscordRecovers } from "./discord.ts";
import { Sessions } from "./sessions.ts";
import { Settings } from "./settings.ts";

const DISCORD_EPOCH = 1_420_070_400_000;
const PAGE = 100;
/** Older messages are no longer worth an answer. */
const REACH = Duration.days(3);

const idAt = (millis: number) => BigInt(millis - DISCORD_EPOCH) << 22n;
const later = (a: bigint, b: bigint) => (a > b ? a : b);

/** Finds what was posted since the last message each channel's session holds, as of now. */
export const startCatchUp = Effect.gen(function* () {
  const { guildId } = yield* Settings;
  const sessions = yield* Sessions;
  const rest = yield* DiscordREST;
  const now = DateTime.toEpochMillis(yield* DateTime.now);
  const heard = yield* sessions.heardUpTo(String(idAt(now)));
  const oldest = later(BigInt(heard.since), idAt(now - Duration.toMillis(REACH)));
  const newestHeard = (channelId: string) =>
    later(BigInt(heard.byChannel.get(channelId) ?? 0), oldest);
  const caughtUp = new Set<string>();

  const patiently = <A, E extends { readonly message: string }, R>(
    request: Effect.Effect<A, E, R>,
  ) =>
    request.pipe(
      Effect.catchIf(refused, () => Effect.undefined),
      Effect.tapError((error) => Effect.logWarning("cannot catch up yet", error.message)),
      Effect.retry(untilDiscordRecovers),
    );

  return {
    /** Oldest first. Waits for as long as Discord cannot list the channel. */
    hearMissed: Effect.fn("CatchUp.hearMissed")(function* <E, R>(
      channelId: string,
      hear: (message: Discord.MessageResponse) => Effect.Effect<void, E, R>,
      before?: string,
    ) {
      if (caughtUp.has(channelId)) return;
      const missed: Discord.MessageResponse[] = [];
      for (let after = newestHeard(channelId); ; after = BigInt(missed.at(-1)!.id)) {
        const page = yield* patiently(
          rest.listMessages(channelId, { after: String(after), limit: PAGE }),
        );
        missed.push(...[...(page ?? [])].sort((a, b) => (BigInt(a.id) < BigInt(b.id) ? -1 : 1)));
        if ((page?.length ?? 0) < PAGE) break;
      }
      const due = missed.filter(({ id }) => before === undefined || BigInt(id) < BigInt(before));
      if (due.length > 0) yield* Effect.logInfo(`missed ${due.length} in ${channelId}`);
      yield* Effect.forEach(due, hear, { discard: true });
      // Only now: when a reconnect interrupts this, the channel's next message must start it again.
      caughtUp.add(channelId);
    }),
    /** Each lookup on its own, so that one Discord cannot answer holds up nothing else. */
    forEachBehind: (
      visit: (channelId: string, guildId: string | undefined) => Effect.Effect<void>,
    ) => {
      type Found = {
        readonly id: string;
        readonly last_message_id?: string | null | undefined;
        readonly guild_id?: string | undefined;
      };
      const visitIfBehind = (channel: Found) =>
        BigInt(channel.last_message_id ?? 0) > newestHeard(channel.id)
          ? visit(channel.id, channel.guild_id)
          : Effect.void;
      const all = <A, E>(items: readonly A[], each: (item: A) => Effect.Effect<void, E>) =>
        Effect.forEach(items, each, { concurrency: "unbounded", discard: true });
      return Effect.all(
        [
          patiently(rest.listGuildChannels(guildId)).pipe(
            Effect.flatMap((channels) =>
              all(channels ?? [], (channel) =>
                Effect.all(
                  [
                    visitIfBehind(channel),
                    patiently(rest.listPublicArchivedThreads(channel.id, { limit: PAGE })).pipe(
                      Effect.flatMap((archived) => all(archived?.threads ?? [], visitIfBehind)),
                    ),
                  ],
                  { concurrency: "unbounded", discard: true },
                ),
              ),
            ),
          ),
          patiently(rest.getActiveGuildThreads(guildId)).pipe(
            Effect.flatMap((active) => all(active?.threads ?? [], visitIfBehind)),
          ),
          all([...heard.byChannel.keys()], (id) =>
            patiently(rest.getChannel(id)).pipe(
              Effect.flatMap((channel) => (channel ? visitIfBehind(channel) : Effect.void)),
            ),
          ),
        ],
        { concurrency: "unbounded", discard: true },
      );
    },
  };
});

export type CatchUp = Effect.Success<typeof startCatchUp>;
