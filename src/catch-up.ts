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
    /** Oldest first, and only once. Waits for as long as Discord cannot list the channel. */
    missedIn: Effect.fn("CatchUp.missedIn")(function* (channelId: string, before?: string) {
      if (caughtUp.has(channelId)) return [];
      const missed: Discord.MessageResponse[] = [];
      for (let after = newestHeard(channelId); ; after = BigInt(missed.at(-1)!.id)) {
        const page = yield* patiently(
          rest.listMessages(channelId, { after: String(after), limit: PAGE }),
        );
        missed.push(...[...(page ?? [])].sort((a, b) => (BigInt(a.id) < BigInt(b.id) ? -1 : 1)));
        if ((page?.length ?? 0) < PAGE) break;
      }
      caughtUp.add(channelId);
      return missed.filter(({ id }) => before === undefined || BigInt(id) < BigInt(before));
    }),
    channelsBehind: Effect.gen(function* () {
      const inServer = [
        ...((yield* patiently(rest.listGuildChannels(guildId))) ?? []),
        ...((yield* patiently(rest.getActiveGuildThreads(guildId)))?.threads ?? []),
      ];
      const listed = new Set<string>(inServer.map(({ id }) => id));
      const others = yield* Effect.forEach(
        [...heard.byChannel.keys()].filter((id) => !listed.has(id)),
        (id) => patiently(rest.getChannel(id)),
        { concurrency: 4 },
      );
      return [...inServer, ...others.filter((channel) => channel !== undefined)]
        .filter(
          (channel) =>
            "last_message_id" in channel &&
            BigInt(channel.last_message_id ?? 0) > newestHeard(channel.id),
        )
        .map((channel) => ({
          id: channel.id,
          guildId: "guild_id" in channel ? channel.guild_id : undefined,
        }));
    }),
  };
});

export type CatchUp = Effect.Success<typeof startCatchUp>;
