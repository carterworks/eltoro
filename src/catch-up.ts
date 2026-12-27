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

/** Messages posted after the last one each channel's session holds, oldest first. */
export const missedMessages = Effect.gen(function* () {
  const { guildId } = yield* Settings;
  const sessions = yield* Sessions;
  const rest = yield* DiscordREST;
  const now = DateTime.toEpochMillis(yield* DateTime.now);
  const heard = yield* sessions.heardUpTo(String(idAt(now)));
  const oldest = later(BigInt(heard.since), idAt(now - Duration.toMillis(REACH)));

  const patiently = <A, E extends { readonly message: string }, R>(
    request: Effect.Effect<A, E, R>,
  ) =>
    request.pipe(
      Effect.catchIf(refused, () => Effect.undefined),
      Effect.tapError((error) => Effect.logWarning("cannot catch up yet", error.message)),
      Effect.retry(untilDiscordRecovers),
    );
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

  const missedIn = Effect.fnUntraced(function* (
    channel: Extract<(typeof inServer)[number], { last_message_id?: unknown }>,
  ) {
    let after = later(BigInt(heard.byChannel.get(channel.id) ?? 0), oldest);
    if (BigInt(channel.last_message_id ?? 0) <= after) return [];
    const missed: Discord.MessageResponse[] = [];
    for (;;) {
      const page = yield* patiently(
        rest.listMessages(channel.id, { after: String(after), limit: PAGE }),
      );
      const ascending = [...(page ?? [])].sort((a, b) => (BigInt(a.id) < BigInt(b.id) ? -1 : 1));
      missed.push(...ascending);
      if (ascending.length < PAGE) break;
      after = BigInt(ascending.at(-1)!.id);
    }
    return missed.map((message) => ({
      ...message,
      ...("guild_id" in channel && { guild_id: channel.guild_id }),
    }));
  });
  const channels = [...inServer, ...others.filter((channel) => channel !== undefined)];
  return (yield* Effect.forEach(channels, missedIn, { concurrency: 4 })).flat();
});
