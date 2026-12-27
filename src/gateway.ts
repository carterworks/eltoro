import { Discord, DiscordREST } from "dfx";
import { DateTime, Effect, FiberHandle, Layer, Queue } from "effect";
import { type CatchUp, startCatchUp } from "./catch-up.ts";
import { Inbox, refused, untilDiscordRecovers } from "./discord.ts";
import { inTurn } from "./in-turn.ts";
import type { Heard, Incoming, Person } from "./message.ts";
import { Sessions } from "./sessions.ts";
import { Settings } from "./settings.ts";

const COMMANDS = [
  { name: "stop", description: "Stop what el toro is doing in this channel" },
  { name: "reset", description: "Start a fresh session in this channel" },
] as const;

export type User = {
  id: string;
  username: string;
  global_name?: string | null;
  bot?: boolean | undefined;
};
type Member = { nick?: string | null } | undefined;

export const person = (user: User, member?: Member): Person => ({
  id: user.id,
  username: user.username,
  name: member?.nick ?? user.global_name ?? user.username,
  nameIsCurrent: member !== undefined,
});

type Raw = {
  id: string;
  content: string;
  timestamp: string;
  author: User;
  member?: Member;
  mentions: readonly (User & { member?: Member })[];
  attachments: readonly { filename: string; url: string; content_type?: string | undefined }[];
};

type Received = Raw & {
  type: number;
  channel_id: string;
  guild_id?: string | undefined;
  referenced_message?: Pick<Raw, "author" | "content"> | null | undefined;
};

const heard = (message: Raw): Heard => ({
  id: message.id,
  author: person(message.author, message.member),
  text: message.content,
  sentAt: DateTime.makeUnsafe(message.timestamp),
  mentions: message.mentions.map((user) => person(user, user.member)),
  files: message.attachments.map((file) => ({
    name: file.filename,
    url: file.url,
    contentType: file.content_type,
  })),
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const { guildId } = yield* Settings;
    const sessions = yield* Sessions;
    const inbox = yield* Inbox;
    const rest = yield* DiscordREST;
    const self = yield* rest.getMyUser();

    // The agent has a shell, so only this server's members may reach it, also by DM.
    const belongs = (from: string | undefined, user: User) =>
      from !== undefined
        ? Effect.succeed(from === guildId)
        : rest.getGuildMember(guildId, user.id).pipe(
            Effect.as(true),
            Effect.catchIf(refused, () => Effect.succeed(false)),
            Effect.retry(untilDiscordRecovers),
          );

    const threadStarter = Effect.fn("Gateway.threadStarter")(
      function* (channelId: string) {
        const channel = yield* rest.getChannel(channelId);
        if (!("thread_metadata" in channel) || !channel.parent_id) return undefined;
        return heard(yield* rest.getMessage(channel.parent_id, channelId));
      },
      Effect.orElseSucceed(() => undefined),
    );

    const onMessage = Effect.fn("Gateway.onMessage")(function* (message: Received) {
      const isReply = message.type === Discord.MessageType.REPLY;
      if (message.author.bot || !(isReply || message.type === Discord.MessageType.DEFAULT)) return;
      if (!(yield* belongs(message.guild_id, message.author))) return;
      const quoted = isReply ? message.referenced_message : undefined;
      const incoming: Incoming = {
        ...heard(message),
        ...(quoted && { replyTo: { author: person(quoted.author), text: quoted.content } }),
        channelId: message.channel_id,
        addressed:
          message.guild_id === undefined ||
          quoted?.author.id === self.id ||
          message.mentions.some((user) => user.id === self.id),
        threadStarter: threadStarter(message.channel_id),
      };
      yield* sessions.receive(incoming);
    });

    const onInteraction = Effect.fn("Gateway.onInteraction")(function* (
      interaction: Discord.GatewayInteractionCreateDispatchData,
    ) {
      if (interaction.type !== Discord.InteractionTypes.APPLICATION_COMMAND) return;
      const user = interaction.member?.user ?? interaction.user;
      const channelId = interaction.channel?.id;
      if (!user || !channelId || !(yield* belongs(interaction.guild_id, user))) return;
      const outcome =
        interaction.data.name === "stop"
          ? Effect.map(sessions.stop(channelId), (busy) =>
              busy ? "stopped." : "wasn't doing anything.",
            )
          : Effect.as(sessions.reset(channelId), "fresh start. what's up?");
      yield* rest.createInteractionResponse(interaction.id, interaction.token, {
        payload: {
          type: Discord.InteractionCallbackTypes.CHANNEL_MESSAGE_WITH_SOURCE,
          data: { content: yield* outcome },
        },
      });
    });

    const survive = <A, E, R>(work: Effect.Effect<A, E, R>) =>
      work.pipe(
        Effect.asVoid,
        Effect.catchCause((cause) => Effect.logError("event failed", cause)),
      );
    const turn = inTurn();
    const sweep = yield* FiberHandle.make<void>();
    let missedIn: CatchUp["missedIn"] = () => Effect.succeed([]);

    const hearMissed = Effect.fn("Gateway.hearMissed")(function* (
      missed: typeof missedIn,
      channelId: string,
      from: string | undefined,
      before?: string,
    ) {
      const messages = yield* missed(channelId, before);
      if (messages.length > 0) yield* Effect.logInfo(`missed ${messages.length} in ${channelId}`);
      yield* Effect.forEach(
        messages,
        (message) => survive(onMessage({ ...message, ...(from && { guild_id: from }) })),
        { discard: true },
      );
    });

    const onReady = Effect.gen(function* () {
      const catchUp = yield* startCatchUp;
      missedIn = catchUp.missedIn;
      yield* catchUp.channelsBehind.pipe(
        Effect.flatMap(
          Effect.forEach(({ id, guildId }) => turn(id)(hearMissed(catchUp.missedIn, id, guildId)), {
            concurrency: "unbounded",
            discard: true,
          }),
        ),
        survive,
        FiberHandle.run(sweep),
      );
    });

    yield* Effect.gen(function* () {
      const event = yield* Queue.take(inbox);
      if (event.t === "READY") yield* survive(onReady);
      if (event.t === "INTERACTION_CREATE")
        yield* Effect.forkScoped(survive(onInteraction(event.d)));
      if (event.t !== "MESSAGE_CREATE") return;
      const { d: message } = event;
      // What the channel missed goes first: this message would hide the gap.
      yield* hearMissed(missedIn, message.channel_id, message.guild_id, message.id).pipe(
        Effect.andThen(onMessage(message)),
        turn(message.channel_id),
        survive,
        Effect.forkScoped,
      );
    }).pipe(Effect.forever, Effect.forkScoped);
    yield* rest.getMyApplication().pipe(
      Effect.flatMap(({ id }) => rest.bulkSetApplicationCommands(id, COMMANDS)),
      survive,
    );
    yield* Effect.logInfo(`connected as ${self.username}`);
  }),
);
