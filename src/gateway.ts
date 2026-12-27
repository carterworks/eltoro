import { Discord, DiscordREST } from "dfx";
import { DateTime, Effect, Layer, PartitionedSemaphore, Queue } from "effect";
import { missedMessages } from "./catch-up.ts";
import { Inbox, refused, untilDiscordRecovers } from "./discord.ts";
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

    const inOrder = yield* PartitionedSemaphore.make<string>({ permits: 1 });
    const survive = <A, E, R>(work: Effect.Effect<A, E, R>) =>
      work.pipe(
        Effect.asVoid,
        Effect.catchCause((cause) => Effect.logError("event failed", cause)),
      );

    const inTurn = (message: Received) =>
      survive(onMessage(message)).pipe(
        PartitionedSemaphore.withPermit(inOrder, message.channel_id),
        Effect.forkScoped,
        Effect.asVoid,
      );

    yield* Queue.take(inbox).pipe(
      Effect.flatMap((event) => {
        if (event.t === "MESSAGE_CREATE") return inTurn(event.d);
        // Before any later event, whose message would hide the gap.
        if (event.t === "READY")
          return missedMessages.pipe(
            Effect.tap((missed) => Effect.logInfo(`missed ${missed.length} messages`)),
            Effect.flatMap(Effect.forEach(inTurn, { discard: true })),
            survive,
          );
        if (event.t === "INTERACTION_CREATE")
          return Effect.asVoid(Effect.forkScoped(survive(onInteraction(event.d))));
        return Effect.void;
      }),
      Effect.forever,
      Effect.forkScoped,
    );
    yield* rest.getMyApplication().pipe(
      Effect.flatMap(({ id }) => rest.bulkSetApplicationCommands(id, COMMANDS)),
      survive,
    );
    yield* Effect.logInfo(`connected as ${self.username}`);
  }),
);
