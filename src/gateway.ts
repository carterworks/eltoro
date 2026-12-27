import {
  ChannelType,
  Client,
  Events,
  GatewayIntentBits,
  type Interaction,
  type Message,
  MessageType,
  Partials,
  type User,
} from "discord.js";
import { Effect, Layer, Queue, Redacted, Schema } from "effect";
import type { Heard, Incoming, Person } from "./message.ts";
import { Sessions } from "./sessions.ts";
import { Settings } from "./settings.ts";

class GatewayError extends Schema.TaggedError<GatewayError>()("GatewayError", {
  cause: Schema.Defect(),
}) {}

const call = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => new GatewayError({ cause }) });

const COMMANDS = [
  { name: "stop", description: "Stop what el toro is doing in this channel" },
  { name: "reset", description: "Start a fresh session in this channel" },
];

const person = (message: Message, user: User): Person => ({
  id: user.id,
  username: user.username,
  name: message.guild?.members.cache.get(user.id)?.displayName ?? user.displayName,
});

const heard = (message: Message, quoted?: Message): Heard => ({
  id: message.id,
  author: person(message, message.author),
  text: message.content,
  sentAt: message.createdAt,
  mentions: message.mentions.users.map((user) => person(message, user)),
  files: message.attachments.map((file) => file.name),
  ...(quoted && { replyTo: { author: person(quoted, quoted.author), text: quoted.content } }),
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const settings = yield* Settings;
    const sessions = yield* Sessions;
    const inbox = yield* Queue.unbounded<Message>();
    const services = yield* Effect.context();

    const client = yield* Effect.acquireRelease(
      Effect.sync(
        () =>
          new Client({
            intents: [
              GatewayIntentBits.Guilds,
              GatewayIntentBits.GuildMessages,
              GatewayIntentBits.MessageContent,
              GatewayIntentBits.DirectMessages,
            ],
            partials: [Partials.Channel],
            rest: { api: settings.discordApi },
          }),
      ),
      (open) => Effect.promise(() => open.destroy()),
    );

    // The agent has a shell, so only this server's members may reach it, also by DM.
    const belongs = (guildId: string | null, user: User) =>
      guildId !== null
        ? Effect.succeed(guildId === settings.guildId)
        : call(async () => {
            const guild = await client.guilds.fetch(settings.guildId);
            await guild.members.fetch(user.id);
          }).pipe(
            Effect.as(true),
            Effect.catch(() => Effect.succeed(false)),
          );

    const read = Effect.fn("Gateway.read")(function* (message: Message) {
      const ordinary = message.type === MessageType.Default || message.type === MessageType.Reply;
      if (!ordinary || message.author.bot || !(yield* belongs(message.guildId, message.author)))
        return;
      const self = client.user?.id;
      const quoted =
        message.type === MessageType.Reply
          ? yield* call(() => message.fetchReference()).pipe(
              Effect.catch(() => Effect.succeed(undefined)),
            )
          : undefined;
      const { channel } = message;
      const incoming: Incoming = {
        ...heard(message, quoted),
        channelId: message.channelId,
        addressed:
          channel.type === ChannelType.DM ||
          (self !== undefined && message.mentions.users.has(self)) ||
          (self !== undefined && quoted?.author.id === self),
        ...(channel.isThread() && {
          threadStarter: call(() => channel.fetchStarterMessage()).pipe(
            Effect.map((starter) => (starter ? heard(starter) : undefined)),
            Effect.catch(() => Effect.succeed(undefined)),
          ),
        }),
      };
      yield* sessions.receive(incoming);
    });

    const command = Effect.fn("Gateway.command")(function* (interaction: Interaction) {
      if (!interaction.isChatInputCommand()) return;
      if (!(yield* belongs(interaction.guildId, interaction.user))) return;
      yield* call(() => interaction.deferReply());
      const { channelId } = interaction;
      let outcome = "fresh start. what's up?";
      if (interaction.commandName === "stop")
        outcome = (yield* sessions.stop(channelId)) ? "stopped." : "wasn't doing anything.";
      else yield* sessions.reset(channelId);
      yield* call(() => interaction.editReply(outcome));
    });

    const survive = <A, E>(name: string, work: Effect.Effect<A, E>) =>
      work.pipe(Effect.catchCause((cause) => Effect.logError(name, cause)));
    const run = Effect.runForkWith(services);

    client.on(Events.MessageCreate, (message) => Queue.offerUnsafe(inbox, message));
    client.on(Events.InteractionCreate, (interaction) =>
      run(survive("command failed", command(interaction))),
    );
    client.on(Events.Error, (error) => run(Effect.logError("gateway", error)));
    client.on(Events.ClientReady, (ready) =>
      run(
        Effect.logInfo(`connected as ${ready.user.tag}`).pipe(
          Effect.andThen(
            survive(
              "commands not registered",
              call(() => ready.application.commands.set(COMMANDS)),
            ),
          ),
        ),
      ),
    );

    yield* Queue.take(inbox).pipe(
      Effect.flatMap((message) => survive("message failed", read(message))),
      Effect.forever,
      Effect.forkScoped,
    );
    yield* call(() => client.login(Redacted.value(settings.discordToken)));
  }),
);
