import { Config, Context, DateTime, Layer, type Redacted, Schema } from "effect";

const ids = (name: string) =>
  Config.String(name).pipe(
    Config.withDefault(""),
    Config.map((list) => new Set(list.split(/[\s,]+/).filter(Boolean))),
  );

export class Settings extends Context.Service<
  Settings,
  {
    readonly discordToken: Redacted.Redacted;
    readonly discordApi: string;
    readonly guildId: string;
    readonly openChannels: ReadonlySet<string>;
    readonly statePath: string;
    readonly personaPath: string;
    readonly timeZone: DateTime.TimeZone.Named;
  }
>()("eltoro/Settings") {
  static readonly layer = Layer.effect(
    Settings,
    Config.all({
      discordToken: Config.Redacted("DISCORD_TOKEN"),
      discordApi: Config.String("DISCORD_API").pipe(
        Config.withDefault("https://discord.com/api/v10"),
      ),
      guildId: Config.NonEmptyString("DISCORD_GUILD_ID"),
      openChannels: ids("ELTORO_OPEN_CHANNELS"),
      statePath: Config.String("ELTORO_STATE").pipe(Config.withDefault("state/eltoro.sqlite")),
      personaPath: Config.String("ELTORO_PERSONA").pipe(Config.withDefault("persona.md")),
      timeZone: Config.schema(Schema.TimeZoneNamedFromString, "ELTORO_TIMEZONE").pipe(
        Config.withDefault(DateTime.zoneMakeNamedUnsafe("America/Denver")),
      ),
    }),
  );
}
