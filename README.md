# eltoro

El toro, the Discord bot in the bullpen. Pi Durable runs the agent, Effect the rest.

```sh
pnpm install
pnpm check && pnpm test
DISCORD_TOKEN=… DISCORD_GUILD_ID=… OPENCODE_API_KEY=… pnpm start
```

Optional settings are in `src/settings.ts`. `ELTORO_OPEN_CHANNELS` lists the channels where el toro hears every
message; elsewhere it answers only mentions and replies. Its personality is `persona.md`.

The Discord application needs the Message Content intent.
