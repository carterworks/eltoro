# eltoro

El toro, the Discord bot in the bullpen. Pi Durable runs the agent, Effect the rest.

```sh
pnpm install
pnpm check && pnpm test
export ELTORO_HANDS=/tmp/hands.sock
ELTORO_WORKSPACE=… ELTORO_ATTACHMENTS=… node src/hands/main.ts &
DISCORD_TOKEN=… DISCORD_GUILD_ID=… OPENCODE_API_KEY=… EXA_API_KEY=… pnpm start
```

`src/hands` runs the shell and touches files. Run it as another user than the bot, one that cannot read the bot's keys.

Optional settings are in `src/settings.ts`. `ELTORO_OPEN_CHANNELS` lists the channels where el toro hears every
message; elsewhere it answers only mentions and replies. Its personality is `persona.md`.

The Discord application needs the Message Content intent.
