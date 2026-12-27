import { NodeServices } from "@effect/platform-node";
import { Layer } from "effect";
import { DiscordLayer, Outbound } from "./discord.ts";
import * as Gateway from "./gateway.ts";
import { Harness } from "./harness.ts";
import { Sessions } from "./sessions.ts";
import { Settings } from "./settings.ts";

/** The whole bot except its model and its socket to Discord, which tests replace. */
export const Bot = Gateway.layer.pipe(
  Layer.provide(Sessions.layer),
  Layer.provide([Outbound.layer, Harness.layer]),
  Layer.provide(DiscordLayer),
  Layer.provide([Settings.layer, NodeServices.layer]),
);
