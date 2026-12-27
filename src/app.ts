import { NodeServices } from "@effect/platform-node";
import { Layer } from "effect";
import { Attachments } from "./attachments.ts";
import { DiscordLayer, Outbound } from "./discord.ts";
import * as Gateway from "./gateway.ts";
import { Hands } from "./hands/client.ts";
import { Images } from "./images.ts";
import { Web } from "./web.ts";
import { Harness } from "./harness.ts";
import * as Scheduler from "./scheduler.ts";
import { Sessions } from "./sessions.ts";
import { Settings } from "./settings.ts";

/** The whole bot except its model and its socket to Discord, which tests replace. */
export const Bot = Layer.mergeAll(Gateway.layer, Scheduler.layer).pipe(
  Layer.provide(Sessions.layer),
  Layer.provide([Outbound.layer, Harness.layer, Attachments.layer]),
  Layer.provide([Hands.layer, Images.layer, Web.layer]),
  Layer.provide(DiscordLayer),
  Layer.provide([Settings.layer, NodeServices.layer]),
);
