import { NodeRuntime, NodeServices } from "@effect/platform-node";
import { Effect, Layer } from "effect";
import { DiscordApiLayer } from "./discord.ts";
import { importHermes } from "./import-hermes.ts";
import { Model } from "./model.ts";
import { Settings } from "./settings.ts";

importHermes(process.argv[2]!).pipe(
  Effect.scoped,
  Effect.provide(
    Layer.mergeAll(DiscordApiLayer, Model.layer).pipe(Layer.provideMerge(Settings.layer)),
  ),
  Effect.provide(NodeServices.layer),
  NodeRuntime.runMain,
);
