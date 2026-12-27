import { NodeRuntime, NodeSocket } from "@effect/platform-node";
import { Layer } from "effect";
import { Bot } from "./app.ts";
import { Model } from "./model.ts";

Bot.pipe(
  Layer.provide([Model.layer, NodeSocket.layerWebSocketConstructor]),
  Layer.launch,
  NodeRuntime.runMain,
);
