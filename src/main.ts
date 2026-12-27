import { NodeRuntime } from "@effect/platform-node";
import { Layer } from "effect";
import * as Gateway from "./gateway.ts";
import { Model } from "./model.ts";
import { Outbound } from "./outbound.ts";
import { Sessions } from "./sessions.ts";
import { Settings } from "./settings.ts";

const Main = Gateway.layer.pipe(
  Layer.provide(Sessions.layer),
  Layer.provide(Layer.mergeAll(Model.layer, Outbound.layer)),
  Layer.provideMerge(Settings.layer),
);

NodeRuntime.runMain(Layer.launch(Main));
