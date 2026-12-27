import { NodeRuntime } from "@effect/platform-node";
import { Layer } from "effect";
import { bot } from "./fakes.ts";

const [discord, model, state, hands] = process.argv.slice(2) as [string, string, string, string];
NodeRuntime.runMain(Layer.launch(bot({ discord, model, state, hands })));
