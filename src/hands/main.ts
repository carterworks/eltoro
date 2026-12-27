import { NodeHttpClient, NodeRuntime, NodeServices, NodeSocketServer } from "@effect/platform-node";
import { Config, Effect, Layer } from "effect";
import { RpcSerialization, RpcServer } from "effect/rpc";
import { HandsRpcs } from "./protocol.ts";
import { HandlersLive } from "./server.ts";

const SocketLive = Layer.unwrap(
  Effect.map(Config.String("ELTORO_HANDS"), (path) => NodeSocketServer.layer({ path })),
);

RpcServer.layer(HandsRpcs).pipe(
  Layer.provide(HandlersLive),
  Layer.provide(RpcServer.layerProtocolSocketServer),
  Layer.provide([SocketLive, RpcSerialization.layerNdjson]),
  Layer.provide([NodeHttpClient.layerUndici, NodeServices.layer]),
  Layer.launch,
  NodeRuntime.runMain,
);
