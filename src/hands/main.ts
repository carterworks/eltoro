import { NodeHttpClient, NodeRuntime, NodeServices, NodeSocketServer } from "@effect/platform-node";
import { Config, Effect, FileSystem, Layer } from "effect";
import { RpcServer } from "effect/rpc";
import { HandsRpcs } from "./protocol.ts";
import { Serialization } from "./serialization.ts";
import { HandlersLive } from "./server.ts";

const SocketLive = Layer.unwrap(
  Effect.gen(function* () {
    const path = yield* Config.String("ELTORO_HANDS");
    // A killed process leaves its socket behind, and listening on it again fails.
    yield* (yield* FileSystem.FileSystem).remove(path, { force: true });
    return NodeSocketServer.layer({ path });
  }),
);

RpcServer.layer(HandsRpcs).pipe(
  Layer.provide(HandlersLive),
  Layer.provide(RpcServer.layerProtocolSocketServer),
  Layer.provide([SocketLive, Serialization]),
  Layer.provide([NodeHttpClient.layerUndici, NodeServices.layer]),
  Layer.launch,
  NodeRuntime.runMain,
);
