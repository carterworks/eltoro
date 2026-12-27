import { NodeSocket } from "@effect/platform-node";
import { Config, Context, Effect, Layer } from "effect";
import { RpcClient, type RpcClientError, type RpcGroup, RpcSerialization } from "effect/rpc";
import { HandsRpcs } from "./protocol.ts";

export class Hands extends Context.Service<
  Hands,
  RpcClient.RpcClient<RpcGroup.Rpcs<typeof HandsRpcs>, RpcClientError.RpcClientError>
>()("eltoro/hands/Hands") {
  static readonly layer = Layer.effect(Hands, RpcClient.make(HandsRpcs)).pipe(
    Layer.provide(RpcClient.layerProtocolSocket({ retryTransientErrors: true })),
    Layer.provide([
      Layer.unwrap(
        Effect.map(Config.String("ELTORO_HANDS"), (path) => NodeSocket.layerNet({ path })),
      ),
      RpcSerialization.layerNdjson,
    ]),
  );
}
