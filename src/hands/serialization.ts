import { Layer } from "effect";
import { RpcSerialization } from "effect/rpc";

const isMessage = (item: unknown) => typeof item === "object" && item !== null && "_tag" in item;

/** NDJSON that drops the connection on a line that is no message; Effect's stops for good on `null`. */
export const Serialization = Layer.succeed(RpcSerialization.RpcSerialization, {
  ...RpcSerialization.ndjson,
  makeUnsafe: (options) => {
    const parser = RpcSerialization.ndjson.makeUnsafe(options);
    return {
      ...parser,
      decode: (data) => {
        const items = parser.decode(data);
        if (!items.every(isMessage)) throw new Error("Not an RPC message");
        return items;
      },
    };
  },
});
