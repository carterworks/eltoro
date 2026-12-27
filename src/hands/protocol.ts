import { Schema } from "effect";
import { Rpc, RpcGroup } from "effect/rpc";

/** Failures the model should read, such as a missing file. */
export class HandsError extends Schema.TaggedError<HandsError>()("HandsError", {
  message: Schema.String,
}) {}

export const RunEvent = Schema.Union([
  Schema.TaggedStruct("Output", { text: Schema.String }),
  Schema.TaggedStruct("Exited", { code: Schema.Int }),
  Schema.TaggedStruct("TimedOut", {}),
]);

export const Contents = Schema.Union([
  Schema.TaggedStruct("Text", { text: Schema.String, nextLine: Schema.optionalKey(Schema.Int) }),
  Schema.TaggedStruct("Image", { bytes: Schema.Uint8ArrayFromBase64, mimeType: Schema.String }),
]);

const call = <const Tag extends string, F extends Schema.Struct.Fields, S extends Schema.Top>(
  tag: Tag,
  payload: F,
  success: S,
) => Rpc.make(tag, { payload, success, error: HandsError });

/** Everything the model can do to the machine, run as a user that holds none of the bot's keys. */
export class HandsRpcs extends RpcGroup.make(
  Rpc.make("Run", {
    payload: { command: Schema.String, timeoutSeconds: Schema.Int },
    success: RunEvent,
    error: HandsError,
    stream: true,
  }),
  call("Read", { path: Schema.String, fromLine: Schema.Int, lines: Schema.Int }, Contents),
  call("Bytes", { path: Schema.String }, Schema.Uint8ArrayFromBase64),
  call("Write", { path: Schema.String, content: Schema.String }, Schema.Void),
  call(
    "Edit",
    { path: Schema.String, oldText: Schema.String, newText: Schema.String },
    Schema.Void,
  ),
  call(
    "Download",
    { url: Schema.String, folder: Schema.String, name: Schema.String },
    Schema.String,
  ),
) {}
