import type { Context as PiContext } from "@earendil-works/chord/context";
import {
  defineTool,
  type ToolExecutionApi,
  type ToolExecutionResult,
  type ToolRegistration,
  type Tx,
} from "@earendil-works/pi-durable";
import { Cause, Context, Duration, Effect, Schema } from "effect";

const DEADLINE_SECONDS = 60;

export class ToolError extends Schema.TaggedError<ToolError>()("ToolError", {
  message: Schema.String,
}) {}

export class Call extends Context.Service<
  Call,
  {
    readonly api: ToolExecutionApi;
    readonly context: PiContext;
    readonly commit: <A>(change: (tx: Tx) => Promise<A>) => Effect.Effect<A>;
  }
>()("eltoro/tool/Call") {}

export const text = (value: string) => [{ type: "text" as const, text: value }];

export const tool = <const Fields extends Schema.Struct.Fields, R>(options: {
  readonly name: string;
  readonly description: string;
  readonly parameters: Fields;
  /** Safe to run again after a crash cut it off. */
  readonly repeatable?: boolean;
  readonly outputLimits?: ToolRegistration["outputLimits"];
  /** Calls to a shell process that is down would otherwise wait forever. */
  readonly deadlineSeconds?: (args: Schema.Struct<Fields>["Type"]) => number;
  readonly run: (
    args: Schema.Struct<Fields>["Type"],
  ) => Effect.Effect<string | ToolExecutionResult, { readonly message: string }, R>;
}) =>
  Effect.gen(function* () {
    const services = yield* Effect.context<Exclude<R, Call>>();
    const Parameters = Schema.Struct(options.parameters);
    const decode = Schema.decodeUnknownEffect(
      Parameters as unknown as Schema.Codec<Schema.Struct<Fields>["Type"], unknown>,
    );
    return defineTool({
      name: options.name,
      description: options.description,
      parameters: Schema.toJsonSchemaDocument(Parameters).schema,
      replay: options.repeatable ? "safe" : "unsafe",
      ...(options.outputLimits && { outputLimits: options.outputLimits }),
      execute: (args, api, context) =>
        decode(args).pipe(
          Effect.flatMap((parameters) => {
            const seconds = options.deadlineSeconds?.(parameters) ?? DEADLINE_SECONDS;
            return options.run(parameters).pipe(
              Effect.timeoutOrElse({
                duration: Duration.seconds(seconds),
                orElse: () =>
                  Effect.fail(new ToolError({ message: `No answer after ${seconds} seconds.` })),
              }),
            );
          }),
          Effect.map((result) => (typeof result === "string" ? { output: text(result) } : result)),
          Effect.catchCause((cause) =>
            Cause.hasInterrupts(cause)
              ? Effect.failCause(cause)
              : Effect.succeed({
                  output: text((Cause.squash(cause) as Error).message),
                  isError: true,
                }),
          ),
          Effect.withSpan(`tool.${options.name}`),
          Effect.provideService(Call, {
            api,
            context,
            commit: (change) => Effect.promise(() => api.commit(change, context)),
          }),
          (run) =>
            Effect.runPromiseWith(services)(
              run as Effect.Effect<ToolExecutionResult>,
              context.abortSignal && { signal: context.abortSignal },
            ),
        ),
    });
  });
