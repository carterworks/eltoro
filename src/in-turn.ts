import { Effect, Semaphore } from "effect";

/** Runs work for one channel at a time. Not `PartitionedSemaphore`, whose permits all channels share. */
export const inTurn = () => {
  const turns = new Map<string, Semaphore.Semaphore>();
  return (channelId: string) => {
    const turn = turns.get(channelId) ?? Semaphore.makeUnsafe(1);
    turns.set(channelId, turn);
    return <A, E, R>(work: Effect.Effect<A, E, R>) => Semaphore.withPermit(turn, work);
  };
};
