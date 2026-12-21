import { BoilStreamLiveConsumer, BoilStreamSnapshotConsumer, type LiveConsumerOptions } from "boilstream-consumer/live";
import type { ConsumerFactory } from "../stream/history";

export const consumer: ConsumerFactory = (url, options) =>
  options.mode === "live"
    ? new BoilStreamLiveConsumer(url, options as LiveConsumerOptions)
    : new BoilStreamSnapshotConsumer(url, options);
