export { AccountError } from "./errors";
export type NativeStreamReference = Readonly<{
  session: string;
  sequence: number;
}>;
export type NativeHistoryRequest = {
  preview?: (bytes: Uint8Array) => void;
  localView?: string;
  stream: NativeStreamReference;
  topic: number;
  channel: string;
  before?: { micros: string; message: string };
  after?: { micros: string; message: string };
  limit: number;
};
