import { GatewayClient } from "./gateway/client.js";

export { EventStreamError } from "./errors.js";
export { GatewayAdmin, GatewayClient, GatewayConsumer, GatewayProducer } from "./gateway/client.js";
export type { AutoOffsetReset, GatewayClientOptions, MutableTopicSettings, ReadRecordsOptions, TopicSettings } from "./gateway/client.js";
export { asBytes, recordText } from "./records.js";
export type { BytesOrText, NewRecord, Record, RecordMetadata } from "./records.js";
export { RetryPolicy } from "./retry.js";
export * as native from "./native/index.js";

export function connect(gatewayUrl: string, accessToken: string, options = {}): GatewayClient {
  return new GatewayClient(gatewayUrl, accessToken, options);
}
