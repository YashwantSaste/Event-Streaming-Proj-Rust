import { asBytes, type BytesOrText, type NewRecord, type Record, type RecordMetadata } from "../records.js";
import { RetryPolicy } from "../retry.js";
import { HttpTransport, pathSegment } from "./transport.js";

type JsonObject = { [key: string]: unknown };
const gatewayRetryPolicy = new RetryPolicy({ maxAttempts: 3, initialBackoffMs: 200 });

export interface GatewayClientOptions {
  timeoutMs?: number;
  retryPolicy?: RetryPolicy;
}

export class GatewayAdmin {
  public constructor(private readonly http: HttpTransport) {}

  public health(): Promise<JsonObject> { return this.http.call("GET", "/health"); }
  public createTopic(name: string, settings: TopicSettings = {}): Promise<JsonObject> {
    return this.http.call("POST", "/topics", withoutUnset({ name, ...settings }));
  }
  public alterTopic(name: string, settings: MutableTopicSettings): Promise<JsonObject> {
    return this.http.call("PATCH", `/topics/${pathSegment(name)}`, withoutUnset(settings));
  }
  public listTopics(): Promise<JsonObject[]> { return this.http.call("GET", "/topics"); }
  public describeTopic(name: string): Promise<JsonObject> { return this.http.call("GET", `/topics/${pathSegment(name)}`); }
  public async readRecords(topic: string, partition: number, options: ReadRecordsOptions = {}): Promise<Record[]> {
    const response = await this.http.call<{ records: StoredRecord[] }>(
      "GET", `/topics/${pathSegment(topic)}/partitions/${partition}/records`, undefined,
      { offset: options.offset ?? 0, max_records: options.maxRecords, max_wait_ms: options.maxWaitMs },
    );
    return response.records.map(storedRecord);
  }
  public brokers(): Promise<JsonObject[]> { return this.http.call("GET", "/brokers"); }
  public consumerGroups(): Promise<JsonObject[]> { return this.http.call("GET", "/groups"); }
  public metricsHistory(): Promise<JsonObject> { return this.http.call("GET", "/metrics/history"); }
  public metricsHistoryCsv(): Promise<string> { return this.http.callForText("GET", `${"/api/v1"}/metrics/history`, undefined, { format: "csv" }); }
  public prometheusMetrics(): Promise<string> { return this.http.callForText("GET", "/metrics"); }
}

export class GatewayProducer {
  public constructor(private readonly http: HttpTransport) {}

  public async send(topic: string, value: BytesOrText, key?: BytesOrText, partition?: number): Promise<RecordMetadata> {
    return (await this.sendBatch(topic, [{ value, key, partition }]))[0]!;
  }
  public async sendBatch(topic: string, records: Iterable<NewRecord>): Promise<RecordMetadata[]> {
    const body = { records: [...records].map(recordToProduce) };
    const response = await this.http.call<{ records: Array<{ partition: number; offset: number }> }>(
      "POST", `/topics/${pathSegment(topic)}/records`, body,
    );
    return response.records.map((stored) => ({ topic, partition: stored.partition, offset: stored.offset }));
  }
}

export class GatewayConsumer {
  private readonly path: string;
  private constructor(private readonly http: HttpTransport, consumerId: string) {
    this.path = `/consumers/${pathSegment(consumerId)}`;
  }

  public static async open(http: HttpTransport, groupId: string, topics: readonly string[], autoOffsetReset: AutoOffsetReset): Promise<GatewayConsumer> {
    const opened = await http.call<{ consumer_id: string }>("POST", "/consumers", {
      group_id: groupId, topics, auto_offset_reset: autoOffsetReset,
    });
    return new GatewayConsumer(http, opened.consumer_id);
  }

  public async poll(): Promise<Record[]> {
    const response = await this.http.call<{ records: StoredRecord[] }>("GET", `${this.path}/records`);
    return response.records.map(storedRecord);
  }
  public commit(): Promise<void> { return this.http.call("POST", `${this.path}/offsets`, {}).then(() => undefined); }
  public close(): Promise<void> { return this.http.call("DELETE", this.path).then(() => undefined); }
  public async *records(): AsyncIterable<Record> { while (true) yield* await this.poll(); }
}

export class GatewayClient {
  public readonly admin: GatewayAdmin;
  private readonly http: HttpTransport;

  public constructor(gatewayUrl: string, accessToken: string, options: GatewayClientOptions = {}) {
    this.http = new HttpTransport(gatewayUrl, accessToken, options.timeoutMs ?? 30_000, options.retryPolicy ?? gatewayRetryPolicy);
    this.admin = new GatewayAdmin(this.http);
  }

  public producer(): GatewayProducer { return new GatewayProducer(this.http); }
  public consumer(groupId: string, topics: readonly string[], options: { autoOffsetReset?: AutoOffsetReset } = {}): Promise<GatewayConsumer> {
    return GatewayConsumer.open(this.http, groupId, topics, options.autoOffsetReset ?? "earliest");
  }
}

export interface TopicSettings { partition_count?: number; replication_factor?: number; min_in_sync_replicas?: number; unclean_leader_election?: boolean; segment_max_bytes?: number; }
export type MutableTopicSettings = Omit<TopicSettings, "partition_count" | "replication_factor">;
export interface ReadRecordsOptions { offset?: number; maxRecords?: number; maxWaitMs?: number; }
export type AutoOffsetReset = "earliest" | "latest";

interface StoredRecord { topic: string; partition: number; offset: number; timestamp: number; key: string | null; value: string; encoding: "text" | "base64"; }
function withoutUnset(values: JsonObject): JsonObject { return Object.fromEntries(Object.entries(values).filter(([, value]) => value !== undefined)); }
function isText(value: Uint8Array | undefined): boolean { return value === undefined || (() => { try { new TextDecoder("utf-8", { fatal: true }).decode(value); return true; } catch { return false; } })(); }
function recordToProduce(record: NewRecord): JsonObject {
  const key = record.key === undefined ? undefined : asBytes(record.key);
  const value = asBytes(record.value);
  const text = isText(key) && isText(value);
  const encode = (content: Uint8Array) => text ? new TextDecoder().decode(content) : Buffer.from(content).toString("base64");
  return withoutUnset({ key: key === undefined ? null : encode(key), value: encode(value), encoding: text ? "text" : "base64", partition: record.partition });
}
function storedRecord(view: StoredRecord): Record {
  const decode = (value: string): Uint8Array => view.encoding === "base64" ? new Uint8Array(Buffer.from(value, "base64")) : asBytes(value);
  return { topic: view.topic, partition: view.partition, offset: view.offset, timestampMs: view.timestamp, key: view.key === null ? undefined : decode(view.key), value: decode(view.value) };
}
