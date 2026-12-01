import { EventStreamError } from "../errors.js";
import { asBytes, type BytesOrText, type NewRecord, type Record, type RecordMetadata } from "../records.js";
import { RetryPolicy, delay } from "../retry.js";
import { BrokerConnection } from "./wire.js";

export type TopicPartition = readonly [topic: string, partition: number];
export interface ConnectionSettings { connectTimeoutMs?: number; requestTimeoutMs?: number; maxFrameBytes?: number; metadataMaxAgeMs?: number; retryPolicy?: RetryPolicy; }
export interface ConsumerSettings { autoOffsetReset?: "earliest" | "latest"; fetchMaxRecords?: number; fetchMaxBytes?: number; fetchMaxWaitMs?: number; }

const defaults = { connectTimeoutMs: 3_000, requestTimeoutMs: 10_000, maxFrameBytes: 16 * 1024 * 1024, metadataMaxAgeMs: 30_000 };

export class NativeClient {
  public readonly admin: NativeAdmin;
  private readonly cluster: ClusterClient;

  public constructor(bootstrapServers: string | readonly string[], settings: ConnectionSettings = {}) {
    this.cluster = new ClusterClient(bootstrapServers, settings);
    this.admin = new NativeAdmin(this.cluster);
  }
  public producer(options: { acks?: "all" | "leader"; replicationTimeoutMs?: number } = {}): NativeProducer { return new NativeProducer(this.cluster, options); }
  public consumer(groupId: string, topics: readonly string[], settings: ConsumerSettings = {}): NativeConsumer { return new NativeConsumer(this.cluster, groupId, topics, settings); }
  public close(): void { this.cluster.close(); }
}

export class NativeAdmin {
  public constructor(private readonly cluster: ClusterClient) {}
  public createTopic(name: string, settings: Json = {}): Promise<void> { return this.cluster.askController({ CreateTopic: { topic: name, settings } }).then(() => undefined); }
  public alterTopic(name: string, settings: Json): Promise<void> { return this.cluster.askController({ AlterTopic: { topic: name, settings } }).then(() => undefined); }
  public async listTopics(): Promise<string[]> { return Object.keys(((await this.cluster.describe()).cluster as Json).topics as Json).sort(); }
  public async describeTopic(name: string): Promise<Json> { const topics = (((await this.cluster.describe()).cluster as Json).topics as Json); if (!(name in topics)) throw new EventStreamError("UnknownTopicOrPartition", `Topic '${name}' does not exist`); return topics[name] as Json; }
  public describeCluster(): Promise<Json> { return this.cluster.describe() as Promise<Json>; }
  public async consumerGroups(): Promise<Json[]> { return (await this.cluster.askController("DescribeGroups") as { Groups: Json[] }).Groups; }
}

export class NativeProducer {
  private rotation = 0;
  private readonly acknowledgement: string;
  private readonly replicationTimeoutMs: number;
  public constructor(private readonly cluster: ClusterClient, options: { acks?: "all" | "leader"; replicationTimeoutMs?: number } = {}) {
    this.acknowledgement = options.acks === "leader" ? "Leader" : "AllInSyncReplicas";
    this.replicationTimeoutMs = options.replicationTimeoutMs ?? 5_000;
  }
  public async send(topic: string, value: BytesOrText, key?: BytesOrText, partition?: number): Promise<RecordMetadata> { return (await this.sendBatch(topic, [{ value, key, partition }]))[0]!; }
  public async sendBatch(topic: string, records: Iterable<NewRecord>): Promise<RecordMetadata[]> {
    const partitionCount = await this.cluster.partitionCount(topic);
    const routed = [...records].map((record, index) => ({ index, ...this.route(record, partitionCount) }));
    const result = new Map<number, RecordMetadata>();
    for (const [partition, recordsForPartition] of groupBy(routed, (entry) => entry.partition)) {
      const baseOffset = await this.store(topic, partition, recordsForPartition.map((entry) => entry.message));
      recordsForPartition.forEach((entry, index) => result.set(entry.index, { topic, partition, offset: baseOffset + index }));
    }
    return [...result.entries()].sort(([left], [right]) => left - right).map(([, metadata]) => metadata);
  }
  private route(record: NewRecord, partitionCount: number): { partition: number; message: Json } {
    const key = record.key === undefined ? undefined : asBytes(record.key);
    const partition = record.partition ?? (key ? stableKeyHash(key) % partitionCount : this.rotation++ % partitionCount);
    return { partition, message: { key: key ? [...key] : null, payload: [...asBytes(record.value)] } };
  }
  private async store(topic: string, partition: number, records: Json[]): Promise<number> {
    const answer = await this.cluster.askPartitionLeader([topic, partition], { Produce: { partition: topicPartitionMessage([topic, partition]), records, acknowledgement: this.acknowledgement, replication_timeout_ms: this.replicationTimeoutMs } }, "Produce", this.replicationTimeoutMs);
    return (answer as { base_offset: number }).base_offset;
  }
}

export class NativeConsumer {
  private readonly settings: Required<ConsumerSettings>;
  private readonly positions = new Map<string, number>();
  private assigned: TopicPartition[] = [];
  private generation?: number;
  private readonly memberId = `consumer-${randomId()}`;
  public constructor(private readonly cluster: ClusterClient, private readonly groupId: string, private readonly topics: readonly string[], settings: ConsumerSettings = {}) {
    this.settings = { autoOffsetReset: settings.autoOffsetReset ?? "earliest", fetchMaxRecords: settings.fetchMaxRecords ?? 500, fetchMaxBytes: settings.fetchMaxBytes ?? 1024 * 1024, fetchMaxWaitMs: settings.fetchMaxWaitMs ?? 500 };
  }
  public async assignedPartitions(): Promise<readonly TopicPartition[]> { await this.ensureMembership(); return this.assigned; }
  public async poll(): Promise<Record[]> {
    await this.ensureMembership();
    await this.resolvePositions();
    const records: Record[] = [];
    for (const partition of this.assigned) {
      const fetched = await this.fetch(partition, records.length ? 0 : this.settings.fetchMaxWaitMs);
      if (fetched.length) {
        this.positions.set(partitionKey(partition), fetched[fetched.length - 1]!.offset + 1);
        records.push(...fetched);
      }
    }
    return records;
  }
  public async commit(): Promise<void> {
    await this.ensureMembership();
    const offsets = this.assigned.flatMap((partition) => {
      const offset = this.positions.get(partitionKey(partition));
      return offset === undefined ? [] : [{ partition: topicPartitionMessage(partition), offset }];
    });
    if (!offsets.length) return;
    await this.cluster.askController({ CommitOffsets: { group_id: this.groupId, committed_by: { member_id: this.memberId, generation: this.generation }, offsets } });
  }
  public async close(): Promise<void> {
    if (this.generation !== undefined) {
      try { await this.cluster.askController({ LeaveGroup: { group_id: this.groupId, member_id: this.memberId } }); } finally { this.cluster.close(); }
    } else this.cluster.close();
  }
  public async *records(): AsyncIterable<Record> { while (true) { const records = await this.poll(); if (!records.length) await delay(this.settings.fetchMaxWaitMs); else yield* records; } }

  private async ensureMembership(): Promise<void> {
    const request = this.generation === undefined
      ? { JoinGroup: { member: { group_id: this.groupId, member_id: this.memberId }, topics: this.topics, session_timeout_ms: 10_000 } }
      : { GroupHeartbeat: { group_id: this.groupId, member_id: this.memberId } };
    try {
      const answer = await this.cluster.askController(request) as { GroupMembership: { generation: number; assigned_partitions: Array<{ topic: string; partition_id: number }> } };
      this.adopt(answer.GroupMembership);
    } catch (error) {
      if (!(error instanceof EventStreamError) || error.code !== "UnknownGroupMember") throw error;
      const answer = await this.cluster.askController({ JoinGroup: { member: { group_id: this.groupId, member_id: this.memberId }, topics: this.topics, session_timeout_ms: 10_000 } }) as { GroupMembership: { generation: number; assigned_partitions: Array<{ topic: string; partition_id: number }> } };
      this.adopt(answer.GroupMembership);
    }
  }

  private adopt(membership: { generation: number; assigned_partitions: Array<{ topic: string; partition_id: number }> }): void {
    if (membership.generation === this.generation) return;
    this.generation = membership.generation;
    this.assigned = membership.assigned_partitions.map((partition) => [partition.topic, partition.partition_id]);
    const current = new Set(this.assigned.map(partitionKey));
    for (const key of this.positions.keys()) if (!current.has(key)) this.positions.delete(key);
  }

  private async resolvePositions(): Promise<void> {
    const missing = this.assigned.filter((partition) => !this.positions.has(partitionKey(partition)));
    if (!missing.length) return;
    const answer = await this.cluster.askController({ FetchCommittedOffsets: { group_id: this.groupId, partitions: missing.map(topicPartitionMessage) } }) as { CommittedOffsets: Array<{ partition: { topic: string; partition_id: number }; offset: number }> };
    const committed = new Map(answer.CommittedOffsets.map((entry) => [partitionKey([entry.partition.topic, entry.partition.partition_id]), entry.offset]));
    for (const partition of missing) this.positions.set(partitionKey(partition), committed.get(partitionKey(partition)) ?? await this.resetOffset(partition));
  }

  private async resetOffset(partition: TopicPartition): Promise<number> {
    const answer = await this.cluster.askPartitionLeader(partition, { ListOffsets: { partition: topicPartitionMessage(partition) } }, "ListOffsets") as { earliest: number; latest: number };
    return answer[this.settings.autoOffsetReset];
  }

  private async fetch(partition: TopicPartition, maxWaitMs: number): Promise<Record[]> {
    const offset = this.positions.get(partitionKey(partition))!;
    const answer = await this.cluster.askPartitionLeader(partition, { Fetch: { partition: topicPartitionMessage(partition), offset, max_records: this.settings.fetchMaxRecords, max_bytes: this.settings.fetchMaxBytes, max_wait_ms: maxWaitMs } }, "Fetch", maxWaitMs) as { records: Array<{ offset: number; timestamp: number; key: number[] | null; payload: number[] }> };
    return answer.records.map((record) => ({ topic: partition[0], partition: partition[1], offset: record.offset, timestampMs: record.timestamp, key: record.key === null ? undefined : new Uint8Array(record.key), value: new Uint8Array(record.payload) }));
  }
}

class ClusterClient {
  private readonly bootstrapServers: string[];
  private readonly settings: Required<Omit<ConnectionSettings, "retryPolicy">> & { retryPolicy: RetryPolicy };
  private readonly connections = new Map<string, BrokerConnection>();
  private cluster?: Json;
  private fetchedAt = 0;
  public constructor(bootstrapServers: string | readonly string[], settings: ConnectionSettings) {
    this.bootstrapServers = (typeof bootstrapServers === "string" ? bootstrapServers.split(",") : [...bootstrapServers]).map((server) => server.trim()).filter(Boolean);
    this.settings = { ...defaults, retryPolicy: settings.retryPolicy ?? new RetryPolicy(), ...settings };
  }
  public async describe(): Promise<{ cluster: Json; controller_id: number }> { const answer = await this.askAnyBroker("Metadata", "Metadata") as { cluster: Json; controller_id: number }; this.cluster = answer.cluster; this.fetchedAt = Date.now(); return answer; }
  public async partitionCount(topic: string): Promise<number> { const cluster = await this.clusterState(); const topics = cluster.topics as Json; const view = topics[topic] as Json | undefined; if (!view) throw new EventStreamError("UnknownTopicOrPartition", `Topic '${topic}' does not exist`, { isRetriable: true }); return ((view.configuration as Json).partition_count as number); }
  public async askController(request: unknown): Promise<unknown> { return this.retry(() => this.askAnyBroker({ Controller: { request, forwarded_by: null } }, "Controller")); }
  public async askPartitionLeader(partition: TopicPartition, payload: unknown, kind: string, waitMs = 0): Promise<unknown> { return this.retry(async () => this.connectionTo(await this.leaderAddress(partition)).ask(payload, kind, waitMs)); }
  public close(): void { for (const connection of this.connections.values()) connection.close(); this.connections.clear(); }
  private async clusterState(): Promise<Json> { if (this.cluster && Date.now() - this.fetchedAt < this.settings.metadataMaxAgeMs) return this.cluster; return (await this.describe()).cluster; }
  private async retry<T>(attempt: () => Promise<T>): Promise<T> { return this.settings.retryPolicy.run(attempt, async () => { try { await this.describe(); } catch { /* next retry uses bootstrap */ } }); }
  private async askAnyBroker(payload: unknown, kind: string): Promise<unknown> { let failure: unknown = EventStreamError.unreachable("No broker is configured to connect to"); for (const address of await this.brokersToTry()) { try { return await this.connectionTo(address).ask(payload, kind); } catch (error) { if (!(error instanceof EventStreamError) || !error.isRetriable) throw error; failure = error; } } throw failure; }
  private async brokersToTry(): Promise<string[]> { const known = this.cluster ? Object.values(this.cluster.brokers as Json).filter((broker) => (broker as Json).is_alive).map((broker) => (broker as Json).address as string) : []; return [...new Set([...known, ...this.bootstrapServers])]; }
  private async leaderAddress([topic, partition]: TopicPartition): Promise<string> { const cluster = await this.clusterState(); const topicView = (cluster.topics as Json)[topic] as Json | undefined; const partitionView = (topicView?.partitions as Json[] | undefined)?.[partition] as Json | undefined; const leader = partitionView?.leader as number | undefined; const broker = leader === undefined ? undefined : (cluster.brokers as Json)[String(leader)] as Json | undefined; if (!broker) throw new EventStreamError("NotLeaderForPartition", `Partition ${topic}-${partition} currently has no leader`, { isRetriable: true }); return broker.address as string; }
  private connectionTo(address: string): BrokerConnection { let connection = this.connections.get(address); if (!connection) { connection = new BrokerConnection(address, this.settings.connectTimeoutMs, this.settings.requestTimeoutMs, this.settings.maxFrameBytes); this.connections.set(address, connection); } return connection; }
}

type Json = { [key: string]: unknown };
function topicPartitionMessage([topic, partition]: TopicPartition): Json { return { topic, partition_id: partition }; }
function partitionKey([topic, partition]: TopicPartition): string { return `${topic}\u0000${partition}`; }
function groupBy<T, K>(values: T[], key: (value: T) => K): Map<K, T[]> { const grouped = new Map<K, T[]>(); for (const value of values) { const group = grouped.get(key(value)) ?? []; group.push(value); grouped.set(key(value), group); } return grouped; }
export function stableKeyHash(key: Uint8Array): number { let hash = 0x811c9dc5; for (const byte of key) hash = Math.imul(hash ^ byte, 0x01000193) >>> 0; return hash; }
function randomId(): string { return Math.random().toString(16).slice(2).padEnd(16, "0"); }
