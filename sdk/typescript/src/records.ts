export type BytesOrText = Uint8Array | string;

export function asBytes(content: BytesOrText): Uint8Array {
  return typeof content === "string" ? new TextEncoder().encode(content) : content;
}

export interface NewRecord {
  value: BytesOrText;
  key?: BytesOrText;
  partition?: number;
}

export interface RecordMetadata {
  topic: string;
  partition: number;
  offset: number;
}

export interface Record {
  topic: string;
  partition: number;
  offset: number;
  timestampMs: number;
  key?: Uint8Array;
  value: Uint8Array;
}

export function recordText(record: Record): string {
  return new TextDecoder().decode(record.value);
}
