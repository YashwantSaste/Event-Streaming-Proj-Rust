import net from "node:net";
import { EventStreamError, RETRIABLE_BROKER_CODES } from "../errors.js";

const MAGIC = Buffer.from("ESP");
const SCHEMA_VERSION = 2;
const PROTOCOL = Buffer.from("json");

export class BrokerConnection {
  private socket?: net.Socket;
  private nextCorrelationId = 0;
  private pending = Promise.resolve();
  private received = Buffer.alloc(0);
  private readonly frames: Buffer[] = [];
  private waiter?: () => void;

  public constructor(
    private readonly address: string,
    private readonly connectTimeoutMs: number,
    private readonly requestTimeoutMs: number,
    private readonly maxFrameBytes: number,
  ) {}

  public ask(payload: unknown, answerKind: string, brokerWaitMs = 0): Promise<unknown> {
    const result = this.pending.then(() => this.exchange(payload, brokerWaitMs));
    this.pending = result.then(() => undefined, () => undefined);
    return result.then((answer) => {
      if (isObject(answer) && "Error" in answer) {
        const error = answer.Error as { code: string; message: string };
        throw new EventStreamError(error.code, error.message, { isRetriable: RETRIABLE_BROKER_CODES.has(error.code) });
      }
      if (isObject(answer) && answerKind in answer) return answer[answerKind];
      throw EventStreamError.unexpectedResponse(answer);
    });
  }

  public close(): void { this.dropSocket(); }

  private async exchange(payload: unknown, brokerWaitMs: number): Promise<unknown> {
    try {
      const socket = await this.connectedSocket();
      const correlationId = (this.nextCorrelationId = (this.nextCorrelationId + 1) >>> 0);
      const document = Buffer.from(JSON.stringify({ correlation_id: correlationId, payload }));
      socket.write(Buffer.concat([u32(document.length), document]));
      const answer = JSON.parse((await this.nextFrame(this.requestTimeoutMs + brokerWaitMs)).toString("utf8")) as { correlation_id: number; payload: unknown };
      if (answer.correlation_id !== correlationId) throw new Error("the answer belongs to another request");
      return answer.payload;
    } catch (error) {
      if (error instanceof EventStreamError) throw error;
      this.dropSocket();
      throw EventStreamError.unreachable(`Lost the connection to broker ${this.address}: ${String(error)}`);
    }
  }

  private async connectedSocket(): Promise<net.Socket> {
    if (this.socket) return this.socket;
    const [host, portText] = splitAddress(this.address);
    const socket = new net.Socket();
    socket.setNoDelay(true);
    socket.on("data", (chunk: Buffer) => this.receive(chunk));
    socket.on("close", () => this.dropSocket());
    await withTimeout(new Promise<void>((resolve, reject) => {
      socket.once("error", reject);
      socket.connect(Number(portText), host, () => { socket.off("error", reject); resolve(); });
    }), this.connectTimeoutMs);
    this.socket = socket;
    socket.write(Buffer.concat([MAGIC, Buffer.from([SCHEMA_VERSION, PROTOCOL.length]), PROTOCOL]));
    const verdict = (await this.readExactly(1, this.requestTimeoutMs))[0];
    if (verdict === 0) return socket;
    this.dropSocket();
    if (verdict === 2) throw new EventStreamError("IncompatibleSchema", `Broker ${this.address} uses another message schema`);
    throw new EventStreamError("ProtocolNotAccepted", `Broker ${this.address} does not accept the json wire protocol`);
  }

  private receive(chunk: Buffer): void {
    this.received = Buffer.concat([this.received, chunk]);
    this.waiter?.();
  }

  private async nextFrame(timeoutMs: number): Promise<Buffer> {
    const length = (await this.readExactly(4, timeoutMs)).readUInt32BE(0);
    if (length > this.maxFrameBytes) throw new Error(`an answer of ${length} bytes exceeds the frame limit`);
    return this.readExactly(length, timeoutMs);
  }

  private async readExactly(count: number, timeoutMs: number): Promise<Buffer> {
    while (this.received.length < count) {
      await withTimeout(new Promise<void>((resolve) => { this.waiter = resolve; }), timeoutMs);
      this.waiter = undefined;
    }
    const value = this.received.subarray(0, count);
    this.received = this.received.subarray(count);
    return value;
  }

  private dropSocket(): void {
    this.socket?.destroy();
    this.socket = undefined;
    this.received = Buffer.alloc(0);
    this.waiter?.();
    this.waiter = undefined;
  }
}

function u32(value: number): Buffer { const buffer = Buffer.allocUnsafe(4); buffer.writeUInt32BE(value); return buffer; }
function splitAddress(address: string): [string, string] { const pivot = address.lastIndexOf(":"); if (pivot < 1) throw new Error(`Invalid broker address '${address}'`); return [address.slice(0, pivot), address.slice(pivot + 1)]; }
function isObject(value: unknown): value is Record<string, unknown> { return typeof value === "object" && value !== null; }
function withTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T> { return Promise.race([promise, new Promise<T>((_, reject) => setTimeout(() => reject(new Error("request timed out")), timeoutMs))]); }
