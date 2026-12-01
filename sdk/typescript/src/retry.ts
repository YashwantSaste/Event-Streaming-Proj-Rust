import { EventStreamError } from "./errors.js";

const UNKNOWN_TOPIC_ATTEMPTS = 4;

export interface RetryPolicyOptions {
  maxAttempts?: number;
  initialBackoffMs?: number;
  maxBackoffMs?: number;
}

export class RetryPolicy {
  public readonly maxAttempts: number;
  public readonly initialBackoffMs: number;
  public readonly maxBackoffMs: number;

  public constructor(options: RetryPolicyOptions = {}) {
    this.maxAttempts = options.maxAttempts ?? 10;
    this.initialBackoffMs = options.initialBackoffMs ?? 100;
    this.maxBackoffMs = options.maxBackoffMs ?? 2_000;
  }

  public backoffAfter(failedAttempts: number): number {
    return Math.min(this.initialBackoffMs * 2 ** (failedAttempts - 1), this.maxBackoffMs);
  }

  public async run<T>(attempt: () => Promise<T>, beforeRetry?: () => Promise<void> | void): Promise<T> {
    for (let failedAttempts = 0; ; ) {
      try {
        return await attempt();
      } catch (error) {
        if (!(error instanceof EventStreamError)) throw error;
        failedAttempts += 1;
        const limit = error.code === "UnknownTopicOrPartition"
          ? Math.min(this.maxAttempts, UNKNOWN_TOPIC_ATTEMPTS)
          : this.maxAttempts;
        if (!error.isRetriable || failedAttempts >= limit) throw error;
        await delay(this.backoffAfter(failedAttempts));
        await beforeRetry?.();
      }
    }
  }
}

export function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
