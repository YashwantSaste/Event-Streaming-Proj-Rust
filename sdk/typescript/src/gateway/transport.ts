import { EventStreamError } from "../errors.js";
import { RetryPolicy } from "../retry.js";

export const API_PREFIX = "/api/v1";

export class HttpTransport {
  public constructor(
    private readonly gatewayUrl: string,
    private readonly accessToken: string,
    private readonly timeoutMs: number,
    private readonly retryPolicy: RetryPolicy,
  ) {}

  public async call<T>(method: string, apiPath: string, body?: unknown, query?: Record<string, unknown>): Promise<T> {
    const text = await this.callForText(method, `${API_PREFIX}${apiPath}`, body, query);
    return (text ? JSON.parse(text) : undefined) as T;
  }

  public async callForText(method: string, path: string, body?: unknown, query?: Record<string, unknown>): Promise<string> {
    const url = new URL(path, this.gatewayUrl);
    for (const [name, value] of Object.entries(query ?? {})) {
      if (value !== undefined && value !== null) url.searchParams.set(name, String(value));
    }
    return this.retryPolicy.run(() => this.callOnce(method, url, body));
  }

  private async callOnce(method: string, url: URL, body?: unknown): Promise<string> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      const response = await fetch(url, {
        method,
        headers: {
          Authorization: `Bearer ${this.accessToken}`,
          Accept: "application/json",
          ...(body === undefined ? {} : { "Content-Type": "application/json" }),
        },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: controller.signal,
      });
      const answer = await response.text();
      if (!response.ok) throw HttpTransport.errorOf(response.status, answer);
      return answer;
    } catch (error) {
      if (error instanceof EventStreamError) throw error;
      throw EventStreamError.unreachable(`Cannot reach the gateway at ${url}: ${String(error)}`);
    } finally {
      clearTimeout(timer);
    }
  }

  private static errorOf(httpStatus: number, answer: string): EventStreamError {
    try {
      const described = JSON.parse(answer).error as { code: string; message: string };
      return new EventStreamError(described.code, described.message, {
        isRetriable: httpStatus === 503,
        httpStatus,
      });
    } catch {
      return new EventStreamError("HttpError", `The gateway answered ${httpStatus}: ${answer}`, { httpStatus });
    }
  }
}

export function pathSegment(value: unknown): string {
  return encodeURIComponent(String(value));
}
