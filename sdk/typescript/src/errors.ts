export const RETRIABLE_BROKER_CODES = new Set([
  "UnknownTopicOrPartition",
  "NotLeaderForPartition",
  "NotController",
  "BrokerNotReady",
  "NotEnoughInSyncReplicas",
  "FencedLeaderEpoch",
  "RequestTimedOut",
]);

export class EventStreamError extends Error {
  public readonly code: string;
  public readonly isRetriable: boolean;
  public readonly httpStatus?: number;

  public constructor(
    code: string,
    message: string,
    options: { isRetriable?: boolean; httpStatus?: number } = {},
  ) {
    super(`${code}: ${message}`);
    this.name = "EventStreamError";
    this.code = code;
    this.isRetriable = options.isRetriable ?? false;
    this.httpStatus = options.httpStatus;
  }

  public static unreachable(message: string): EventStreamError {
    return new EventStreamError("Unreachable", message, { isRetriable: true });
  }

  public static unexpectedResponse(response: unknown): EventStreamError {
    return new EventStreamError("UnexpectedResponse", `Unexpected response: ${JSON.stringify(response)}`);
  }
}
