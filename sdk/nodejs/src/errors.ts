/** An error returned by the broker or by the transport. */
export class TinyTunnelError extends Error {
  /** HTTP status. Zero when the failure happened before a response arrived. */
  readonly status: number;
  /** Machine-readable API code, empty for transport failures. */
  readonly code: string;

  constructor(
    message: string,
    options: { status?: number; code?: string; cause?: unknown } = {},
  ) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.name = "TinyTunnelError";
    this.status = options.status ?? 0;
    this.code = options.code ?? "";
  }
}

/** True when value is a plain object. */
export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

/** True when err is an API error with the given code. */
export function isCode(err: unknown, code: string): boolean {
  return err instanceof TinyTunnelError && err.code === code;
}

/** True when err is a 404 from the broker. */
export function isNotFound(err: unknown): boolean {
  return err instanceof TinyTunnelError && err.status === 404;
}

/** True when err is an abort. */
export function isAbortError(err: unknown): boolean {
  return isRecord(err) && err.name === "AbortError";
}

/** True when err is an abort caused by AbortSignal.timeout(). */
export function isTimeoutError(err: unknown): boolean {
  return isRecord(err) && err.name === "TimeoutError";
}

/** Normalises an unknown thrown value into an Error. */
export function toError(value: unknown): Error {
  if (value instanceof Error) {
    return value;
  }
  return new Error(typeof value === "string" ? value : "unknown error");
}

/** Reads the broker's {"error":{"code","message"}} envelope. */
export function parseErrorEnvelope(raw: string): { code: string; message: string } | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return null;
  }
  if (!isRecord(parsed) || !isRecord(parsed.error)) {
    return null;
  }
  const code = typeof parsed.error.code === "string" ? parsed.error.code : "";
  const message = typeof parsed.error.message === "string" ? parsed.error.message : "";
  if (code === "" && message === "") {
    return null;
  }
  return { code, message };
}
