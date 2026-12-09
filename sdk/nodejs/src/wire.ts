import { isRecord } from "./errors.js";
import type { BinaryInput, Header, HeaderInput, Message, PublishMessage } from "./types.js";

/** Wire shape of one stored message. */
export interface WireMessage {
  topic?: string;
  partition: number;
  offset: number;
  timestamp: string;
  msg_id?: string;
  key?: string;
  key_base64?: string;
  value?: string;
  value_base64?: string;
  headers?: Header[];
  attempts?: number;
}

/** Wire shape of one message to publish. */
export interface WirePublishMessage {
  partition?: number;
  msg_id?: string;
  key?: string;
  key_base64?: string;
  value?: string;
  value_base64?: string;
  headers?: Header[];
  timestamp?: string;
}

const utf8Decoder = new TextDecoder("utf-8", { fatal: true });
const utf8Encoder = new TextEncoder();

/** Encodes a payload as text when it is valid UTF-8, base64 otherwise. */
export function encodeBinary(input: BinaryInput | undefined): {
  text?: string;
  base64?: string;
} {
  if (input === undefined) {
    return {};
  }
  if (typeof input === "string") {
    return { text: input };
  }
  try {
    return { text: utf8Decoder.decode(input) };
  } catch {
    return { base64: Buffer.from(input).toString("base64") };
  }
}

/** Decodes the text/base64 pair used by the API. */
export function decodeBinary(text?: string, base64?: string): Uint8Array | null {
  if (base64 !== undefined && base64 !== "") {
    return Buffer.from(base64, "base64");
  }
  if (text !== undefined && text !== "") {
    return utf8Encoder.encode(text);
  }
  return null;
}

/** Converts an object or list of headers into the wire list. */
export function normalizeHeaders(input: HeaderInput | undefined): Header[] | undefined {
  if (input === undefined) {
    return undefined;
  }
  if (Array.isArray(input)) {
    return input;
  }
  return Object.entries(input).map(([key, value]) => ({ key, value }));
}

/** Converts one publish message into its wire shape. */
export function encodePublishMessage(message: PublishMessage): WirePublishMessage {
  if (message.partition !== undefined && (!Number.isInteger(message.partition) || message.partition < 0)) {
    throw new Error("partition must be a non-negative integer");
  }
  const key = encodeBinary(message.key);
  const value = encodeBinary(message.value);
  const out: WirePublishMessage = {};
  if (message.partition !== undefined) {
    out.partition = message.partition;
  }
  if (message.msgId !== undefined) {
    out.msg_id = message.msgId;
  }
  if (key.text !== undefined) {
    out.key = key.text;
  }
  if (key.base64 !== undefined) {
    out.key_base64 = key.base64;
  }
  if (value.text !== undefined) {
    out.value = value.text;
  }
  if (value.base64 !== undefined) {
    out.value_base64 = value.base64;
  }
  const headers = normalizeHeaders(message.headers);
  if (headers !== undefined) {
    out.headers = headers;
  }
  if (message.timestamp !== undefined) {
    out.timestamp = message.timestamp.toISOString();
  }
  return out;
}

/** Converts one wire message into the public Message shape. */
export function decodeMessage(wire: WireMessage): Message {
  const message: Message = {
    topic: wire.topic ?? "",
    partition: wire.partition,
    offset: wire.offset,
    timestamp: parseTimestamp(wire.timestamp),
    key: decodeBinary(wire.key, wire.key_base64),
    value: decodeBinary(wire.value, wire.value_base64),
    headers: wire.headers ?? [],
    attempts: wire.attempts ?? 0,
  };
  if (wire.msg_id !== undefined && wire.msg_id !== "") {
    message.msg_id = wire.msg_id;
  }
  return message;
}

/** Parses a persisted timestamp defensively. */
export function parseTimestamp(value: string): Date {
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? new Date(0) : date;
}

/** Validates a header list coming from JSON. */
function readHeaders(value: unknown): Header[] {
  if (!Array.isArray(value)) {
    return [];
  }
  const out: Header[] = [];
  for (const item of value) {
    if (!isRecord(item)) {
      continue;
    }
    if (typeof item.key !== "string" || typeof item.value !== "string") {
      continue;
    }
    out.push({ key: item.key, value: item.value });
  }
  return out;
}

/** Reads the list of messages from a loosely typed JSON body. */
export function readMessages(value: unknown): WireMessage[] {
  if (!isRecord(value) || !Array.isArray(value.messages)) {
    return [];
  }
  const out: WireMessage[] = [];
  for (const item of value.messages) {
    if (!isRecord(item)) {
      continue;
    }
    const wire: WireMessage = {
      partition: typeof item.partition === "number" ? item.partition : 0,
      offset: typeof item.offset === "number" ? item.offset : 0,
      timestamp: typeof item.timestamp === "string" ? item.timestamp : "",
      headers: readHeaders(item.headers),
    };
    if (typeof item.topic === "string") {
      wire.topic = item.topic;
    }
    if (typeof item.msg_id === "string") {
      wire.msg_id = item.msg_id;
    }
    if (typeof item.key === "string") {
      wire.key = item.key;
    }
    if (typeof item.key_base64 === "string") {
      wire.key_base64 = item.key_base64;
    }
    if (typeof item.value === "string") {
      wire.value = item.value;
    }
    if (typeof item.value_base64 === "string") {
      wire.value_base64 = item.value_base64;
    }
    if (typeof item.attempts === "number") {
      wire.attempts = item.attempts;
    }
    out.push(wire);
  }
  return out;
}
