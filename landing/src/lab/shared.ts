export const TOPIC = "pedidos";
export const PARTITIONS = 3;

/** FNV-1a 32 bits, igual ao usado em internal/broker/topic.go para escolher a partição. */
export function fnv1a32(input: string): number {
  const bytes = new TextEncoder().encode(input);
  let hash = 0x811c9dc5;
  for (const byte of bytes) {
    hash ^= byte;
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash >>> 0;
}

export function partitionForKey(key: string, partitions = PARTITIONS): number {
  return fnv1a32(key) % partitions;
}

export function hex32(value: number): string {
  return "0x" + value.toString(16).padStart(8, "0");
}

export type LogEntry = {
  id: number;
  partition: number;
  offset: number;
  key: string;
  msgId?: string;
  value: string;
};

export function formatSeconds(ms: number): string {
  const s = Math.max(0, ms) / 1000;
  return s.toFixed(1).replace(".", ",") + " s";
}
