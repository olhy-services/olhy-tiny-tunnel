import { hash, type Painter, type Scene } from "./engine";
import { ENVELOPE, ENVELOPE_COLORS, TATU_BALL, TATU_COLORS, TATU_WALK } from "./sprites";

const LIT = "#ffcf4a";
const UNLIT = "#8a5a2e";
const SOIL = "#a8562a";
const SOIL_DOT = "#96491f";
const TUNNEL = "#2c150a";
const LABEL = "#c98a55";

function soilTexture(p: Painter, top: number, bottom: number) {
  for (let y = top; y < bottom; y += 1) {
    for (let x = y % 2; x < p.cols; x += 3) if (hash(x * 0.71 + y * 7.3) > 0.8) p.rect(x, y, 2, 1, SOIL_DOT);
  }
}

/** The hero scene: three partitions dug as tunnels, with the tatu. */
export const partitionTunnels: Scene = (p) => {
  const grass = 8;
  const lanes = [
    { top: 11, h: 13, speed: 0.012, gap: 34 },
    { top: 27, h: 8, speed: 0.016, gap: 26 },
    { top: 38, h: 8, speed: 0.009, gap: 40 },
  ];
  const entry = 12;
  const sink = p.cols - 16;
  return (t) => {
    const now = p.still ? 5200 : t;
    // Grass edge on top of the soil.
    p.rect(0, grass, p.cols, p.rows - grass, SOIL);
    soilTexture(p, grass + 1, p.rows);
    for (let x = 0; x < p.cols; x += 1) {
      p.put(x, grass, "#1f7a45");
      const sway = p.still ? 0 : Math.round(Math.sin(now / 700 + x / 5));
      if (hash(x * 1.3) > 0.55) p.put(x + (hash(x) > 0.5 ? sway : 0), grass - 1, "#2f9e57");
      if (hash(x * 2.7) > 0.8) p.put(x, grass - 2, "#2f9e57");
      if (hash(x * 4.9) > 0.97) p.put(x, grass - 3, "#ffcf4a");
    }
    // Shaft from the surface into every lane.
    const lastLane = lanes[lanes.length - 1];
    p.rect(entry - 3, grass, 6, lastLane.top + lastLane.h - grass, TUNNEL);
    lanes.forEach((lane, i) => {
      p.rect(entry, lane.top, sink - entry + 10, lane.h, TUNNEL);
      p.rect(entry, lane.top + lane.h, sink - entry + 10, 1, "#7c3b19");
      p.text(`p${i}`, entry + 4, lane.top + 1, LABEL);
    });
    // Consumers at the end of each lane: a screen that lights on every ack.
    lanes.forEach((lane, i) => {
      const travel = sink - entry - 8;
      const elapsed = now + i * 900;
      const acked = Math.floor(elapsed / (lane.gap / lane.speed));
      const flash = (elapsed % (lane.gap / lane.speed)) < 260;
      const y = lane.top + lane.h - 7;
      p.rect(sink, y, 9, 7, "#fff3df");
      p.rect(sink + 1, y + 1, 7, 4, flash ? LIT : UNLIT);
      const label = String(acked % 1000);
      p.text(label, sink - 3 - label.length * 4, lane.top + 1, LABEL);
      // Messages walk from the shaft to the consumer, spaced by the lane gap.
      if (i === 0) {
        // Pushes three messages to the consumer, then curls up and rolls back.
        const u = (now % 12000) / 12000;
        const end = sink - 28;
        const floor = lane.top + lane.h;
        if (u >= 0.78) {
          const back = (u - 0.78) / 0.22;
          p.sprite(TATU_BALL[Math.floor(now / 110) % 2], end + 14 - (end + 14 - entry) * back, floor - 10, TATU_COLORS);
          return;
        }
        const x = entry + 2 + (u / 0.78) * (end - entry - 2);
        const frame = p.still ? 0 : Math.floor(now / 160) % 2;
        for (let k = 0; k < 3; k += 1) {
          const ex = x + 27 + k * 9;
          if (ex < sink - 7) p.sprite(ENVELOPE, ex, floor - 6, ENVELOPE_COLORS);
        }
        p.sprite(TATU_WALK[frame], x, floor - 11, TATU_COLORS);
        return;
      }
      const offset = (elapsed / (lane.gap / lane.speed)) % 1;
      for (let k = 0; ; k += 1) {
        const ex = entry + 14 + (offset + k) * lane.gap;
        if (ex > sink - 20) break;
        p.sprite(ENVELOPE, ex, lane.top + lane.h - 6, ENVELOPE_COLORS);
      }
    });
  };
};

/** Footer: the tatu strolls along the edge and rolls back home. */
export const footerStroll: Scene = (p) => (t) => {
  const ground = p.rows - 1;
  p.rect(0, ground, p.cols, 1, "#a8562a");
  const lap = 26000;
  const u = p.still ? 0.3 : (t % lap) / lap;
  if (u < 0.7) {
    const x = -26 + (p.cols + 30) * (u / 0.7);
    p.sprite(TATU_WALK[Math.floor(t / 170) % 2], x, ground - 11, TATU_COLORS);
  } else {
    const x = p.cols + 4 - (p.cols + 20) * ((u - 0.7) / 0.3);
    p.sprite(TATU_BALL[Math.floor(t / 110) % 2], x, ground - 10, TATU_COLORS);
  }
};
