import { hash, type Painter, type Scene } from "./engine";
import { ENVELOPE, ENVELOPE_COLORS, ENVELOPE_LIT, TATU_BALL, TATU_COLORS, TATU_WALK } from "./sprites";

// The page is a dig: the hero is the surface at night, every section is one
// layer deeper, and the last one climbs back out at sunrise. Backdrops stay
// close to the page background so text always wins.

const ACCENT = "#74D3AE";
const ACCENT_DIM = "#2A5C4B";
const SOIL = "#15120F";
const SOIL_DOT = "#1B1713";
const TUNNEL = "#090807";

function stars(p: Painter, t: number, maxY: number, density = 0.004) {
  const tick = p.still ? 0 : Math.floor(t / 420);
  const count = Math.floor(p.cols * p.rows * density);
  for (let i = 0; i < count; i += 1) {
    const x = Math.floor(hash(i * 1.7 + 3) * p.cols);
    const y = Math.floor(hash(i * 2.9 + 5) * p.rows);
    if (y > p.rows * maxY || !p.free(x, y)) continue;
    if (hash(i * 5.3) > 0.7 && (tick + i) % 7 === 0) continue;
    p.put(x, y, hash(i * 4.1) > 0.86 ? "#3C6B5C" : "#1E2822");
  }
}

function soilTexture(p: Painter, top: number, bottom: number, seed: number) {
  for (let y = top; y < bottom; y += 1) {
    for (let x = (y + seed) % 3; x < p.cols; x += 3) {
      if (hash(x * 0.91 + y * 1.37 + seed) > 0.82) p.put(x, y, SOIL_DOT);
    }
  }
}

type Walls = { left: number[]; right: number[] };

/**
 * Earth walls on both sides of a section, in the page margins. Width is the same
 * at the top and bottom edge of every section so the layers line up, and it
 * wanders in between.
 */
function walls(p: Painter, color: string, dot: string, seed: number): Walls {
  const margin = Math.max(0, Math.floor((p.cols * 4 - 1160) / 2 / 4));
  const base = Math.max(3, Math.min(22, margin - 6));
  const left: number[] = [];
  const right: number[] = [];
  for (let y = 0; y < p.rows; y += 1) {
    const taper = Math.sin((Math.PI * y) / Math.max(1, p.rows - 1));
    const wl = base + Math.round(taper * (5 * Math.sin(y / 13 + seed) + 3 * Math.sin(y / 5 + seed * 2)));
    const wr = base + Math.round(taper * (5 * Math.sin(y / 11 + seed * 3) + 3 * Math.sin(y / 7 + seed)));
    left.push(Math.max(2, wl));
    right.push(Math.max(2, wr));
    p.rect(0, y, left[y], 1, color);
    p.rect(p.cols - right[y], y, right[y], 1, color);
    for (let x = (y * 7 + seed) % 3; x < left[y] - 1; x += 3) if (hash(x * 1.31 + y * 0.77 + seed) > 0.8) p.put(x, y, dot);
    for (let k = (y * 5 + seed) % 3; k < right[y] - 1; k += 3) if (hash(k * 1.73 + y * 0.59 + seed * 2) > 0.8) p.put(p.cols - 1 - k, y, dot);
    // A darker lip where the wall meets the open tunnel.
    p.put(left[y], y, "#0A0908");
    p.put(p.cols - right[y] - 1, y, "#0A0908");
  }
  return { left, right };
}

/** Calls draw at spaced points along both wall faces. */
function alongWalls(p: Painter, w: Walls, step: number, seed: number, draw: (x: number, y: number, side: 1 | -1, i: number) => void) {
  let i = 0;
  for (let y = 6 + Math.floor(hash(seed) * step); y < p.rows - 6; y += step + Math.floor(hash(y + seed) * step * 0.6)) {
    draw(w.left[y], y, 1, i);
    i += 1;
    const ry = Math.min(p.rows - 7, y + Math.floor(step / 2));
    draw(p.cols - w.right[ry] - 1, ry, -1, i);
    i += 1;
  }
}

/** Hero: the surface at night, with hills, a moon and a few burrow mounds. */
export const surfaceNight: Scene = (p) => {
  const moonX = p.cols - 26;
  return (t) => {
    stars(p, t, 0.62);
    // Moon: a crescent, the shadow disc offset up and to the left.
    for (let y = -7; y <= 7; y += 1) {
      for (let x = -7; x <= 7; x += 1) {
        const inMoon = x * x + y * y <= 49;
        const inShadow = (x + 4) * (x + 4) + (y + 2) * (y + 2) <= 42;
        if (!inMoon || inShadow) continue;
        if (p.free(moonX + x, 12 + y)) p.put(moonX + x, 12 + y, x * x + y * y > 36 ? "#8E9A91" : "#C6CFC8");
      }
    }
    const shift = p.still ? 0 : t / 900;
    for (let x = 0; x < p.cols; x += 1) {
      const far = Math.round(p.rows * 0.18 + 4 * Math.sin((x + shift) / 17) + 3 * Math.sin((x + shift) / 41));
      p.rect(x, p.rows - far, 1, far, "#101512");
      const near = Math.round(p.rows * 0.1 + 3 * Math.sin((x + shift * 2) / 11 + 1) + 2 * Math.sin(x / 29));
      p.rect(x, p.rows - near, 1, near, "#131A15");
    }
  };
};

/** Divider under the hero: three partitions dug as tunnels, with the tatu. */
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
    soilTexture(p, grass + 1, p.rows, 7);
    for (let x = 0; x < p.cols; x += 1) {
      p.put(x, grass, "#1F3A2B");
      const sway = p.still ? 0 : Math.round(Math.sin(now / 700 + x / 5));
      if (hash(x * 1.3) > 0.55) p.put(x + (hash(x) > 0.5 ? sway : 0), grass - 1, "#2B5A3F");
      if (hash(x * 2.7) > 0.8) p.put(x, grass - 2, "#2B5A3F");
      if (hash(x * 4.9) > 0.97) p.put(x, grass - 3, "#E3B341");
    }
    // Shaft from the surface into every lane.
    const lastLane = lanes[lanes.length - 1];
    p.rect(entry - 3, grass, 6, lastLane.top + lastLane.h - grass, TUNNEL);
    lanes.forEach((lane, i) => {
      p.rect(entry, lane.top, sink - entry + 10, lane.h, TUNNEL);
      p.rect(entry, lane.top + lane.h, sink - entry + 10, 1, "#201B15");
      p.text(`p${i}`, entry + 4, lane.top + 1, "#3A463D");
    });
    // Consumers at the end of each lane: a screen that lights on every ack.
    lanes.forEach((lane, i) => {
      const travel = sink - entry - 8;
      const elapsed = now + i * 900;
      const acked = Math.floor(elapsed / (lane.gap / lane.speed));
      const flash = (elapsed % (lane.gap / lane.speed)) < 260;
      const y = lane.top + lane.h - 7;
      p.rect(sink, y, 9, 7, "#1D241F");
      p.rect(sink + 1, y + 1, 7, 4, flash ? ACCENT : ACCENT_DIM);
      const label = String(acked % 1000);
      p.text(label, sink - 3 - label.length * 4, lane.top + 1, "#3A463D");
      // Messages walk from the shaft to the consumer, spaced by the lane gap.
      if (i === 0) {
        const lap = 9000;
        const u = (now % lap) / lap;
        const x = entry + 2 + u * (travel + 4);
        const frame = p.still ? 0 : Math.floor(now / 160) % 2;
        for (let k = 0; k < 3; k += 1) {
          const ex = x + 27 + k * 9;
          if (ex < sink - 20) p.sprite(ENVELOPE, ex, lane.top + lane.h - 6, ENVELOPE_COLORS);
        }
        p.sprite(TATU_WALK[frame], x, lane.top + lane.h - 11, TATU_COLORS);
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

/** Mascot panel: the tatu leaves the tunnel pushing three numbered messages. */
export const mascotDig: Scene = (p) => {
  const ground = p.rows - 10;
  const archX = 4;
  const slots = [0, 1, 2].map((i) => Math.round(p.cols * 0.56) + i * 12);
  return (t) => {
    const u = p.still ? 0.5 : (t % 9000) / 9000;
    // Ground and soil.
    p.rect(0, ground, p.cols, p.rows - ground, SOIL);
    soilTexture(p, ground + 1, p.rows, 3);
    p.rect(0, ground, p.cols, 1, "#2A3A2E");
    // Tunnel mound with an arched mouth.
    for (let y = 0; y < 26; y += 1) {
      const half = Math.round(Math.sqrt(Math.max(0, 26 * 26 - (26 - y) * (26 - y))) * 0.95);
      p.rect(archX + 22 - half, ground - 26 + y, half * 2, 1, "#1C1813");
    }
    for (let y = 0; y < 17; y += 1) {
      const half = Math.round(Math.sqrt(Math.max(0, 17 * 17 - (17 - y) * (17 - y))) * 0.8);
      p.rect(archX + 22 - half, ground - 17 + y, half * 2, 1, TUNNEL);
    }
    // Queue slots with their offsets.
    slots.forEach((sx, i) => {
      p.rect(sx - 1, ground + 2, 9, 1, "#2A3A2E");
      p.text(String(i), sx + 2, ground + 4, "#5D685F");
    });
    const lit = u > 0.46 && u < 0.92;
    const start = archX + 12;
    const stop = slots[0] - 28;
    if (u < 0.46) {
      // Walk out pushing the messages in front of the snout.
      const k = u / 0.46;
      const x = start + (stop - start) * k;
      const frame = Math.floor(t / 150) % 2;
      for (let i = 0; i < 3; i += 1) p.sprite(ENVELOPE, x + 27 + i * 9, ground - 6, ENVELOPE_COLORS);
      p.sprite(TATU_WALK[frame], x, ground - 11, TATU_COLORS);
      return;
    }
    slots.forEach((sx) => p.sprite(ENVELOPE, sx, ground - 6, lit ? ENVELOPE_LIT : ENVELOPE_COLORS));
    if (u < 0.6) {
      p.sprite(TATU_WALK[0], stop, ground - 11, TATU_COLORS);
      return;
    }
    // Curl into a ball and roll back into the tunnel.
    const k = Math.min(1, (u - 0.6) / 0.28);
    const x = stop + 8 - (stop + 8 - start) * k;
    if (k < 1) p.sprite(TATU_BALL[Math.floor(t / 120) % 2], x, ground - 10, TATU_COLORS);
  };
};

// ------------------------------------------------------------------ stages

/** Entrance under the tunnels: grass roots hang from the ceiling. */
const entrance: Scene = (p) => () => {
  walls(p, "#15120D", "#1F1912", 8);
  for (let x = 0; x < p.cols; x += 1) {
    if (hash(x * 2.3) < 0.75) continue;
    const len = 2 + Math.floor(hash(x * 4.1) * 9);
    let rx = x;
    for (let y = 0; y < len; y += 1) {
      if (hash(x + y * 3) > 0.75) rx += hash(x * y) > 0.5 ? 1 : -1;
      if (p.free(rx, y)) p.put(rx, y, y < 2 ? "#1F2A1F" : "#1D1912");
    }
  }
};

/** LV.01 toca: topsoil, roots poking out of the walls, a worm on the floor. */
const burrow: Scene = (p) => (t) => {
  const w = walls(p, "#17130E", "#211B13", 1);
  alongWalls(p, w, 14, 1, (x, y, side, i) => {
    let rx = x;
    const len = 4 + Math.floor(hash(i * 3.3) * 6);
    for (let k = 0; k < len; k += 1) {
      rx += side;
      p.put(rx, y + Math.floor(k / 3) + (hash(i + k) > 0.7 ? 1 : 0), "#2A2116");
    }
    if (hash(i * 7.1) > 0.6) p.rect(x - side * 3, y + 4, 2, 2, "#262019");
  });
  const floor = p.rows - 3;
  p.rect(0, floor, p.cols, 3, "#17130E");
  soilTexture(p, floor, p.rows, 2);
  const span = p.cols + 20;
  const wx = p.still ? p.cols * 0.7 : ((t / 120) % span) - 10;
  const lift = p.still ? 0 : Math.floor(t / 240) % 2;
  for (let k = 0; k < 6; k += 1) {
    p.put(wx - k, floor - 1 - (k === 2 || k === 3 ? lift : 0), k === 0 ? "#C98A8A" : "#8E5D5D");
  }
};

/** LV.02 camadas: the walls show four strata, one per layer of the broker. */
const strata: Scene = (p) => {
  const bands = ["#1A1510", "#151713", "#18140F", "#131512"];
  return (t) => {
    const w = walls(p, bands[0], "#211B13", 2);
    const band = Math.max(6, Math.floor(p.rows / 8));
    for (let y = 0; y < p.rows; y += 1) {
      const c = bands[Math.floor((y + Math.round(2 * Math.sin(y / 9))) / band) % bands.length];
      p.rect(0, y, w.left[y] - 1, 1, c);
      p.rect(p.cols - w.right[y] + 1, y, w.right[y] - 1, 1, c);
      if (y % band === 0) {
        p.rect(0, y, w.left[y] - 1, 1, "#0F0D0B");
        p.rect(p.cols - w.right[y] + 1, y, w.right[y] - 1, 1, "#0F0D0B");
      }
    }
    // A pulse crossing each band boundary on the left wall, like a request
    // going down the layers.
    const k = p.still ? 0.4 : (t / 2600) % 1;
    const py = Math.floor(k * p.rows);
    const px = Math.max(1, w.left[Math.min(p.rows - 1, py)] - 2);
    p.put(px, py, "#74D3AE");
    p.put(px, py - 1, "#2A5C4B");
    p.put(px, py - 2, "#173A2E");
  };
};

/** LV.03 rocha: bedrock walls with boulders and a fossil glinting. */
const bedrock: Scene = (p) => (t) => {
  const w = walls(p, "#151513", "#1D1D1A", 3);
  alongWalls(p, w, 11, 3, (x, y, side, i) => {
    const size = 3 + Math.floor(hash(i * 2.2) * 3);
    const bx = side === 1 ? x - size - 1 : x + 2;
    p.rect(bx + 1, y, size - 1, 1, "#22221F");
    p.rect(bx, y + 1, size + 1, size - 1, "#1C1C19");
    p.put(bx + 1, y + 1, "#2B2B27");
  });
  const fossilX = p.cols - (w.right[12] ?? 4) - 1 - 12 + 12;
  const glint = !p.still && Math.floor(t / 2400) % 3 === 0;
  const bone = glint ? "#4A4A3E" : "#2A2A24";
  const fy = Math.floor(p.rows * 0.3);
  const fx = Math.max(2, fossilX - 10);
  for (let k = 0; k < 7; k += 1) {
    p.put(fx + k - 2, fy + (k % 3 === 0 ? 0 : 1), bone);
    if (k % 2 === 0) {
      p.put(fx + k - 2, fy - 1, bone);
      p.put(fx + k - 2, fy + 2, bone);
    }
  }
  p.rect(fx + 5, fy - 1, 2, 3, bone);
  p.rect(0, p.rows - 2, p.cols, 2, "#151513");
};

/** LV.04 aquífero: water seeps down the walls into a pool on the floor. */
const aquifer: Scene = (p) => (t) => {
  const w = walls(p, "#121615", "#1A211F", 4);
  const pool = p.rows - 4;
  alongWalls(p, w, 18, 4, (x, y, side, i) => {
    // Wet streak down the wall face.
    for (let k = 0; k < 10; k += 1) p.put(x - side, y + k, k % 3 === 0 ? "#1B2C29" : "#162320");
    if (p.still) return;
    const drop = ((t / 1400 + i * 0.37) % 1) * 14;
    p.put(x - side, y + Math.floor(drop), "#3E8A7E");
  });
  p.rect(0, pool, p.cols, 4, "#0E1514");
  for (let x = 0; x < p.cols; x += 1) {
    const shimmer = p.still ? 1 : Math.floor(t / 300 + x / 3) % 9;
    if (shimmer === 0) p.put(x, pool, "#2A4F49");
  }
};

/** LV.05 cristais: decisions set in stone, crystals glowing in the walls. */
const crystals: Scene = (p) => (t) => {
  const w = walls(p, "#141319", "#1D1B26", 5);
  alongWalls(p, w, 12, 5, (x, y, side, i) => {
    const violet = i % 3 === 1;
    const on = p.still || Math.sin(t / 800 + i * 1.3) > 0.3;
    const dim = violet ? "#2C2848" : "#1B3A33";
    const lit = violet ? "#9C8FE0" : "#74D3AE";
    const h = 3 + (i % 3);
    for (let k = 0; k < h; k += 1) {
      p.put(x - side * (1 + k), y - Math.floor(k / 2), k === h - 1 && on ? lit : dim);
      p.put(x - side * (1 + k), y + 1 - Math.floor(k / 2), dim);
    }
  });
  const floor = p.rows - 3;
  p.rect(0, floor, p.cols, 3, "#141319");
};

/** LV.06 mina: timber frames, a lantern and a cart carrying messages. */
const mine: Scene = (p) => (t) => {
  const w = walls(p, "#17130E", "#221B12", 6);
  const rail = p.rows - 3;
  alongWalls(p, w, 26, 6, (x, y, side, i) => {
    const flicker = p.still || Math.floor(t / 180 + i) % 5 !== 0;
    p.rect(x - side * 2, y, 1, 2, "#3A3127");
    p.put(x - side * 2, y + 2, flicker ? "#E3B341" : "#8A6A22");
    if (flicker) p.put(x - side * 3, y + 2, "#3A2E14");
  });
  for (let x = 0; x < p.cols; x += 4) p.rect(x, rail + 1, 2, 2, "#1C1712");
  p.rect(0, rail, p.cols, 1, "#2A2B2E");
  const span = p.cols + 30;
  const x = p.still ? p.cols * 0.62 : ((t / 70) % span) - 15;
  p.sprite(ENVELOPE, x + 1, rail - 9, ENVELOPE_COLORS);
  p.sprite(ENVELOPE, x + 7, rail - 9, ENVELOPE_LIT);
  p.rect(x, rail - 5, 15, 4, "#3A3127");
  p.rect(x + 1, rail - 4, 13, 1, "#4A3F31");
  const spin = p.still ? 0 : Math.floor(t / 120) % 2;
  p.rect(x + 2, rail - 1, 2, 1, spin ? "#5D685F" : "#2A2B2E");
  p.rect(x + 11, rail - 1, 2, 1, spin ? "#2A2B2E" : "#5D685F");
};

/** LV.07 saída: the walls open up to the sky at sunrise. */
const sunrise: Scene = (p) => (t) => {
  const w = walls(p, "#16120D", "#201A12", 7);
  // Walls fade out towards the bottom: we are climbing out.
  for (let y = Math.floor(p.rows * 0.5); y < p.rows; y += 1) {
    const cut = Math.floor(((y - p.rows * 0.5) / (p.rows * 0.5)) * 22);
    p.rect(0, y, Math.max(0, w.left[y] - cut), 1, "#16120D");
  }
  const horizon = p.rows - 8;
  const glow = Math.floor(p.rows * 0.72);
  for (let y = glow; y < horizon; y += 1) {
    const d = (y - glow) / (horizon - glow);
    for (let x = y % 2; x < p.cols; x += 2) if (hash(x * 0.53 + y * 1.9) < d * 0.6) p.put(x, y, "#221A10");
  }
  const sunX = Math.round(p.cols * 0.82);
  for (let y = -9; y <= 0; y += 1) {
    const half = Math.round(Math.sqrt(81 - y * y));
    p.rect(sunX - half, horizon + y, half * 2, 1, y > -3 ? "#5A4318" : "#47361A");
  }
  p.rect(0, horizon, p.cols, 8, "#121711");
  for (let x = 0; x < p.cols; x += 1) {
    const sway = p.still ? 0 : Math.round(Math.sin(t / 600 + x / 4) * 0.6);
    if (hash(x * 1.7) > 0.5) p.put(x + sway, horizon - 1, "#1F3A2B");
    if (hash(x * 3.9) > 0.97) p.put(x, horizon - 2, "#E3B341");
  }
};

export const STAGES = { entrance, burrow, strata, bedrock, aquifer, crystals, mine, sunrise } as const;
export type StageName = keyof typeof STAGES;

/** Footer: the tatu strolls along the edge and rolls back home. */
export const footerStroll: Scene = (p) => (t) => {
  const ground = p.rows - 1;
  p.rect(0, ground, p.cols, 1, "#1C2620");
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
