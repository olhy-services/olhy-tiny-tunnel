import { GLYPHS, type Palette } from "./sprites";

/** Size of one pixel-art cell in CSS pixels. */
export const CELL = 4;

export type Painter = {
  cols: number;
  rows: number;
  /** True when the user prefers reduced motion: draw one still frame. */
  still: boolean;
  put(x: number, y: number, color: string): void;
  rect(x: number, y: number, w: number, h: number, color: string): void;
  sprite(rows: readonly string[], x: number, y: number, palette: Palette): void;
  text(value: string, x: number, y: number, color: string): void;
  /** False when the cell sits behind a text block of the host section. */
  free(x: number, y: number): boolean;
};

/** A scene builds its state for the current size and returns a frame painter. */
export type Scene = (p: Painter) => (t: number) => void;

/** Deterministic noise in [0, 1). */
export function hash(n: number): number {
  const h = Math.sin(n * 12.9898 + 78.233) * 43758.5453;
  return h - Math.floor(h);
}

export function createPainter(ctx: CanvasRenderingContext2D, blocked: readonly DOMRectLike[]): Painter {
  const p: Painter = {
    cols: 0,
    rows: 0,
    still: false,
    put(x, y, color) {
      ctx.fillStyle = color;
      ctx.fillRect(Math.round(x) * CELL, Math.round(y) * CELL, CELL, CELL);
    },
    rect(x, y, w, h, color) {
      if (w <= 0 || h <= 0) return;
      ctx.fillStyle = color;
      ctx.fillRect(Math.round(x) * CELL, Math.round(y) * CELL, Math.round(w) * CELL, Math.round(h) * CELL);
    },
    sprite(rows, x, y, palette) {
      const ox = Math.round(x);
      const oy = Math.round(y);
      rows.forEach((row, ry) => {
        for (let rx = 0; rx < row.length; rx += 1) {
          const color = palette[row[rx]];
          if (color) p.put(ox + rx, oy + ry, color);
        }
      });
    },
    text(value, x, y, color) {
      let cx = Math.round(x);
      for (const ch of value) {
        const glyph = GLYPHS[ch];
        if (glyph) {
          glyph.forEach((row, ry) => {
            for (let rx = 0; rx < row.length; rx += 1) if (row[rx] === "#") p.put(cx + rx, y + ry, color);
          });
        }
        cx += 4;
      }
    },
    free(x, y) {
      return !blocked.some((b) => x >= b.left && x <= b.right && y >= b.top && y <= b.bottom);
    },
  };
  return p;
}

export type DOMRectLike = { left: number; right: number; top: number; bottom: number };
