import { useEffect, useRef } from "react";
import { CELL, createPainter, type DOMRectLike, type Scene } from "./engine";

type Props = {
  scene: Scene;
  className?: string;
  /** Selector, inside the canvas's parent, of text blocks the scene keeps clear. */
  avoid?: string;
  /** Frame interval in ms; old consoles ran slow. */
  frameMs?: number;
};

/**
 * Canvas that paints a pixel-art scene at its own CSS size. It pauses when off
 * screen or in a hidden tab and paints a single still frame under
 * prefers-reduced-motion.
 */
export default function PixelCanvas({ scene, className, avoid, frameMs = 80 }: Props) {
  const ref = useRef<HTMLCanvasElement>(null);

  useEffect(() => {
    const canvas = ref.current;
    const ctx = canvas?.getContext("2d");
    if (!canvas || !ctx) return;
    const host = canvas.parentElement;
    const motion = window.matchMedia("(prefers-reduced-motion: reduce)");
    const blocked: DOMRectLike[] = [];
    const painter = createPainter(ctx, blocked);
    let draw: (t: number) => void = () => {};
    let raf = 0;
    let last = 0;
    let visible = false;

    const paint = (t: number) => {
      ctx.clearRect(0, 0, canvas.width, canvas.height);
      draw(t);
    };

    const measure = () => {
      const box = canvas.getBoundingClientRect();
      painter.cols = Math.max(1, Math.ceil(box.width / CELL));
      painter.rows = Math.max(1, Math.ceil(box.height / CELL));
      painter.still = motion.matches;
      canvas.width = painter.cols * CELL;
      canvas.height = painter.rows * CELL;
      blocked.length = 0;
      if (avoid && host) {
        host.querySelectorAll(avoid).forEach((el) => {
          const r = el.getBoundingClientRect();
          blocked.push({
            left: (r.left - box.left) / CELL - 2,
            right: (r.right - box.left) / CELL + 2,
            top: (r.top - box.top) / CELL - 2,
            bottom: (r.bottom - box.top) / CELL + 2,
          });
        });
      }
      draw = scene(painter);
      paint(performance.now());
    };

    const frame = (now: number) => {
      if (!visible || document.hidden || painter.still) {
        raf = 0;
        return;
      }
      if (now - last >= frameMs) {
        last = now;
        paint(now);
      }
      raf = window.requestAnimationFrame(frame);
    };

    const start = () => {
      painter.still = motion.matches;
      if (painter.still) {
        paint(0);
        return;
      }
      if (visible && !raf) raf = window.requestAnimationFrame(frame);
    };

    measure();
    const io = new IntersectionObserver((entries) => {
      visible = entries.some((e) => e.isIntersecting);
      if (visible) start();
    });
    io.observe(canvas);
    const ro = new ResizeObserver(measure);
    ro.observe(canvas);
    motion.addEventListener("change", start);
    document.addEventListener("visibilitychange", start);

    return () => {
      io.disconnect();
      ro.disconnect();
      motion.removeEventListener("change", start);
      document.removeEventListener("visibilitychange", start);
      if (raf) window.cancelAnimationFrame(raf);
    };
  }, [scene, avoid, frameMs]);

  return <canvas ref={ref} className={className} aria-hidden="true" />;
}
