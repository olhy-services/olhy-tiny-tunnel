import { useEffect, useRef } from "react";

/**
 * Shows which level (section) is on screen, like a game HUD. Writes to the DOM
 * through a ref so scrolling never re-renders the header.
 */
export default function LevelMeter() {
  const label = useRef<HTMLSpanElement>(null);
  const fill = useRef<HTMLSpanElement>(null);

  useEffect(() => {
    const sections = Array.from(document.querySelectorAll<HTMLElement>("[data-level]"));
    let raf = 0;
    const update = () => {
      raf = 0;
      const line = window.innerHeight * 0.4;
      let current = sections[0];
      sections.forEach((s) => {
        if (s.getBoundingClientRect().top <= line) current = s;
      });
      const max = document.documentElement.scrollHeight - window.innerHeight;
      const ratio = max > 0 ? Math.min(1, window.scrollY / max) : 0;
      if (label.current && current) label.current.textContent = current.dataset.level ?? "";
      if (fill.current) fill.current.style.transform = `scaleX(${ratio})`;
    };
    const onScroll = () => {
      if (!raf) raf = window.requestAnimationFrame(update);
    };
    update();
    window.addEventListener("scroll", onScroll, { passive: true });
    window.addEventListener("resize", onScroll);
    return () => {
      window.removeEventListener("scroll", onScroll);
      window.removeEventListener("resize", onScroll);
      if (raf) window.cancelAnimationFrame(raf);
    };
  }, []);

  return (
    <div className="level-meter" aria-hidden="true">
      <span className="level-meter-label" ref={label} />
      <span className="level-meter-track">
        <span className="level-meter-fill" ref={fill} />
      </span>
    </div>
  );
}
