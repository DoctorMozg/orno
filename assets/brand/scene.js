// Timeline helpers for the README animations. A page draws any time t from scratch with
// render(t), so render.py can step frames deterministically. In a browser the page loops;
// ?t=4.2 holds one frame, and reduced motion shows the finished last frame.
(() => {
  "use strict";
  const query = new URLSearchParams(location.search);

  // cubic-bezier solver so curves match the SGON motion tokens exactly.
  function bezier(x1, y1, x2, y2) {
    const cx = 3 * x1, bx = 3 * (x2 - x1) - cx, ax = 1 - cx - bx;
    const cy = 3 * y1, by = 3 * (y2 - y1) - cy, ay = 1 - cy - by;
    const x = (s) => ((ax * s + bx) * s + cx) * s;
    const dx = (s) => (3 * ax * s + 2 * bx) * s + cx;
    return (t) => {
      let s = t;
      for (let i = 0; i < 8; i++) {
        const d = dx(s);
        if (Math.abs(d) < 1e-6) break;
        s -= (x(s) - t) / d;
      }
      s = Math.min(1, Math.max(0, s));
      return ((ay * s + by) * s + cy) * s;
    };
  }

  const EASE = {
    key: bezier(0.2, 0.7, 0.2, 1),
    press: bezier(0.5, 0, 0.75, 0),
    track: bezier(0.65, 0, 0.35, 1),
    linear: (t) => t,
  };
  const DOT = 0.06, DASH = 0.18, WORD = 0.42, PHRASE = 1.26;

  /** Progress 0..1 of a segment that starts at `start` and lasts `dur` seconds. */
  function prog(t, start, dur, ease = "key") {
    return EASE[ease](Math.min(1, Math.max(0, (t - start) / dur)));
  }

  /** Characters of `text` typed by time t at `cps` characters per second. */
  function typed(text, t, start, cps = 32) {
    return text.slice(0, Math.max(0, Math.floor((t - start) * cps)));
  }

  /** A row arriving: drops 4px and fades in over a dash. */
  function arrive(el, t, start) {
    const k = prog(t, start, DASH);
    el.style.opacity = k;
    el.style.transform = `translateY(${(1 - k) * -4}px)`;
  }

  function scene(duration, render) {
    window.__duration = duration;
    window.render = render;
    document.fonts.ready.then(() => {
      if (query.has("drive")) { window.__ready = true; return; }
      if (query.has("t")) { render(Number(query.get("t"))); return; }
      if (matchMedia("(prefers-reduced-motion: reduce)").matches) { render(duration); return; }
      const t0 = performance.now();
      const tick = (now) => {
        render(((now - t0) / 1000) % duration);
        requestAnimationFrame(tick);
      };
      requestAnimationFrame(tick);
    });
  }

  // The orno mark: the hexagon O keyed as three dashes, with the gold core as its one signal.
  // Source of truth for logo/orno-mark-*.svg too; regenerate those if this geometry changes.
  const MARK = '<svg viewBox="-2 -2 98 98" role="img" aria-label="orno">'
    + '<path d="M71.14 19.94 L82.51 26.50 L82.51 67.50 L71.14 74.06 M58.36 81.44 L47.00 88.00 L11.49 67.50 L11.49 54.38 M11.49 39.62 L11.49 26.50 L47.00 6.00 L58.36 12.56" fill="none" stroke="currentColor" stroke-width="12" stroke-linejoin="miter"/>'
    + '<polygon points="47.00,32.00 59.99,39.50 59.99,54.50 47.00,62.00 34.01,54.50 34.01,39.50" fill="var(--signal)"/></svg>';
  document.querySelectorAll(".mark").forEach((slot) => { slot.innerHTML = MARK; });

  window.ORNO = { prog, typed, arrive, scene, DOT, DASH, WORD, PHRASE };
})();
