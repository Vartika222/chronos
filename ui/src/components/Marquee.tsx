import { useEffect, useRef } from 'react'

/**
 * An endless band of text. It drifts on its own, speeds up with scroll velocity, and turns around
 * when the page scrolls the other way. Decorative (the same statements appear on the page), so aria-hidden.
 */
export function Marquee({ items, speed, className }: { items: string[]; speed: number; className?: string }) {
  const track = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const el = track.current
    if (!el || (typeof matchMedia === 'function' && matchMedia('(prefers-reduced-motion: reduce)').matches)) return
    let x = 0
    let v = 0 // smoothed scroll velocity, px per frame
    let dir = 1
    let lastY = scrollY
    let last = performance.now()
    let raf = requestAnimationFrame(function tick(t) {
      const dt = Math.min(64, t - last) / 16.7
      last = t
      v = v * 0.9 + (scrollY - lastY) * 0.1
      lastY = scrollY
      if (Math.abs(v) > 0.4) dir = Math.sign(v)
      x -= (speed + Math.abs(v) * 1.6 * Math.sign(speed)) * dir * dt
      const w = el.scrollWidth / 2 // the items are rendered twice, so half the track is one loop
      if (w > 0) x = (((x % w) + w) % w) - w
      el.style.transform = `translate3d(${x.toFixed(1)}px, 0, 0)`
      raf = requestAnimationFrame(tick)
    })
    return () => cancelAnimationFrame(raf)
  }, [speed])
  return (
    <div className={className ? `marquee ${className}` : 'marquee'} aria-hidden="true">
      <div className="marquee-track" ref={track}>
        {[...items, ...items].map((s, i) => (
          <span key={i}>{s}<i /></span>
        ))}
      </div>
    </div>
  )
}
