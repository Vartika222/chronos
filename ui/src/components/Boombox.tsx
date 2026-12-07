import { ContactShadows, Environment, Lightformer, useGLTF } from '@react-three/drei'
import { Canvas, useFrame } from '@react-three/fiber'
import { useEffect, useMemo, useRef, useState, type RefObject } from 'react'
import { CanvasTexture, MathUtils, SRGBColorSpace, type Group, type Mesh, type MeshStandardMaterial } from 'three'
// "Boom Box" from the Khronos glTF sample assets, CC0. Textures resized to 1024 px JPEG (10.6 MB to 0.6 MB).
import modelUrl from '../assets/boombox.glb?url'
import type { DeckStatus } from './TapeDeck'

// The model's screen on its 2048 px emissive texture (glTF UVs, so drawn upside down like the original "PLAY").
const LCD = { x: 926, y: 1040, w: 198, h: 114 }
const WORD: Record<string, string> = { Scrubbing: 'SCRUB', Playing: 'PLAY', Recording: 'REC', 'End of tape': 'END', Paused: 'PAUSE' }

const media = (q: string) => typeof matchMedia === 'function' && matchMedia(q).matches

function drawScreen(c: HTMLCanvasElement, s: DeckStatus | undefined) {
  const g = c.getContext('2d')!
  g.fillStyle = '#000'
  g.fillRect(0, 0, c.width, c.height)
  g.save()
  g.translate(LCD.x + LCD.w / 2, LCD.y + LCD.h / 2)
  g.rotate(Math.PI)
  g.fillStyle = '#19d0e8'
  g.beginPath()
  g.roundRect(-LCD.w / 2, -LCD.h / 2, LCD.w, LCD.h, LCD.h / 2)
  g.fill()
  g.fillStyle = '#062f34'
  g.textAlign = 'center'
  g.textBaseline = 'middle'
  g.font = '36px "DM Mono", monospace'
  g.fillText(s ? (WORD[s.mode] ?? s.mode.toUpperCase()) : '····', 0, -14)
  g.font = '24px "DM Mono", monospace'
  g.fillText(s ? `${s.pos}/${s.n}` : '', 0, 30)
  g.restore()
}

function Model({ progress, status }: { progress: RefObject<number>; status?: DeckStatus }) {
  const { scene } = useGLTF(modelUrl, false, false)
  const group = useRef<Group>(null)
  const pointer = useRef({ x: 0, y: 0 })
  const canvas = useMemo(() => Object.assign(document.createElement('canvas'), { width: 2048, height: 2048 }), [])
  const screen = useMemo(() => {
    const t = new CanvasTexture(canvas)
    t.flipY = false
    t.colorSpace = SRGBColorSpace
    return t
  }, [canvas])

  useEffect(() => {
    scene.traverse((o) => {
      if (!(o as Mesh).isMesh) return
      const m = (o as Mesh).material as MeshStandardMaterial
      m.emissiveMap = screen
      m.needsUpdate = true
    })
  }, [scene, screen])

  useEffect(() => {
    let live = true
    document.fonts.load('36px "DM Mono"').finally(() => {
      if (!live) return
      drawScreen(canvas, status)
      screen.needsUpdate = true
    })
    return () => { live = false }
  }, [canvas, screen, status])

  // Lean toward the pointer anywhere on the page, not only over the canvas.
  useEffect(() => {
    if (!media('(hover: hover) and (prefers-reduced-motion: no-preference)')) return
    const on = (e: PointerEvent) => { pointer.current = { x: (e.clientX / innerWidth) * 2 - 1, y: (e.clientY / innerHeight) * 2 - 1 } }
    addEventListener('pointermove', on, { passive: true })
    return () => removeEventListener('pointermove', on)
  }, [])

  const calm = media('(prefers-reduced-motion: reduce)')
  useFrame((state, dt) => {
    const g = group.current
    if (!g) return
    const a = (progress.current ?? 0) * Math.PI * 2 // one full turn over the scroll story
    const { x: px, y: py } = pointer.current
    const k = calm ? 1000 : 3.5
    g.rotation.y = MathUtils.damp(g.rotation.y, -0.42 + a + px * 0.45, k, dt)
    g.rotation.x = MathUtils.damp(g.rotation.x, 0.38 + Math.sin(a * 2) * 0.14 + py * 0.2, k, dt)
    g.rotation.z = MathUtils.damp(g.rotation.z, Math.sin(a) * -0.09, k, dt)
    g.position.y = calm ? 0 : Math.sin(state.clock.elapsedTime * 1.1) * 0.05
  })

  return (
    <group ref={group}>
      <primitive object={scene} scale={100} />
    </group>
  )
}

/**
 * The front page's recorder: a real 3D boombox that turns once around as the scroll story passes,
 * leans toward the pointer, and shows the deck's mode and tape position on its screen.
 * Decorative: everything it shows is also in the deck panel below it.
 */
export default function Boombox({ progress, status }: { progress: RefObject<number>; status?: DeckStatus }) {
  const box = useRef<HTMLDivElement>(null)
  const [onScreen, setOnScreen] = useState(true)
  useEffect(() => {
    const el = box.current
    if (!el || typeof IntersectionObserver !== 'function') return
    const io = new IntersectionObserver(([e]) => setOnScreen(e.isIntersecting))
    io.observe(el)
    return () => io.disconnect()
  }, [])

  return (
    <div className="boombox" ref={box} aria-hidden="true">
      <Canvas camera={{ position: [0, 0.3, 4.7], fov: 30 }} dpr={[1, 2]} frameloop={onScreen ? 'always' : 'never'} fallback={null}>
        <Environment resolution={256}>
          <Lightformer intensity={3} position={[0, 5, -6]} scale={[10, 6, 1]} />
          <Lightformer intensity={1.4} position={[0, 4, 5]} rotation-x={Math.PI / 3} scale={[8, 3, 1]} />
          <Lightformer form="rect" intensity={5} position={[-5, 1.5, 1]} rotation-y={Math.PI / 2} scale={[12, 0.6, 1]} />
          <Lightformer form="rect" intensity={3} position={[5, 0, 2]} rotation-y={-Math.PI / 2} scale={[12, 1.4, 1]} />
          <Lightformer form="ring" color="#19d0e8" intensity={4} position={[2.5, 2.5, 4]} scale={1.6} />
        </Environment>
        <Model progress={progress} status={status} />
        <ContactShadows position={[0, -1.08, 0]} opacity={0.7} blur={2.6} scale={5} far={2.2} />
      </Canvas>
    </div>
  )
}
