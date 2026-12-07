import { ContactShadows, Environment, Html, Lightformer, RoundedBox } from '@react-three/drei'
import { Canvas, useFrame, useThree } from '@react-three/fiber'
import { QueryClientProvider, useQueryClient } from '@tanstack/react-query'
import { useEffect, useLayoutEffect, useMemo, useRef, useState, type RefObject } from 'react'
import { CatmullRomCurve3, MathUtils, Vector3, type Group } from 'three'
import { TapeDeck } from './TapeDeck'

const U = 0.005 // model units per CSS px of the face; the model is then scaled by 1/U so one world unit is one px
// (drei maps world units to CSS px: small units leave the face at a 0.005 scale, which Chrome's compositor paints off-position)
const DEPTH = 0.44
const RADIUS = 0.2 // the deck's 40 px corners
const SIDE = 80 // px of room either side for the deck to turn into
const PAD_Y = 100 // px above (the handle) and below (the shadow)
const MAX_W = 470

const webgl = () => {
  try { return !!document.createElement('canvas').getContext('webgl2') } catch { return false }
}

const media = (q: string) => typeof matchMedia === 'function' && matchMedia(q).matches

/** Places the camera so one world unit (one CSS px) on the face plane is one screen px. */
function Rig() {
  const { camera, size } = useThree()
  useLayoutEffect(() => {
    camera.position.set(0, 0, size.height / (2 * Math.tan(MathUtils.degToRad(15))))
    camera.lookAt(0, 0, 0)
  }, [camera, size.height])
  return null
}

function Body({ w, h, progress, portal, children }: {
  w: number; h: number; progress: RefObject<number>; portal: RefObject<HTMLDivElement | null>; children: React.ReactNode
}) {
  const group = useRef<Group>(null)
  const pointer = useRef({ x: 0, y: 0 })
  const W = w * U, H = h * U
  const handle = useMemo(
    () => new CatmullRomCurve3([[-0.42, -0.02], [-0.36, 0.2], [0.36, 0.2], [0.42, -0.02]].map(([x, y]) => new Vector3(x * W, H / 2 + y, 0))),
    [W, H],
  )

  useEffect(() => {
    if (!media('(hover: hover) and (prefers-reduced-motion: no-preference)')) return
    const on = (e: PointerEvent) => { pointer.current = { x: (e.clientX / innerWidth) * 2 - 1, y: (e.clientY / innerHeight) * 2 - 1 } }
    addEventListener('pointermove', on, { passive: true })
    return () => removeEventListener('pointermove', on)
  }, [])

  const calm = media('(prefers-reduced-motion: reduce)')
  const rest = media('(max-width: 960px)') ? -0.08 : -0.24 // narrow screens: a smaller turn, so the near edge stays on screen
  useFrame((_, dt) => {
    const g = group.current
    if (!g) return
    const a = (progress.current ?? 0) * Math.PI * 2 // one sway out and back over the scroll story; the face never turns away
    const { x: px, y: py } = pointer.current
    const k = calm ? 1000 : 3
    g.rotation.y = MathUtils.damp(g.rotation.y, rest + Math.sin(a) * 0.34 + px * 0.2, k, dt)
    g.rotation.x = MathUtils.damp(g.rotation.x, 0.1 + Math.sin(a * 2) * 0.07 + py * 0.1, k, dt)
    g.rotation.z = MathUtils.damp(g.rotation.z, Math.sin(a) * -0.035, k, dt)
  })

  return (
    <group ref={group}>
      <RoundedBox args={[W, H, DEPTH]} radius={RADIUS} smoothness={6}>
        <meshPhysicalMaterial color="#f2f2ef" roughness={0.34} clearcoat={0.9} clearcoatRoughness={0.18} />
      </RoundedBox>
      <mesh>
        <tubeGeometry args={[handle, 48, 0.045, 12, false]} />
        <meshPhysicalMaterial color="#111" roughness={0.3} clearcoat={1} />
      </mesh>
      {[-1, 1].map((s) => (
        <RoundedBox key={s} args={[0.34, 0.06, DEPTH * 0.7]} radius={0.025} position={[s * W * 0.34, -H / 2 - 0.02, 0]}>
          <meshStandardMaterial color="#111" roughness={0.6} />
        </RoundedBox>
      ))}
      {/* The real deck, as DOM, on the front face: still clickable, focusable and read by screen readers.
          portal: a fixed parent, else drei moves the face to a new root once events connect and leaves it empty */}
      <Html portal={portal as RefObject<HTMLElement>} transform distanceFactor={U * 400} position={[0, 0, DEPTH / 2 + 0.001]} zIndexRange={[2, 0]}>
        {children}
      </Html>
    </group>
  )
}

/**
 * The front page's recorder: the tape deck as one solid object (a lit white body with a handle and feet,
 * the deck's own controls on its face). It sways as the scroll story passes and leans toward the pointer.
 */
export default function Deck3D({ id, drive, progress }: { id: string; drive: number | null; progress: RefObject<number> }) {
  const qc = useQueryClient()
  const box = useRef<HTMLDivElement>(null)
  const [w, setW] = useState(MAX_W)
  const [h, setH] = useState(430)
  const [onScreen, setOnScreen] = useState(true)

  useEffect(() => {
    const el = box.current
    if (!el) return
    const ro = new ResizeObserver(() => setW(Math.min(MAX_W, el.clientWidth - 2 * SIDE - 16)))
    ro.observe(el)
    const io = new IntersectionObserver(([e]) => setOnScreen(e.isIntersecting))
    io.observe(el)
    return () => { ro.disconnect(); io.disconnect() }
  }, [])

  // The face renders in drei's own React root, so it is measured through a callback ref.
  const [faceEl, setFaceEl] = useState<HTMLDivElement | null>(null)
  useEffect(() => {
    if (!faceEl) return
    const ro = new ResizeObserver(() => faceEl.offsetHeight && setH(faceEl.offsetHeight)) // 0 while drei still hides it
    ro.observe(faceEl)
    return () => ro.disconnect()
  }, [faceEl])

  const [gl] = useState(webgl)
  if (!gl) return <TapeDeck id={id} autoplay drive={drive} />

  return (
    <div className="deck3d" ref={box} style={{ height: h + 2 * PAD_Y }}>
      <Canvas
        camera={{ fov: 30, near: 10, far: 5000 }}
        dpr={[1, 2]}
        frameloop={onScreen ? 'always' : 'never'}
        fallback={null}
      >
        <Rig />
        <Environment resolution={256}>
          <Lightformer intensity={2.4} position={[0, 5, -6]} scale={[10, 6, 1]} />
          <Lightformer intensity={3} position={[0, 3, 6]} scale={[10, 4, 1]} />
          <Lightformer form="rect" intensity={4} position={[-5, 1.5, 1]} rotation-y={Math.PI / 2} scale={[12, 0.6, 1]} />
          <Lightformer form="rect" intensity={2} position={[5, 0, 2]} rotation-y={-Math.PI / 2} scale={[12, 1.4, 1]} />
        </Environment>
        <group scale={1 / U}>
          <Body w={w} h={h} progress={progress} portal={box}>
            <QueryClientProvider client={qc}>
              <div ref={setFaceEl} style={{ width: w }}>
                <TapeDeck id={id} autoplay drive={drive} flat />
              </div>
            </QueryClientProvider>
          </Body>
          <ContactShadows position={[0, (-h * U) / 2 - 0.06, 0]} opacity={0.6} blur={2.4} scale={[w * U * 1.4, 1.2]} far={1} />
        </group>
      </Canvas>
    </div>
  )
}
