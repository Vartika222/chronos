import { Handle, MarkerType, Position, ReactFlow, type Edge, type Node, type NodeProps } from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import { useMemo } from 'react'
import type { Attempt, Condition, StepState, WorkflowStep } from '../api'
import { statusInfo, stepStatus, undoOf } from '../status'
import { StatusMark } from './common'

const COL_W = 236
const ROW_H = 92

/** Layered layout: a step's column is its longest dependency chain; rows are centred per column. */
export function layout(steps: WorkflowStep[], rowH = ROW_H): Record<string, { x: number; y: number }> {
  const byId = new Map(steps.map((s) => [s.id, s]))
  const level = new Map<string, number>()
  const depth = (id: string): number => {
    if (!level.has(id)) {
      const deps = byId.get(id)?.depends_on ?? []
      level.set(id, deps.length ? 1 + Math.max(...deps.map(depth)) : 0)
    }
    return level.get(id)!
  }
  const cols: string[][] = []
  for (const s of steps) (cols[depth(s.id)] ??= []).push(s.id)
  const pos: Record<string, { x: number; y: number }> = {}
  cols.forEach((ids, c) => ids.forEach((id, r) => (pos[id] = { x: c * COL_W, y: (r - (ids.length - 1) / 2) * rowH })))
  return pos
}

/** A step's condition in words: "if price.order.total > 100". */
export const conditionText = (c: Condition) =>
  `if ${[c.step || 'input', c.path].filter(Boolean).join('.')} ${c.op || '=='} ${JSON.stringify(c.value)}`

type StepData = { step: WorkflowStep; status: string; attempts: number; undo?: string }

function StepNode({ data }: NodeProps<Node<StepData>>) {
  const s = statusInfo(data.status)
  return (
    <div className="dag-node" data-tone={s.tone} data-mark={s.mark}>
      <Handle type="target" position={Position.Left} isConnectable={false} />
      <div className="dag-node-id">{data.step.id}</div>
      <div className="dag-node-meta">
        <StatusMark status={data.status} />
        {data.attempts > 1 && <span className="dag-node-tries">{data.attempts} attempts</span>}
      </div>
      {data.step.when && <div className="dag-node-when" title={conditionText(data.step.when)}>{conditionText(data.step.when)}</div>}
      {data.undo && (
        <div className="dag-node-undo">
          undo <StatusMark status={data.undo} />
        </div>
      )}
      {/* phase 5: timer steps show a countdown to fire_at here; signal-wait steps show the awaited signal */}
      <Handle type="source" position={Position.Right} isConnectable={false} />
    </div>
  )
}

const nodeTypes = { step: StepNode }

export function DagView({ steps, states, attempts }: { steps: WorkflowStep[]; states: StepState[]; attempts: Attempt[] }) {
  // Undo lines and conditions make nodes taller, so rows spread out once any step has one.
  const tall = steps.some((s) => s.when) || states.some((s) => s.step_id.endsWith(':compensate'))
  const rowH = tall ? 128 : ROW_H
  const pos = useMemo(() => layout(steps, rowH), [steps, rowH])
  const ys = Object.values(pos).map((p) => p.y)
  const height = Math.min(560, Math.max(...ys) - Math.min(...ys) + rowH + 72) // as tall as its rows need
  const nodes: Node<StepData>[] = steps.map((step) => {
    const mine = attempts.filter((a) => a.step_id === step.id)
    const u = states.find((x) => x.step_id === undoOf(step.id)) // its compensation step, once scheduled
    const undo = u && stepStatus(u, attempts.filter((a) => a.step_id === u.step_id))
    return {
      id: step.id,
      type: 'step',
      position: pos[step.id],
      data: { step, status: stepStatus(states.find((x) => x.step_id === step.id), mine), attempts: mine.length, undo },
    }
  })
  const running = new Set(nodes.filter((n) => n.data.status === 'RUNNING').map((n) => n.id))
  const edges: Edge[] = steps.flatMap((s) =>
    (s.depends_on ?? []).map((d) => ({
      id: `${d}->${s.id}`,
      source: d,
      target: s.id,
      type: 'smoothstep',
      animated: running.has(s.id),
      markerEnd: { type: MarkerType.ArrowClosed, width: 14, height: 14, color: '#5c5c5c' },
    })),
  )
  return (
    <div className="dag" style={{ height }} role="img" aria-label={`Workflow graph: ${nodes.map((n) => `${n.id} ${statusInfo(n.data.status).label}${n.data.undo ? `, undo ${statusInfo(n.data.undo).label}` : ''}`).join(', ')}`}>
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        forceColorMode="dark"
        fitView
        fitViewOptions={{ padding: 24, maxZoom: 1.1 }}
        minZoom={0.2} // a phone still gets the whole graph, and can pinch into it
        maxZoom={1.6}
        nodesDraggable={false}
        nodesConnectable={false}
        elementsSelectable={false}
        zoomOnScroll={false}
        preventScrolling={false}
      />
    </div>
  )
}
