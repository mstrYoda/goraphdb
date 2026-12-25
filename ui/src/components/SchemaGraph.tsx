import { useEffect, useRef } from 'react'
import cytoscape from 'cytoscape'
import { colorOf } from './GraphViewer'
import type { Schema } from '../types'

/** Draws which labels are connected by which relationship types. */
export default function SchemaGraph({ schema, onLabel }: { schema: Schema; onLabel: (l: string) => void }) {
  const box = useRef<HTMLDivElement>(null)
  const pick = useRef(onLabel)
  pick.current = onLabel
  useEffect(() => {
    const names = new Set(schema.labels.map((l) => l.name))
    const max = Math.max(1, ...schema.labels.map((l) => l.count))
    const edges = schema.relationships.flatMap((r) => r.connections.map((c) => ({ data: { source: 'n' + c.from, target: 'n' + c.to, label: r.type } })))
    const noLabel = edges.some((e) => e.data.source === 'n' || e.data.target === 'n')
    const nodes = schema.labels.map((l) => ({ data: { id: 'n' + l.name, name: l.name, label: l.name, color: colorOf([l.name], l.name), size: 34 + 34 * Math.sqrt(l.count / max) } }))
    if (noLabel) nodes.push({ data: { id: 'n', name: '', label: '(no label)', color: '#7a808d', size: 34 } })
    const degree = (id: string) => edges.filter((e) => e.data.source === id || e.data.target === id).length
    const hub = nodes.map((n) => n.data.id).sort((a, b) => degree(b) - degree(a))[0]
    const cy = cytoscape({
      container: box.current!,
      elements: [...nodes, ...edges.filter((e) => (e.data.source === 'n' || names.has(e.data.source.slice(1))) && (e.data.target === 'n' || names.has(e.data.target.slice(1))))],
      minZoom: 0.3, maxZoom: 2.5, wheelSensitivity: 0.25,
      // The label with the most connections in the middle, unconnected ones outside.
      layout: { name: 'concentric', padding: 30, minNodeSpacing: 90, startAngle: Math.PI, levelWidth: () => 1, concentric: (n: any) => (n.id() === hub ? 3 : degree(n.id()) ? 2 : 1) } as any,
      style: [
        { selector: 'node', style: { 'background-color': 'data(color)', 'background-opacity': 0.18, 'border-color': 'data(color)', 'border-width': 1.5, width: 'data(size)', height: 'data(size)', label: 'data(label)', color: '#eceef2', 'font-family': 'Geist Variable, system-ui, sans-serif', 'font-size': 12, 'font-weight': 500, 'text-valign': 'bottom', 'text-margin-y': 6, 'text-outline-color': '#08090b', 'text-outline-width': 2 } as any },
        { selector: 'edge', style: { width: 1.25, 'line-color': '#5b616d', 'target-arrow-color': '#9097a4', 'target-arrow-shape': 'triangle', 'arrow-scale': 0.8, 'curve-style': 'bezier', 'control-point-step-size': 50, label: 'data(label)', 'font-family': 'Geist Mono Variable, monospace', 'font-size': 9, color: '#b3b8c3', 'text-rotation': 'autorotate', 'text-background-color': '#08090b', 'text-background-opacity': 1, 'text-background-padding': 3 } as any },
      ],
    })
    if (cy.zoom() > 1.3) { cy.zoom(1.3); cy.center() }
    cy.on('tap', 'node', (e) => e.target.data('name') && pick.current(e.target.data('name')))
    return () => cy.destroy()
  }, [schema])
  return <div ref={box} className="w-full h-full" role="img" aria-label={`Schema graph: ${schema.labels.length} labels and ${schema.relationships.length} relationship types. The lists below hold the same information.`} />
}
