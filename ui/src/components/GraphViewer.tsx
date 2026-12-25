import { useRef, useEffect, useCallback, useState, useMemo } from 'react'
import cytoscape from 'cytoscape'
import { ZoomIn, ZoomOut, Maximize2, RefreshCw, X, Share2 } from 'lucide-react'
import type { GraphVizNode, GraphVizEdge } from '../types'

interface Props {
  nodes: GraphVizNode[]
  edges: GraphVizEdge[]
  onNodeClick?: (nodeId: number) => void
}

// Categorical palette tuned for a near-black canvas (all ≥ 3:1 vs #08090b).
const PALETTE = ['#2dd4f0', '#a78bfa', '#34d399', '#fbbf24', '#f472b6', '#60a5fa', '#fb923c', '#a3e635']

/** What a node is: its labels or, without any, its property names. */
function kindOf(n: GraphVizNode): string {
  if (n.labels?.length) return ':' + n.labels.join(':')
  return Object.keys(n.props ?? {}).sort().join(',')
}

const taken = new Map<string, number>()

/**
 * The color of a kind of node. It is the same on every page. Kinds share a
 * color only when there are more of them than colors.
 */
export function colorOf(labels: string[] | undefined, key: string): string {
  const kind = labels?.length ? ':' + labels.join(':') : key
  let i = taken.get(kind)
  if (i === undefined) {
    i = hash(kind) % PALETTE.length
    const used = new Set(taken.values())
    if (used.size < PALETTE.length) while (used.has(i)) i = (i + 1) % PALETTE.length
    taken.set(kind, i)
  }
  return PALETTE[i]
}

function hash(s: string): number {
  let h = 2166136261
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i)
    h = Math.imul(h, 16777619)
  }
  return h >>> 0
}

function layoutFor(count: number): cytoscape.LayoutOptions {
  if (count > 150) return { name: 'grid', padding: 40, avoidOverlap: true } as any
  return {
    name: 'cose',
    animate: 'end', // a layout that runs while it is shown fails when the page is left
    animationDuration: 500,
    randomize: true,
    padding: 48,
    nodeRepulsion: () => 120000,
    nodeOverlap: 24,
    idealEdgeLength: () => 90,
    edgeElasticity: () => 80,
    gravity: 40,
    numIter: 1500,
    componentSpacing: 80,
  } as any
}

export default function GraphViewer({ nodes, edges, onNodeClick }: Props) {
  const click = useRef(onNodeClick)
  click.current = onNodeClick
  const containerRef = useRef<HTMLDivElement>(null)
  const cyRef = useRef<cytoscape.Core | null>(null)
  const [selected, setSelected] = useState<GraphVizNode | null>(null)

  const nodeById = useMemo(() => new Map(nodes.map((n) => [String(n.id), n])), [nodes])

  const legend = useMemo(() => {
    const seen = new Map<string, { color: string; sample: string; count: number }>()
    for (const n of nodes) {
      const k = kindOf(n)
      const entry = seen.get(k)
      if (entry) entry.count++
      else
        seen.set(k, {
          color: colorOf(n.labels, k),
          sample: n.labels?.length ? n.labels.join(' ') : k ? k.split(',').slice(0, 3).join(' · ') : 'no properties',
          count: 1,
        })
    }
    return [...seen.values()].sort((a, b) => b.count - a.count).slice(0, 5)
  }, [nodes])

  const buildElements = useCallback((): cytoscape.ElementDefinition[] => {
    const degree = new Map<string, number>()
    for (const e of edges) {
      degree.set(String(e.from), (degree.get(String(e.from)) || 0) + 1)
      degree.set(String(e.to), (degree.get(String(e.to)) || 0) + 1)
    }
    const els: cytoscape.ElementDefinition[] = []
    for (const n of nodes) {
      const d = degree.get(String(n.id)) || 0
      els.push({
        data: {
          id: String(n.id),
          label: n.label || `#${n.id}`,
          color: colorOf(n.labels, kindOf(n)),
          size: Math.min(22 + Math.sqrt(d) * 6, 54),
        },
      })
    }
    for (const e of edges) {
      els.push({
        data: { id: `e${e.id}`, source: String(e.from), target: String(e.to), label: e.label },
      })
    }
    return els
  }, [nodes, edges])

  useEffect(() => {
    if (!containerRef.current) return
    cyRef.current?.destroy()
    setSelected(null)

    const elements = buildElements()
    if (elements.length === 0) {
      cyRef.current = null
      return
    }

    const cy = cytoscape({
      container: containerRef.current,
      motionBlur: false,
      elements,
      minZoom: 0.15,
      maxZoom: 3,
      wheelSensitivity: 0.25,
      layout: layoutFor(nodes.length),
      style: [
        {
          selector: 'node',
          style: {
            'background-color': 'data(color)',
            'background-opacity': 0.18,
            'border-color': 'data(color)',
            'border-width': 1.5,
            width: 'data(size)',
            height: 'data(size)',
            label: 'data(label)',
            color: '#d5d8df',
            'font-family': 'Geist Variable, system-ui, sans-serif',
            'font-size': 12,
            'font-weight': 500,
            'text-valign': 'bottom',
            'text-margin-y': 6,
            'text-outline-color': '#08090b',
            'text-outline-width': 2,
            'transition-property': 'background-opacity, border-width, opacity',
            'transition-duration': 150,
          } as any,
        },
        {
          selector: 'edge',
          style: {
            width: 1.25,
            'line-color': '#363a43',
            'target-arrow-color': '#5b616d',
            'target-arrow-shape': 'triangle',
            'arrow-scale': 0.8,
            'curve-style': 'bezier',
            label: '',
            'font-family': 'Geist Mono Variable, ui-monospace, monospace',
            'font-size': 9,
            color: '#7a808d',
            'text-rotation': 'autorotate',
            'text-background-color': '#08090b',
            'text-background-opacity': 1,
            'text-background-padding': 2,
            'transition-property': 'line-color, opacity',
            'transition-duration': 150,
          } as any,
        },
        { selector: '.faded', style: { opacity: 0.18 } },
        {
          selector: 'node.hl',
          style: { 'background-opacity': 0.35, 'border-width': 2.5 } as any,
        },
        {
          selector: 'edge.hl',
          style: { label: 'data(label)', 'line-color': '#67e3f9', 'target-arrow-color': '#67e3f9', color: '#b3b8c3', width: 1.75 } as any,
        },
        {
          selector: 'node:selected',
          style: { 'background-opacity': 0.5, 'border-width': 3, 'border-color': '#ffffff' } as any,
        },
        { selector: 'node:active', style: { 'overlay-opacity': 0 } as any },
      ],
    })

    // Keep small results readable: never auto-fit beyond 1.4x.
    cy.on('layoutstop', () => {
      if (cy.zoom() > 1.4) {
        cy.zoom(1.4)
        cy.center()
      }
    })

    const highlight = (node: cytoscape.NodeSingular) => {
      const hood = node.closedNeighborhood()
      cy.elements().addClass('faded')
      hood.removeClass('faded').addClass('hl')
    }
    const clear = () => cy.elements().removeClass('faded hl')

    cy.on('mouseover', 'node', (evt) => highlight(evt.target))
    cy.on('mouseout', 'node', clear)
    cy.on('tap', 'node', (evt) => {
      const id = evt.target.id()
      setSelected(nodeById.get(id) || null)
      const num = parseInt(id, 10)
      if (!isNaN(num)) click.current?.(num)
    })
    cy.on('tap', (evt) => {
      if (evt.target === cy) setSelected(null)
    })

    cyRef.current = cy
    return () => {
      cy.elements().stop()
      cy.destroy()
      cyRef.current = null
    }
  }, [buildElements, nodes.length, nodeById])

  const zoomBy = (f: number) => {
    const cy = cyRef.current
    if (!cy) return
    cy.animate({ zoom: { level: cy.zoom() * f, renderedPosition: { x: cy.width() / 2, y: cy.height() / 2 } } } as any, { duration: 150 })
  }

  if (nodes.length === 0) {
    return (
      <div className="w-full h-full min-h-[400px] rounded-xl border border-slate-800 canvas-dots grid place-items-center">
        <div className="text-center">
          <Share2 className="w-6 h-6 mx-auto text-slate-600" />
          <p className="mt-2 text-sm text-slate-400">No graph data to display</p>
          <p className="text-xs text-slate-600 mt-1">Return nodes or relationships to see them here.</p>
        </div>
      </div>
    )
  }

  return (
    <div className="relative w-full h-full min-h-[400px] rounded-xl border border-slate-800 overflow-hidden canvas-dots">
      <div ref={containerRef} className="absolute inset-0" />

      {/* Toolbar */}
      <div className="absolute top-3 right-3 flex items-center gap-0.5 p-0.5 rounded-lg border border-slate-800 bg-slate-900/85 backdrop-blur">
        <button className="icon-btn w-7 h-7" onClick={() => zoomBy(1.25)} aria-label="Zoom in" title="Zoom in">
          <ZoomIn className="w-3.5 h-3.5" />
        </button>
        <button className="icon-btn w-7 h-7" onClick={() => zoomBy(0.8)} aria-label="Zoom out" title="Zoom out">
          <ZoomOut className="w-3.5 h-3.5" />
        </button>
        <button className="icon-btn w-7 h-7" onClick={() => cyRef.current?.animate({ fit: { eles: cyRef.current.elements(), padding: 40 } } as any, { duration: 200 })} aria-label="Fit to screen" title="Fit to screen">
          <Maximize2 className="w-3.5 h-3.5" />
        </button>
        <button className="icon-btn w-7 h-7" onClick={() => cyRef.current?.layout(layoutFor(nodes.length)).run()} aria-label="Re-run layout" title="Re-run layout">
          <RefreshCw className="w-3.5 h-3.5" />
        </button>
      </div>

      {/* Legend */}
      <div className="absolute bottom-3 left-3 flex flex-col gap-1 p-2.5 rounded-lg border border-slate-800 bg-slate-900/85 backdrop-blur max-w-[260px]">
        <div className="font-mono text-[10px] text-slate-500 mb-0.5">
          {nodes.length} {nodes.length === 1 ? 'node' : 'nodes'} · {edges.length} {edges.length === 1 ? 'relationship' : 'relationships'}
        </div>
        {legend.map((l) => (
          <div key={l.sample} className="flex items-center gap-2 text-[11px] text-slate-400">
            <span className="w-2 h-2 rounded-full flex-shrink-0" style={{ background: l.color }} />
            <span className="truncate font-mono">{l.sample}</span>
            <span className="ml-auto pl-2 text-slate-600 tabular-nums">{l.count}</span>
          </div>
        ))}
      </div>

      {/* Inspector */}
      {selected && (
        <div className="absolute top-3 left-3 w-72 max-h-[calc(100%-24px)] overflow-auto rounded-xl border border-slate-800 bg-slate-900/90 backdrop-blur shadow-2xl animate-fade-up">
          <div className="flex items-center justify-between px-3.5 py-2.5 border-b border-slate-800">
            <div className="min-w-0">
              <div className="text-[13px] font-medium text-white truncate">{selected.label || `Node ${selected.id}`}</div>
              <div className="font-mono text-[11px] text-slate-500 truncate">id {selected.id}{selected.labels?.map((l) => ` · ${l}`)}</div>
            </div>
            <button className="icon-btn w-7 h-7" onClick={() => setSelected(null)} aria-label="Close inspector">
              <X className="w-3.5 h-3.5" />
            </button>
          </div>
          <dl className="p-3.5 space-y-2">
            {Object.entries(selected.props || {}).map(([k, v]) => (
              <div key={k} className="grid grid-cols-[96px_1fr] gap-2 text-[12px]">
                <dt className="font-mono text-slate-500 truncate">{k}</dt>
                <dd className="font-mono text-slate-200 break-all">
                  {typeof v === 'object' ? JSON.stringify(v) : String(v)}
                </dd>
              </div>
            ))}
            {Object.keys(selected.props || {}).length === 0 && (
              <p className="text-xs text-slate-500">No properties</p>
            )}
          </dl>
        </div>
      )}
    </div>
  )
}
