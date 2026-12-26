import { useMemo, useRef } from 'react'
import CodeMirror, { EditorState, EditorView, Prec, keymap, type Extension } from '@uiw/react-codemirror'
import { SQLDialect } from '@codemirror/lang-sql'
import { createTheme } from '@uiw/codemirror-themes'
import { tags as t } from '@lezer/highlight'
import type { Schema } from '../types'

const theme = createTheme({
  theme: 'dark',
  settings: {
    background: 'transparent',
    foreground: '#d5d8df',
    caret: '#67e3f9',
    selection: 'rgba(45, 212, 240, 0.18)',
    selectionMatch: 'rgba(45, 212, 240, 0.10)',
    lineHighlight: 'rgba(255, 255, 255, 0.025)',
    gutterBackground: 'transparent',
    gutterForeground: '#5b616d',
    gutterBorder: 'transparent',
  },
  styles: [
    { tag: [t.keyword, t.operatorKeyword], color: '#c4b5fd' },
    { tag: [t.string, t.special(t.string)], color: '#86efac' },
    { tag: [t.number, t.bool, t.null], color: '#fdba74' },
    { tag: [t.function(t.variableName), t.standard(t.name), t.typeName], color: '#67e3f9' },
    { tag: [t.comment, t.lineComment], color: '#7a808d', fontStyle: 'italic' },
    { tag: [t.punctuation, t.bracket, t.operator], color: '#9097a4' },
    { tag: t.special(t.name), color: '#fdba74' },
    { tag: t.name, color: '#eceef2' },
  ],
})

const KEYWORDS = 'MATCH OPTIONAL WHERE RETURN CREATE MERGE SET REMOVE DELETE DETACH ORDER BY ASC DESC LIMIT SKIP DISTINCT AS AND OR XOR NOT IN IS NULL WITH UNWIND UNION ALL ON CONTAINS STARTS ENDS EXPLAIN PROFILE EXISTS FOREACH CASE WHEN THEN ELSE END'.split(' ')
const FUNCTIONS = 'count sum avg min max collect stDev percentileCont id type labels keys properties startNode endNode nodes relationships length shortestPath coalesce size head last tail range reduce toInteger toFloat toString toLower toUpper trim split replace substring abs round floor ceil sqrt rand timestamp vector vector.similarity.cosine vector.similarity.euclidean search.text search.hybrid'.split(' ')

const cypher = SQLDialect.define({
  keywords: KEYWORDS.join(' ').toLowerCase(),
  builtin: 'count sum avg min max collect stdev percentilecont id type labels keys properties startnode endnode nodes relationships length shortestpath coalesce size head last tail range reduce tointeger tofloat tostring tolower toupper trim split replace substring abs round floor ceil sqrt rand timestamp vector similarity cosine euclidean search hybrid',
  types: '',
  specialVar: '$',
  slashComments: true,
  doubleQuotedStrings: true,
  backslashEscapes: true,
  operatorChars: '*+-%<>!=&|~^/',
})

const editorLook = EditorView.theme({
  '.cm-tooltip': { background: '#131519', border: '1px solid #363a43', borderRadius: '8px', overflow: 'hidden' },
  '.cm-tooltip-autocomplete > ul': { fontFamily: '"Geist Mono Variable", monospace', fontSize: '12px' },
  '.cm-tooltip-autocomplete > ul > li[aria-selected]': { background: '#23262d', color: '#fff' },
})

/** Suggests labels after ":", types inside "[:", properties after ".", else keywords. */
function completions(schema: Schema | null) {
  const props = new Map<string, string>()
  for (const l of schema?.labels ?? []) for (const p of l.properties) if (!props.has(p.name)) props.set(p.name, p.types.join(' or '))
  for (const v of schema?.vectors ?? []) props.set(v.property, `vector, ${v.dimensions}`)
  const labels = (schema?.labels ?? []).map((l) => ({ label: l.name, type: 'class', detail: 'label' }))
  const types = (schema?.relationships ?? []).map((r) => ({ label: r.type, type: 'type', detail: 'relationship' }))
  const names = [...props].map(([label, detail]) => ({ label, detail, type: 'property' }))
  const words = [...KEYWORDS.map((k) => ({ label: k, type: 'keyword', boost: 1 })), ...FUNCTIONS.map((f) => ({ label: f, type: 'function', apply: `${f}(` }))]
  return (ctx: any) => {
    const rel = ctx.matchBefore(/\[\w*:[\w|]*/)
    if (rel) return { from: ctx.matchBefore(/\w*$/)?.from ?? ctx.pos, options: types }
    const lab = ctx.matchBefore(/(\(\w*|\b\w+|\)):\w*/)
    if (lab) return { from: ctx.matchBefore(/\w*$/)?.from ?? ctx.pos, options: labels }
    const prop = ctx.matchBefore(/\b[A-Za-z_]\w*\.\w*/)
    if (prop) return { from: ctx.matchBefore(/\w*$/)?.from ?? ctx.pos, options: names }
    const word = ctx.matchBefore(/\w+/)
    return word || ctx.explicit ? { from: word?.from ?? ctx.pos, options: words } : null
  }
}

// A new object on every render would reset the editor on every keystroke.
const SETUP = { foldGutter: false }

interface Props {
  value: string
  onChange: (v: string) => void
  onRun: () => void
  schema: Schema | null
}

export default function QueryEditor({ value, onChange, onRun, schema }: Props) {
  const run = useRef(onRun)
  run.current = onRun
  const extensions = useMemo<Extension[]>(
    () => {
      // The library recognizes a source by identity: create it once.
      const data = [{ autocomplete: completions(schema), commentTokens: { line: '//' } }]
      return [
      cypher.language,
      EditorState.languageData.of(() => data),
      Prec.highest(keymap.of([{ key: 'Mod-Enter', run: () => (run.current(), true) }])),
      EditorView.lineWrapping,
      EditorView.contentAttributes.of({ 'aria-label': 'Cypher query' }),
      editorLook,
      ]
    },
    [schema],
  )
  return (
    <CodeMirror value={value} onChange={onChange} minHeight="120px" maxHeight="300px" theme={theme} extensions={extensions} placeholder="MATCH (n:Person)-[:FOLLOWS]->(m) RETURN n, m LIMIT 25" basicSetup={SETUP} />
  )
}
