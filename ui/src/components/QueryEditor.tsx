import CodeMirror from '@uiw/react-codemirror'
import { sql } from '@codemirror/lang-sql'
import { createTheme } from '@uiw/codemirror-themes'
import { tags as t } from '@lezer/highlight'
import { Play, Loader2, Eraser } from 'lucide-react'

interface Props {
  value: string
  onChange: (val: string) => void
  onExecute: () => void
  loading?: boolean
}

const isMac = typeof navigator !== 'undefined' && /Mac|iPhone|iPad/.test(navigator.platform)

export const goraphTheme = createTheme({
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
    { tag: [t.function(t.variableName), t.typeName], color: '#67e3f9' },
    { tag: [t.comment, t.lineComment, t.blockComment], color: '#5b616d', fontStyle: 'italic' },
    { tag: [t.punctuation, t.bracket, t.operator], color: '#9097a4' },
    { tag: [t.propertyName, t.attributeName], color: '#7dd3fc' },
    { tag: t.variableName, color: '#eceef2' },
  ],
})

export default function QueryEditor({ value, onChange, onExecute, loading }: Props) {
  return (
    <div className="card overflow-hidden focus-within:border-slate-700 transition-colors">
      <div className="flex items-center justify-between h-10 px-3 border-b border-slate-800 bg-slate-925/60">
        <div className="flex items-center gap-2">
          <span className="badge border-violet-400/25 bg-violet-400/10 text-violet-300 font-mono">cypher</span>
          <span className="text-[12px] text-slate-500">Query</span>
        </div>
        <div className="flex items-center gap-1.5">
          <button
            type="button"
            onClick={() => onChange('')}
            className="icon-btn w-7 h-7"
            aria-label="Clear editor"
            title="Clear editor"
          >
            <Eraser className="w-3.5 h-3.5" />
          </button>
          <button onClick={onExecute} disabled={loading} className="btn-accent h-7 pl-2.5 pr-2">
            {loading ? (
              <Loader2 className="w-3.5 h-3.5 animate-spin" />
            ) : (
              <Play className="w-3.5 h-3.5 fill-current" />
            )}
            {loading ? 'Running' : 'Run'}
            <span className="ml-1 hidden sm:inline-flex items-center gap-0.5 rounded bg-slate-950/15 px-1 font-mono text-[10px]">
              {isMac ? '⌘' : 'Ctrl'} ↵
            </span>
          </button>
        </div>
      </div>
      <div
        className="py-1"
        onKeyDown={(e) => {
          if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') {
            e.preventDefault()
            onExecute()
          }
        }}
      >
        <CodeMirror
          value={value}
          onChange={onChange}
          minHeight="120px"
          maxHeight="260px"
          theme={goraphTheme}
          extensions={[sql()]}
          placeholder="MATCH (n:Person)-[:FOLLOWS]->(m) RETURN n, m LIMIT 25"
          basicSetup={{
            lineNumbers: true,
            foldGutter: false,
            highlightActiveLine: true,
          }}
        />
      </div>
    </div>
  )
}
