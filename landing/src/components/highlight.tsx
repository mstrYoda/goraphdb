import type { ReactNode } from 'react'

export type Lang = 'go' | 'cypher' | 'bash'

const KW: Record<Lang, RegExp> = {
  go: /^(package|import|func|return|if|else|err|nil|defer|for|range|var|const|type|struct|interface|map|go|true|false|:=)$/,
  cypher: /^(MATCH|OPTIONAL|WHERE|RETURN|CREATE|MERGE|SET|DELETE|DETACH|ORDER|BY|DESC|ASC|LIMIT|SKIP|AND|OR|NOT|ON|AS|EXPLAIN|PROFILE|WITH|UNWIND|IN|IS|NULL|UNION|ALL|CASE|WHEN|THEN|ELSE|END|DISTINCT|REMOVE|CALL)$/i,
  bash: /^(go|docker|curl|run|get|cd|export|npm|kubectl|make)$/,
}

// One regex that tokenizes comments, strings, numbers, words and the rest.
const TOKEN = /(\/\/[^\n]*|#[^\n]*|"(?:[^"\\\n]|\\.)*"|`[^`]*`|'(?:[^'\\\n]|\\.)*'|\b\d+(?:\.\d+)?\b|[A-Za-z_][\w]*|:=|\s+|.)/g

/** Splits code into [text, className] pairs. */
function tokenize(code: string, lang: Lang): [string, string][] {
  const out: [string, string][] = []
  let m: RegExpExecArray | null
  let prev = ''
  const re = new RegExp(TOKEN.source, 'g')
  while ((m = re.exec(code))) {
    const t = m[0]
    let cls = ''
    if ((lang !== 'bash' && t.startsWith('//')) || (lang === 'bash' && t.startsWith('#'))) cls = 'tok-c'
    else if (lang !== 'bash' && t.startsWith('#')) cls = ''
    else if (/^["'`]/.test(t)) cls = 'tok-s'
    else if (/^\d/.test(t)) cls = 'tok-n'
    else if (KW[lang].test(t)) cls = 'tok-k'
    else if (lang === 'bash' && prev === '-' && /^[A-Za-z]/.test(t)) cls = 'tok-p'
    else if (/^[A-Za-z_]/.test(t) && code[re.lastIndex] === '(') cls = 'tok-f'
    else if (lang === 'cypher' && /^[A-Za-z_]/.test(t) && (prev === ':' || prev === '.')) cls = prev === ':' ? 'tok-f' : 'tok-p'
    else if (lang === 'go' && /^[A-Z]/.test(t) && prev === '.') cls = 'tok-f'
    // A '#' outside bash isn't a comment: emit just that char and continue after it.
    if (lang !== 'bash' && t.startsWith('#') && t.length > 1) {
      out.push(['#', ''])
      re.lastIndex = m.index + 1
      prev = '#'
      continue
    }
    out.push([t, cls])
    if (!/^\s+$/.test(t)) prev = t
  }
  return out
}

/** Tiny, dependency-free syntax highlighter for the snippets on this site. */
export function highlight(code: string, lang: Lang): ReactNode[] {
  return tokenize(code, lang).map(([t, cls], i) => (cls ? <span key={i} className={cls}>{t}</span> : t))
}

const esc = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')

/** Same highlighter, producing an HTML string (used for rendered Markdown). */
export function highlightHTML(code: string, lang: Lang): string {
  return tokenize(code, lang)
    .map(([t, cls]) => (cls ? `<span class="${cls}">${esc(t)}</span>` : esc(t)))
    .join('')
}
