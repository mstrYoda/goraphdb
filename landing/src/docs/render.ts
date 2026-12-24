import { Marked, type Tokens } from 'marked'
import readme from '../../../README.md?raw'
import { highlightHTML, type Lang } from '../components/highlight'
import { GITHUB } from '../site'

export type TocItem = { id: string; text: string; depth: number }

const RAW = 'https://raw.githubusercontent.com/mstrYoda/goraphdb/main/'
const BLOB = `${GITHUB}/blob/main/`

const esc = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')

// TOC entries are rendered as React text, so undo Markdown's HTML escaping.
const decode = (s: string) =>
  s.replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, '&')

function slugify(text: string) {
  return text
    .toLowerCase()
    .replace(/<[^>]+>/g, '')
    .replace(/[^\w\s-]/g, '')
    .trim()
    .replace(/\s+/g, '-')
}

function langOf(lang?: string): Lang | null {
  const l = (lang || '').toLowerCase()
  if (l === 'go' || l === 'golang') return 'go'
  if (l === 'cypher') return 'cypher'
  if (l === 'bash' || l === 'sh' || l === 'shell' || l === 'console') return 'bash'
  return null
}

/**
 * Renders the repository README as the docs page. Keeping the README as the
 * single source means the site never drifts from the code.
 */
export function renderDocs(): { html: string; toc: TocItem[] } {
  // Drop the title and the screenshot; the docs page has its own header.
  const source = readme
    .replace(/^# .*\n/, '')
    .replace(/^!\[[^\]]*\]\(assets\/query\.png\)\s*\n/m, '')
    // A text drawing marked `<!-- diagram: name ... -->` becomes an empty slot;
    // Docs.tsx renders the interactive version into it. GitHub shows the text.
    .replace(/^<!-- diagram: ([\w-]+).*-->\n```[^\n]*\n[\s\S]*?\n```$/gm, '<div data-diagram="$1"></div>')

  const toc: TocItem[] = []
  const seen = new Map<string, number>()

  const marked = new Marked({
    gfm: true,
    renderer: {
      heading(this: any, { tokens, depth, text }: Tokens.Heading) {
        const inner = this.parser.parseInline(tokens)
        let id = slugify(text)
        const n = seen.get(id) || 0
        seen.set(id, n + 1)
        if (n) id = `${id}-${n}`
        if (depth === 2 || depth === 3) toc.push({ id, text: decode(inner.replace(/<[^>]+>/g, '')), depth })
        return `<h${depth} id="${id}"><a class="anchor" href="#${id}" aria-hidden="true">#</a>${inner}</h${depth}>\n`
      },
      code({ text, lang }: Tokens.Code) {
        const l = langOf(lang)
        const body = l ? highlightHTML(text, l) : esc(text)
        const label = (lang || 'text').toLowerCase()
        return `<div class="code"><div class="code-head"><span>${esc(label)}</span><button type="button" data-copy>Copy</button></div><pre><code>${body}</code></pre></div>\n`
      },
      image({ href, title, text }: Tokens.Image) {
        const src = /^https?:/.test(href) ? href : RAW + href.replace(/^\.\//, '')
        return `<img src="${src}" alt="${esc(text)}"${title ? ` title="${esc(title)}"` : ''} loading="lazy" />`
      },
      link(this: any, { href, title, tokens }: Tokens.Link) {
        const inner = this.parser.parseInline(tokens)
        let url = href
        let external = /^https?:/.test(href)
        if (!external && !href.startsWith('#')) {
          url = BLOB + href.replace(/^\.\//, '')
          external = true
        }
        return `<a href="${url}"${title ? ` title="${esc(title)}"` : ''}${external ? ' target="_blank" rel="noreferrer"' : ''}>${inner}</a>`
      },
      table(this: any, token: Tokens.Table) {
        const head = token.header.map((c) => `<th>${this.parser.parseInline(c.tokens)}</th>`).join('')
        const rows = token.rows
          .map((r) => `<tr>${r.map((c) => `<td>${this.parser.parseInline(c.tokens)}</td>`).join('')}</tr>`)
          .join('')
        return `<div class="table-wrap"><table><thead><tr>${head}</tr></thead><tbody>${rows}</tbody></table></div>\n`
      },
    },
  })

  const html = marked.parse(source, { async: false }) as string
  return { html, toc }
}
