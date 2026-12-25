/** Cypher helpers. Values always travel as parameters; names cannot, so they are checked. */

const NAME = /^[A-Za-z_][A-Za-z0-9_]*$/

export const isName = (s: string) => NAME.test(s)

export function checkName(s: string, what: string): string {
  const v = s.trim()
  if (!isName(v)) throw new Error(`${what} "${v}" must start with a letter and contain only letters, digits and _`)
  return v
}

/** Parses the parameter box. Empty means none. */
export function parseParams(text: string): Record<string, unknown> | undefined {
  if (!text.trim()) return undefined
  let v: unknown
  try {
    v = JSON.parse(text)
  } catch (e) {
    throw new Error(`Parameters are not valid JSON: ${(e as Error).message}`)
  }
  if (v === null || typeof v !== 'object' || Array.isArray(v)) throw new Error('Parameters must be a JSON object, such as {"name": "Alice"}')
  return v as Record<string, unknown>
}

/** Names of the $parameters a statement uses, ignoring strings and comments. */
export function usedParams(query: string): string[] {
  const code = query.replace(/'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|\/\/[^\n]*/g, ' ')
  return [...new Set([...code.matchAll(/\$([A-Za-z_]\w*)/g)].map((m) => m[1]))]
}

/** Reads what someone typed as a property value: JSON if it is JSON, else text. */
export function parseValue(text: string): unknown {
  const t = text.trim()
  if (/^(-?\d+(\.\d+)?([eE][+-]?\d+)?|true|false|null)$/.test(t) || /^[[{"]/.test(t)) {
    try {
      return JSON.parse(t)
    } catch {
      return text
    }
  }
  return text
}

export function toCSV(columns: string[], rows: Record<string, unknown>[]): string {
  const cell = (v: unknown) => {
    const s = v === null || v === undefined ? '' : typeof v === 'object' ? JSON.stringify(v) : String(v)
    return /[",\r\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s
  }
  return [columns.map(cell).join(','), ...rows.map((r) => columns.map((c) => cell(r[c])).join(','))].join('\r\n') + '\r\n'
}

export function withMode(query: string, mode: 'EXPLAIN' | 'PROFILE'): string {
  return `${mode} ${query.replace(/^\s*(EXPLAIN|PROFILE)\s+/i, '').trim()}`
}
