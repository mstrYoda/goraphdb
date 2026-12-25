// Drives the built console in headless Chrome against a real server.
//
//   npm run build && node test/console.mjs [directory for screenshots]
//
// Needs Go and Chrome or Chromium ($CHROME names another binary).
import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

const root = path.resolve(import.meta.dirname, '../..')
const shots = process.argv[2]
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'goraphdb-console-'))
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
const kids = []
const start = (bin, args) => {
  const p = spawn(bin, args, { stdio: ['ignore', 'pipe', 'pipe'] })
  p.log = ''
  p.stdout.on('data', (d) => (p.log += d))
  p.stderr.on('data', (d) => (p.log += d))
  kids.push(p)
  return p
}
async function until(what, f, ms = 10_000) {
  let last
  for (const end = Date.now() + ms; Date.now() < end; await sleep(50)) {
    try {
      if ((last = await f())) return last
    } catch (e) {
      last = e
    }
  }
  throw new Error(`timeout: ${what} (last: ${last})`)
}

let cdp
const problems = []
async function main() {
  const bin = path.join(tmp, 'graphdb-ui')
  execFileSync('go', ['build', '-o', bin, './cmd/graphdb-ui'], { cwd: root, stdio: 'inherit' })
  const crypto = await import('node:crypto')
  const tokens = { reader: 'read', admin: 'admin' }
  const secret = Object.fromEntries(Object.keys(tokens).map((n) => [n, 'gdb_' + crypto.randomBytes(32).toString('base64url')]))
  const file = path.join(tmp, 'tokens.json')
  fs.writeFileSync(file, JSON.stringify({ tokens: Object.entries(tokens).map(([name, role]) => ({ name, role, sha256: crypto.createHash('sha256').update(secret[name]).digest('hex') })) }), { mode: 0o600 })
  const port = 17474 + (process.pid % 1000)
  const base = `http://127.0.0.1:${port}`
  const server = start(bin, ['-db', path.join(tmp, 'db'), '-addr', `127.0.0.1:${port}`, '-ui', path.join(root, 'ui/dist'), '-auth-file', file, '-slow-query-ms', '0.000001', '-backup-dir', path.join(tmp, 'backups')])
  await until('server', async () => {
    if (server.exitCode !== null) throw new Error(server.log)
    return (await fetch(base + '/api/health')).ok
  })
  const q = async (query, params) => {
    const r = await fetch(base + '/api/cypher', { method: 'POST', headers: { Authorization: `Bearer ${secret.admin}` }, body: JSON.stringify({ query, params }) })
    assert.equal(r.status, 200, `${query}: ${await r.clone().text()}`)
    return r.json()
  }
  const people = ['Ada', 'Ben', 'Cleo', 'Dan', 'Eve', 'Finn', 'Gus', 'Hana']
  for (const [i, name] of people.entries()) await q('CREATE (p:Person {name: $name, age: $age})', { name, age: 20 + i * 3 })
  for (const [i, city] of ['Oslo', 'Rome'].entries()) await q('CREATE (c:City {name: $city, rank: $i})', { city, i })
  for (let i = 0; i < 8; i++) await q('MATCH (a:Person {name: $a}), (b:Person {name: $b}), (c:City {name: $c}) CREATE (a)-[:FOLLOWS]->(b) CREATE (a)-[:LIVES_IN]->(c)', { a: people[i], b: people[(i + 3) % 8], c: i % 2 ? 'Oslo' : 'Rome' }).catch(async () => {
    await q('MATCH (a:Person {name: $a}), (b:Person {name: $b}) CREATE (a)-[:FOLLOWS]->(b)', { a: people[i], b: people[(i + 3) % 8] })
    await q('MATCH (a:Person {name: $a}), (c:City {name: $c}) CREATE (a)-[:LIVES_IN]->(c)', { a: people[i], c: i % 2 ? 'Oslo' : 'Rome' })
  })
  await q('MATCH (p:Person {name: "Ada"}) SET p.embedding = vector([0.1, 0.2, 0.3])')

  const chrome = process.env.CHROME || ['/Applications/Google Chrome.app/Contents/MacOS/Google Chrome', '/usr/bin/google-chrome', '/usr/bin/chromium', '/usr/bin/chromium-browser'].find((p) => fs.existsSync(p))
  assert.ok(chrome, 'Chrome not found; set $CHROME')
  const browser = start(chrome, ['--headless=new', '--disable-gpu', '--no-first-run', '--remote-debugging-port=0', `--user-data-dir=${tmp}/chrome`, ...(process.env.CI ? ['--no-sandbox'] : []), 'about:blank'])
  const dbg = await until('Chrome', () => /127\.0\.0\.1:(\d+)/.exec(browser.log)?.[1], 30_000)
  const tab = await (await fetch(`http://127.0.0.1:${dbg}/json/new?about:blank`, { method: 'PUT' })).json()
  const ws = new WebSocket(tab.webSocketDebuggerUrl)
  await new Promise((r) => (ws.onopen = r))
  let id = 0
  const waiting = new Map()
  cdp = (method, params = {}) => new Promise((done, fail) => {
    waiting.set(++id, (m) => (m.error ? fail(new Error(m.error.message)) : done(m.result)))
    ws.send(JSON.stringify({ id, method, params }))
  })
  ws.onmessage = (e) => {
    const m = JSON.parse(e.data)
    if (m.id) return waiting.get(m.id)?.(m)
    if (m.method === 'Runtime.exceptionThrown') problems.push(m.params.exceptionDetails.exception?.description ?? m.params.exceptionDetails.text)
    if (m.method === 'Runtime.consoleAPICalled' && m.params.type === 'error') problems.push(m.params.args.map((a) => a.value ?? a.description).join(' '))
    if (m.method === 'Log.entryAdded' && m.params.entry.level === 'error' && !/status of (400|401|403|404)/.test(m.params.entry.text)) problems.push(m.params.entry.text)
  }
  for (const d of ['Runtime', 'Page', 'Log']) await cdp(d + '.enable')
  const js = async (expression) => {
    const r = await cdp('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true })
    if (r.exceptionDetails) throw new Error(r.exceptionDetails.exception?.description ?? 'evaluation failed')
    return r.result.value
  }
  const size = (width, height) => cdp('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: width < 600 })
  const see = (text, ms) => until(`text "${text}"`, () => js(`document.body.innerText.toLowerCase().includes(${JSON.stringify(text.toLowerCase())})`), ms).catch(async (e) => { throw new Error(`${e.message}\n--- page ---\n${(await js('document.body.innerText')).slice(0, 1500)}`) })
  const open = async (p, text) => { await cdp('Page.navigate', { url: base + p }); await see(text) }
  const el = (sel, text) => `[...document.querySelectorAll(${JSON.stringify(sel)})].filter(e => e.offsetParent !== null || e.closest('dialog')).find(e => ${text === undefined ? 'true' : `(e.innerText?.trim() || e.getAttribute('aria-label') || '').startsWith(${JSON.stringify(text)}) || e.getAttribute('aria-label') === ${JSON.stringify(text)}`})`
  const click = async (sel, text) => {
    await until(`${sel} "${text ?? ''}"`, () => js(`(() => { const e = ${el(sel, text)}; if (!e || e.disabled) return false; e.scrollIntoView({ block: 'nearest' }); e.focus?.(); e.click(); return true })()`))
  }
  const type = async (sel, value, text) => {
    await until(sel, () => js(`(() => { const e = ${el(sel, text)}; if (!e) return false; e.focus(); e.select?.(); return true })()`))
    await cdp('Input.insertText', { text: value })
  }
  const key = async (k, code, modifiers = 0) => { for (const t of ['rawKeyDown', 'keyUp']) await cdp('Input.dispatchKeyEvent', { type: t, key: k, code: k.length === 1 ? 'Key' + k.toUpperCase() : k, windowsVirtualKeyCode: code, modifiers }) }
  const query = async (text) => {
    await js(`document.querySelector('.cm-content').focus()`)
    await cdp('Input.dispatchKeyEvent', { type: 'rawKeyDown', key: 'a', code: 'KeyA', windowsVirtualKeyCode: 65, modifiers: process.platform === 'darwin' ? 4 : 2, commands: ['selectAll'] })
    await cdp('Input.insertText', { text })
  }
  const shot = async (name) => {
    if (!shots) return
    await sleep(700)
    fs.mkdirSync(shots, { recursive: true })
    fs.writeFileSync(path.join(shots, name + '.png'), Buffer.from((await cdp('Page.captureScreenshot', { format: 'png' })).data, 'base64'))
  }
  const step = async (name, f) => { const t = Date.now(); await f(); console.log(`ok  ${name} (${Date.now() - t} ms)`) }

  await cdp('Emulation.setFocusEmulationEnabled', { enabled: true })
  await size(1440, 900)
  await step('sign-in refuses a wrong token and accepts a right one', async () => {
    await open('/dashboard', 'Access token')
    await shot('login')
    await type('#token', 'gdb_wrong')
    await click('button', 'Sign in')
    await see('does not accept this token')
    await type('#token', secret.reader)
    await click('button', 'Sign in')
    await see('Reads per second')
    assert.equal(await js(`Object.values(localStorage).join().includes('gdb_')`), false, 'the token must not be stored for good')
  })
  await step('a read token sees no query texts and cannot write', async () => {
    await open('/queries', 'cannot see query statistics')
    await open('/schema?tab=indexes', 'Property indexes')
    assert.equal(await js(`!!${el('button', 'Create')}`), false)
    await open('/settings', 'Only an admin token')
    await open('/query', 'read-only')
    await query('CREATE (n:Nope) RETURN n')
    await key('Enter', 13, process.platform === 'darwin' ? 4 : 2)
    await see('Query failed')
    await click('button', 'Sign out')
    await see('Access token')
  })
  await step('overview', async () => {
    await type('#token', secret.admin)
    await click('button', 'Sign in')
    await open('/dashboard', 'Where the time goes')
    await see('CREATE (p:Person')
    await until('history', () => js(`!!document.querySelector('figure svg[role=img] path[d*=L]')`), 15_000)
    await shot('overview')
  })
  await step('editor: graph, table, parameters, plan, errors, export', async () => {
    await open('/query', 'Editor')
    await query('MATCH (a:Person)-[:FOLLOWS]->(b) RETURN a, b')
    await key('Enter', 13, process.platform === 'darwin' ? 4 : 2)
    await see('8 rows')
    await until('graph', () => js(`document.querySelectorAll('canvas').length > 0`))
    await see('Person')
    await shot('editor-graph')
    await query('MATCH (n:Person {name: $name}) RETURN n.name, n.age')
    await see('Parameters')
    await type('textarea', '{"name": "Cleo"}')
    await click('button', 'Run')
    await see('26')
    await click('button', 'Profile')
    await see('ProduceResults')
    await shot('editor-plan')
    await query('MATCH (n RETURN')
    await click('button', 'Run')
    await see('Query failed')
    await query('MATCH (n:Person) RETURN n.name, n.age ORDER BY n.age')
    await click('button', 'Run')
    await see('Hana')
    await shot('editor-table')
    await click('button', 'Save')
    await type('dialog input', 'People by age')
    await click('dialog button', 'Save')
    await see('Saved “People by age”')
  })
  await step('editor suggests labels of the graph', async () => {
    await query('MATCH (n:Pe')
    await cdp('Input.dispatchKeyEvent', { type: 'keyDown', key: 'r', code: 'KeyR', windowsVirtualKeyCode: 82, text: 'r' })
    await until('suggestion', () => js(`!!document.querySelector('.cm-tooltip-autocomplete')?.innerText.includes('Person')`))
    await shot('editor-complete')
    await key('Escape', 27)
  })
  await step('command palette', async () => {
    await key('k', 75, process.platform === 'darwin' ? 4 : 2)
    await see('Saved queries')
    await type('dialog input', 'city')
    await until('only the label', () => js(`document.querySelectorAll('[role=option]').length === 1`))
    await shot('palette')
    await key('Enter', 13)
    await see('Oslo')
    assert.match(await js('location.search'), /label=City/)
  })
  await step('explorer: create, edit, connect, delete', async () => {
    await open('/explorer?label=Person', 'Ada')
    await click('main button', 'Ada')
    await see('id ')
    await shot('explorer')
    await click('button', 'New')
    await type('dialog input', 'Person')
    await type('dialog input', 'Zoe', 'Property value')
    await click('dialog button', 'Create')
    await until('node page', () => js(`document.querySelector('main section h2')?.innerText === 'Zoe'`))
    await click('button', 'Property')
    await type('dialog input', 'age')
    await type('dialog textarea', '41')
    await click('dialog button', 'Save')
    await see('Saved age')
    assert.equal((await q('MATCH (n:Person {name: "Zoe"}) RETURN n.age AS a')).rows[0].a, 41)
    await click('button', 'Edit age')
    await click('dialog button', 'Remove property')
    await click('dialog button', 'Remove')
    await see('Removed age')
    assert.equal((await q('MATCH (n:Person {name: "Zoe"}) RETURN n.age AS a')).rows[0].a, null)
    await click('button', 'Connect')
    await type('dialog input[name=type]', 'FOLLOWS')
    await type('dialog input[name=to]', '1')
    await click('dialog button', 'Connect')
    await see('Relationship created')
    await click('button', 'Delete node')
    await see('and its relationship are deleted')
    await click('dialog button', 'Delete node')
    await see('Deleted node')
    assert.equal((await q('MATCH (n:Person) RETURN count(n) AS c')).rows[0].c, 8)
  })
  await step('schema, indexes and constraints', async () => {
    await open('/schema', 'LIVES_IN')
    await see('3 dimensions')
    await shot('schema')
    await click('[role=tab]', 'Indexes')
    await type('input', 'name', 'Property')
    await click('button', 'Create')
    await see('Index created')
    await until('index listed', () => js(`!!${el('button', 'Drop index name')}`))
    await click('button', 'Drop index name')
    await shot('confirm')
    await click('dialog button', 'Drop index')
    await see('Dropped the index')
    await type('input', 'Person', 'Label')
    await type('input', 'name', 'Unique property')
    await js(`${el('input', 'Unique property')}.form.requestSubmit()`)
    await see('Person.name')
    await shot('indexes')
  })
  await step('statistics, slow queries and their details', async () => {
    await open('/queries', 'Total time')
    await click('tbody button', 'CREATE (p:Person')
    await see('Share of all time')
    await shot('query-details')
    await open('/queries?tab=slow', 'Statements that took longer')
    await see('admin')
    await shot('slow')
  })
  await step('a running query is listed and can be stopped', async () => {
    for (let i = 0; i < 6000; i += 500) await Promise.all(Array.from({ length: 500 }, (_, k) => q('CREATE (n:Big {v: $v})', { v: i + k })))
    const slow = fetch(base + '/api/cypher', { method: 'POST', headers: { Authorization: `Bearer ${secret.reader}` }, body: JSON.stringify({ query: 'MATCH (a:Big), (b:Big) WHERE a.v < b.w RETURN a.v' }) })
    await open('/queries?tab=running', 'MATCH (a:Big)')
    await see('reader')
    await shot('running')
    await click('main button', 'Stop')
    await click('dialog button', 'Stop query')
    const r = await slow
    assert.equal(r.status, 400)
    assert.match((await r.json()).error, /stopped by an administrator/)
    await see('Nothing is running')
  })
  await step('metrics with a shared crosshair and tables', async () => {
    await open('/monitoring', 'Read latency')
    await until('chart', () => js(`document.querySelectorAll('figure').length >= 12`))
    await until('points', () => js(`document.querySelectorAll('figure svg[role=img] path[d*=L]').length > 5`), 15_000)
    await js(`document.querySelector('figure svg[role=img]').focus()`)
    await key('ArrowLeft', 37)
    await until('crosshairs', () => js(`document.querySelectorAll('figure svg[role=img] circle').length > 8`))
    await shot('metrics')
    await click('button', 'Show Throughput as a table')
    await see('Time')
  })
  await step('settings change the running server', async () => {
    await open('/settings', 'Slow-query threshold')
    await type('input[type=number]', '250')
    await click('button', 'Apply')
    await see('changed')
    const s = await (await fetch(base + '/api/settings', { headers: { Authorization: `Bearer ${secret.admin}` } })).json()
    assert.equal(s.slow_query_ms, 250)
    await click('button', 'Compact')
    await see('Compact the database file?')
    await click('dialog button', 'Compact')
    await see('Gave ')
    await shot('settings')
    await open('/cluster', 'One server')
    await shot('cluster')
  })
  await step('backups: make one, download one, restore it', async () => {
    await open('/settings', 'No backups yet')
    await click('button', 'Back up now')
    await see('.gdbackup')
    await js('delete window.showSaveFilePicker; delete Window.prototype.showSaveFilePicker; window.showSaveFilePicker = undefined')
    const saved = path.join(tmp, 'saved')
    fs.mkdirSync(saved)
    await cdp('Browser.setDownloadBehavior', { behavior: 'allow', downloadPath: saved })
    await until('button enabled', () => js(`!(${el('button', 'Download backup')})?.disabled`))
    await click('button', 'Download backup')
    await see('Saved a backup of')
    const file = await until('the file', () => fs.readdirSync(saved).find((f) => f.endsWith('.gdbackup')))
    await js(`${el('button', 'Download backup')}.scrollIntoView({ block: 'center' })`)
    await shot('backups')
    const out = execFileSync(bin, ['-restore', path.join(saved, file), '-db', path.join(tmp, 'restored')]).toString()
    assert.match(out, /Restored and checked: \d+ nodes/)
  })
  await step('old addresses still work', async () => {
    await open('/slow-queries', 'Statements that took longer')
    await open('/indexes', 'Property indexes')
    await open('/', 'Overview')
  })
  await step('no page is wider than a phone or a tablet', async () => {
    const pages = [['/dashboard', 'Reads per second'], ['/queries', 'Total time'], ['/queries?tab=slow', 'Statements that'], ['/monitoring', 'Read latency'], ['/cluster', 'One server'], ['/query', 'Editor'], ['/explorer?node=1', 'id 1'], ['/schema', 'LIVES_IN'], ['/schema?tab=indexes', 'Property indexes'], ['/settings', 'About']]
    for (const w of [390, 820]) {
      await size(w, 844)
      for (const [p, text] of pages) {
        await open(p, text)
        await sleep(250)
        const wide = await js(`(() => { const m = document.querySelector('main'); return Math.max(document.documentElement.scrollWidth - innerWidth, m.scrollWidth - m.clientWidth) })()`)
        assert.ok(wide <= 0, `${p} is ${wide}px too wide at ${w}px`)
        await shot(`w${w}${p.replace(/\W+/g, '-')}`)
      }
    }
    await size(390, 844)
    await click('button', 'Open menu')
    await see('Documentation')
    await shot('w390-menu')
    await click('nav a', 'Schema')
    await see('What the graph contains')
  })
  await size(1440, 900)
  await step('every button and field has a name', async () => {
    for (const p of ['/dashboard', '/queries', '/monitoring', '/query', '/explorer?node=1', '/schema?tab=indexes', '/settings', '/cluster']) {
      await cdp('Page.navigate', { url: base + p })
      await sleep(700)
      const bad = await js(`[...document.querySelectorAll('button, a[href], input, select, textarea')].filter(e => !(e.textContent?.trim() || e.getAttribute('aria-label') || e.title || e.labels?.length)).map(e => e.outerHTML.slice(0, 160))`)
      assert.deepEqual(bad, [], p)
    }
  })
  await step('a lost server is reported', async () => {
    server.kill()
    await see('Unreachable', 15_000)
  })
  await step('a cluster without tokens: topology, node picker, a lost node', async () => {
    const at = (kind, i) => `127.0.0.1:${port + 1000 * kind + i}`
    const nodes = [1, 2, 3].map((i) => start(bin, ['-db', path.join(tmp, 'n' + i), '-addr', at(1, i), '-ui', path.join(root, 'ui/dist'), '-node-id', 'n' + i, '-raft-addr', at(2, i), '-grpc-addr', at(3, i), '-bootstrap', '-peers', [1, 2, 3].map((k) => `n${k}@${at(2, k)}@${at(3, k)}@http://${at(1, k)}`).join(',')]))
    const status = async (i) => (await fetch(`http://${at(1, i)}/api/cluster`)).json()
    const leader = await until('leader', async () => { const s = await status(1); return s.leader_id && s.leader_id }, 20_000).catch((e) => { throw new Error(e.message + nodes.map((n) => n.log).join('\n---\n')) })
    const write = await fetch(`http://${at(1, 1)}/api/cypher`, { method: 'POST', body: JSON.stringify({ query: 'CREATE (n:X {v: 1})' }) })
    assert.equal(write.status, 200, await write.text())
    const lead = Number(leader.slice(1))
    const mine = lead === 1 ? 2 : 1
    const other = [1, 2, 3].find((i) => i !== lead && i !== mine)
    await cdp('Page.navigate', { url: `http://${at(1, mine)}/cluster` })
    await see('1 more node may fail', 15_000)
    await see('n3')
    await shot('cluster3')
    await cdp('Page.navigate', { url: `http://${at(1, mine)}/monitoring` })
    await see('Entries left to apply')
    await until('node picker', () => js(`!!document.querySelector('select option[value="n${other}"]')`))
    await js(`(() => { const s = document.querySelector('select'); Object.getOwnPropertyDescriptor(HTMLSelectElement.prototype, 'value').set.call(s, 'n${other}'); s.dispatchEvent(new Event('change', { bubbles: true })) })()`)
    await cdp('Page.navigate', { url: `http://${at(1, mine)}/dashboard` })
    await see(`n${other} · up`)
    nodes[other - 1].kill('SIGKILL')
    await cdp('Page.navigate', { url: `http://${at(1, mine)}/cluster` })
    await see('no more nodes may fail', 20_000)
    await see('Unreachable')
    await shot('cluster3-lost')
  })
  assert.deepEqual(problems.filter((p) => !/ERR_CONNECTION_REFUSED|ERR_EMPTY_RESPONSE|ERR_CONNECTION_RESET/.test(p)), [], 'errors in the browser console')
}

let code = 0
try {
  await main()
  console.log('console: all steps passed')
} catch (e) {
  code = 1
  console.error('FAIL', e, problems)
  if (shots && cdp) fs.writeFileSync(path.join(shots, 'failure.png'), Buffer.from((await cdp('Page.captureScreenshot')).data, 'base64'))
} finally {
  for (const p of kids) p.kill()
  await sleep(500)
  fs.rmSync(tmp, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 })
}
process.exit(code)
