// Renders scene.html into the demo video and GIF.
//
//   node assets/demo/record.mjs            (all)
//   node assets/demo/record.mjs 9.5 19     (only PNGs of these seconds, to look at)
//
// Needs Chrome ($CHROME names another binary), ffmpeg, and `npm ci` in landing/
// for the fonts.
import { execFileSync, spawn } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

const here = import.meta.dirname
const root = path.resolve(here, '../..')
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'goraphdb-demo-'))
const only = process.argv.slice(2).map(Number)
const FPS = 24
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

const chrome = spawn(
  process.env.CHROME || '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
  ['--headless=new', '--remote-debugging-port=0', `--user-data-dir=${tmp}/profile`, '--hide-scrollbars', '--allow-file-access-from-files', '--window-size=1280,720', 'about:blank'],
  { stdio: 'ignore' },
)
try {
  const portFile = path.join(tmp, 'profile/DevToolsActivePort')
  for (let i = 0; i < 100 && !fs.existsSync(portFile); i++) await sleep(100)
  await sleep(200)
  const port = fs.readFileSync(portFile, 'utf8').split('\n')[0]
  const page = (await (await fetch(`http://127.0.0.1:${port}/json`)).json()).find((p) => p.type === 'page')
  const ws = new WebSocket(page.webSocketDebuggerUrl)
  await new Promise((r) => (ws.onopen = r))
  let id = 0
  const waiting = new Map()
  ws.onmessage = (m) => {
    const d = JSON.parse(m.data)
    if (d.id) waiting.get(d.id)(d.error ? Promise.reject(new Error(d.error.message)) : d.result)
  }
  const send = (method, params = {}) => new Promise((r) => { waiting.set(++id, r); ws.send(JSON.stringify({ id, method, params })) })
  const run = async (expression) => {
    const r = await send('Runtime.evaluate', { expression, awaitPromise: true, returnByValue: true })
    if (r.exceptionDetails) throw new Error(r.exceptionDetails.exception?.description)
    return r.result.value
  }
  await send('Emulation.setDeviceMetricsOverride', { width: 1280, height: 720, deviceScaleFactor: 1, mobile: false })
  await send('Page.navigate', { url: `file://${here}/scene.html` })
  await sleep(600)
  await run(`Promise.all([...document.fonts].map((f) => f.load())).then(() => true)`)
  const seconds = await run('DURATION')
  const shot = async (t, file) => {
    await run(`render(${t})`)
    fs.writeFileSync(file, Buffer.from((await send('Page.captureScreenshot', { format: 'png' })).data, 'base64'))
  }
  if (only.length) {
    for (const t of only) await shot(t, path.join(tmp, `t${t}.png`))
    console.log(tmp)
  } else {
    for (let i = 0; i < seconds * FPS; i++) await shot(i / FPS, path.join(tmp, `${String(i).padStart(4, '0')}.png`))
    const ff = (...a) => execFileSync('ffmpeg', ['-y', '-loglevel', 'error', ...a], { stdio: 'inherit' })
    const input = ['-framerate', String(FPS), '-i', path.join(tmp, '%04d.png')]
    const out = path.join(root, 'landing/public')
    ff(...input, '-c:v', 'libx264', '-crf', '20', '-preset', 'slow', '-pix_fmt', 'yuv420p', '-movflags', '+faststart', path.join(out, 'agent-memory.mp4'))
    ff('-i', path.join(tmp, `${String(Math.round(19 * FPS)).padStart(4, '0')}.png`), '-q:v', '3', path.join(out, 'agent-memory.jpg'))
    ff(...input, '-vf', 'fps=12,scale=960:-1:flags=lanczos,split[a][b];[a]palettegen=max_colors=96:stats_mode=diff[p];[b][p]paletteuse=dither=none:diff_mode=rectangle', path.join(root, 'assets/agent-memory.gif'))
  }
} finally {
  chrome.kill()
  if (!only.length) { await sleep(500); fs.rmSync(tmp, { recursive: true, force: true }) }
}
