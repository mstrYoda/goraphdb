// Unit tests of the console's helpers: node --test test/lib.test.mjs
import assert from 'node:assert/strict'
import test from 'node:test'
import { checkName, parseParams, parseValue, toCSV, usedParams, withMode } from '../src/lib/cypher.ts'
import { bytes, compact, duration, ms, percent } from '../src/lib/format.ts'
import { findings } from '../src/lib/health.ts'

test('numbers', () => {
  assert.deepEqual([0, 0.001, 3.14159, 42.42, 1234, 12_900, 999_960, 4_200_000].map(compact), ['0', '<0.01', '3.14', '42.4', '1,234', '12.9K', '1M', '4.2M'])
  assert.deepEqual([0, 1023, 1024, 1536, 1048570, 5 * 2 ** 30].map(bytes), ['0 B', '1023 B', '1.0 KB', '1.5 KB', '1.0 MB', '5.0 GB'])
  assert.deepEqual([0, 0.05, 0.5, 5, 50, 500, 1500, 90_000].map(ms), ['0 ms', '0.050 ms', '0.50 ms', '5.00 ms', '50.0 ms', '500 ms', '1.50 s', '1m 30s'])
  assert.deepEqual([5, 65, 3700, 90_000].map(duration), ['5s', '1m 5s', '1h 1m', '1d 1h'])
  assert.deepEqual([0, 0.123, 1].map(percent), ['0%', '12.3%', '100%'])
  assert.equal(compact(undefined), '—')
})

test('parameters', () => {
  assert.deepEqual(usedParams(`MATCH (n {a: $x}) WHERE n.b = '$no' AND n.c = "$no" AND n.d = $y // $no\n RETURN $x`), ['x', 'y'])
  assert.equal(parseParams('  '), undefined)
  assert.deepEqual(parseParams('{"a": 1}'), { a: 1 })
  assert.throws(() => parseParams('[1]'), /object/)
  assert.throws(() => parseParams('{a'), /JSON/)
})

test('property values keep their type', () => {
  assert.deepEqual(['12', '-1.5', 'true', 'null', '[1,2]', '"12"', 'hello', '12 apples', '[broken', '007', ''].map(parseValue), [12, -1.5, true, null, [1, 2], '12', 'hello', '12 apples', '[broken', '007', ''])
})

test('names are checked before they go into Cypher', () => {
  assert.equal(checkName(' Person ', 'Label'), 'Person')
  for (const bad of ['', '1a', 'a b', 'a) DETACH DELETE n //', 'a`']) assert.throws(() => checkName(bad, 'Label'))
})

test('statements', () => {
  assert.equal(withMode('profile  MATCH (n) RETURN n', 'EXPLAIN'), 'EXPLAIN MATCH (n) RETURN n')
  assert.equal(toCSV(['a', 'b'], [{ a: 'x,"y"', b: null }, { a: { k: 1 }, b: 'l1\nl2' }]), 'a,b\r\n"x,""y""",\r\n"{""k"":1}","l1\nl2"\r\n')
})

test('health findings', () => {
  const m = { storage: { file_bytes: 1e9, log_bytes: 0, free_bytes: 9e8, open_reads: 0 } }
  const h = (series) => ({ interval_ms: 5000, t: [], series })
  const ids = (...a) => findings(...a).map((f) => f.id)
  assert.deepEqual(ids(null, null, null, true, 'db.example'), [])
  assert.deepEqual(ids(null, null, null, false, 'localhost'), [])
  assert.deepEqual(ids(m, h({ reads: [10], errors: [5] }), { mode: 'cluster', leader_id: '' }, false, 'db.example'), ['leader', 'auth', 'errors', 'free'])
  assert.deepEqual(ids(null, h({ reads: [1000], errors: [1] }), null, true, 'x'), [])
  const ok = { ...m, storage: { file_bytes: 1, log_bytes: 0, free_bytes: 0, open_reads: 0 }, process: { uptime_seconds: 9999 } }
  assert.deepEqual(ids({ ...ok, waiting_reads: 3, max_reads: 24 }, null, null, true, 'x'), ['busy'])
  assert.deepEqual(ids({ ...ok, waiting_reads: 0, max_reads: 24 }, null, null, true, 'x'), [])
  const day = 86_400_000
  assert.deepEqual(ids({ ...ok, backup: { every_ms: day, last_at_ms: Date.now() - day, failing: false } }, null, null, true, 'x'), [])
  assert.deepEqual(ids({ ...ok, backup: { every_ms: day, last_at_ms: Date.now() - 3 * day, failing: false } }, null, null, true, 'x'), ['backup'])
  assert.deepEqual(ids({ ...ok, backup: { every_ms: 0, last_at_ms: 0, failing: false } }, null, null, true, 'x'), [])
  assert.deepEqual(ids({ ...ok, backup: { every_ms: 0, last_at_ms: 0, failing: true } }, null, null, true, 'x'), ['backup'])
})
