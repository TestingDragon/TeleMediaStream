// Unit tests: the shared part store (one download per part, at most N per data centre, dropped
// when nobody wants it, kept up to a size), the tally of Cloudflare outside requests, and how both
// show in the health words.
import { Parts, Cancelled } from '../src/parts.js'
import { Outbound } from '../src/outbound.js'
import { Health, healthLines, explainError } from '../src/health.js'

let passed = 0
const ok = (n) => { passed++; console.log('  ok  ' + n) }
const assert = (c, m) => { if (!c) throw new Error('ASSERTION FAILED: ' + m) }
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
const MB = 1048576

// a fake Telegram download: resolves after `ms` with `size` bytes; counts starts and concurrency
function downloads(ms = 20, size = MB) {
  const d = { started: [], running: 0, most: 0 }
  d.make = (key, fail) => () => {
    d.started.push(key)
    d.running++
    d.most = Math.max(d.most, d.running)
    return sleep(ms).then(() => {
      d.running--
      if (fail) throw new Error('telegram said no')
      return new Uint8Array(size).fill(key.length)
    })
  }
  return d
}

try {
  // 1. the same part asked for by several streams at once: one download, everyone gets it
  {
    const parts = new Parts({ perDc: 4 })
    const d = downloads()
    const got = await Promise.all([1, 2, 3, 4, 5].map(() => parts.get('f:0', 4, d.make('f:0'))))
    assert(d.started.length === 1 && got.every((x) => x === got[0] && x.length === MB), 'one download for five askers: ' + d.started.length)
    const again = await parts.get('f:0', 4, d.make('f:0'))
    assert(d.started.length === 1 && again === got[0], 'a kept part is not downloaded again')
    ok('a part several streams ask for at once is downloaded once, and kept for the next one')
  }

  // 2. at most perDc downloads at once per data centre; another data centre has its own slots
  {
    const parts = new Parts({ perDc: 4 })
    const d4 = downloads(30), d5 = downloads(30)
    const all = []
    for (let i = 0; i < 10; i++) all.push(parts.get('a:' + i, 4, d4.make('a:' + i)))
    for (let i = 0; i < 3; i++) all.push(parts.get('b:' + i, 5, d5.make('b:' + i)))
    await sleep(5)
    const s = parts.stats()
    assert(s.running === 7 && s.queued === 6, 'running/queued while busy: ' + JSON.stringify(s))
    await Promise.all(all)
    assert(d4.most === 4 && d4.started.length === 10, 'DC 4 never had more than 4 at once: ' + d4.most)
    assert(d5.most === 3, 'DC 5 used its own slots: ' + d5.most)
    assert(d4.started.join() === Array.from({ length: 10 }, (_, i) => 'a:' + i).join(), 'in the order asked')
    ok('at most 4 downloads at once per data centre, in order; another data centre has its own 4')
  }

  // 3. a queued part nobody wants any more is never downloaded; one another stream wants still is
  {
    const parts = new Parts({ perDc: 1 })
    const d = downloads(30)
    let aGone = false, bGone = false
    const wantA = () => !aGone, wantB = () => !bGone
    const first = parts.get('x:0', 4, d.make('x:0'), wantA) // runs at once
    const onlyA = parts.get('x:1', 4, d.make('x:1'), wantA)
    const both = parts.get('x:2', 4, d.make('x:2'), wantA)
    parts.get('x:2', 4, d.make('x:2'), wantB) // B wants x:2 too
    aGone = true // A's viewer left while x:1 and x:2 were queued
    await first
    const r1 = await onlyA.then(() => 'got', (e) => e)
    assert(r1 instanceof Cancelled, 'x:1 dropped: ' + r1)
    assert((await both).length === MB, 'x:2 still downloaded for B')
    assert(d.started.join() === 'x:0,x:2' && parts.dropped === 1, 'downloads: ' + d.started.join())
    // a part dropped from the queue can be asked for again later
    const x1 = await parts.get('x:1', 4, d.make('x:1'), () => true)
    assert(x1.length === MB && d.started.at(-1) === 'x:1', 'asked again later: downloaded')
    ok('a queued part nobody wants any more is dropped (a viewer who leaves stops costing downloads); one another viewer wants is kept')
  }

  // 4. parts are kept up to maxBytes, least recently used out first; a failure isn't kept
  {
    const parts = new Parts({ perDc: 4, maxBytes: 3 * MB })
    const d = downloads(1)
    for (const k of ['p:0', 'p:1', 'p:2']) await parts.get(k, 4, d.make(k))
    await parts.get('p:0', 4, d.make('p:0')) // p:0 used again: now p:1 is the oldest
    await parts.get('p:3', 4, d.make('p:3'))
    let s = parts.stats()
    assert(s.kept === 3 && s.mb === 3, 'kept 3 MB: ' + JSON.stringify(s))
    await parts.get('p:1', 4, d.make('p:1'))
    assert(d.started.filter((k) => k === 'p:1').length === 2, 'p:1 was let go and downloaded again')
    assert(d.started.filter((k) => k === 'p:0').length === 1, 'p:0 (recently used) was kept')
    const bad = await parts.get('p:9', 4, d.make('p:9', true)).then(() => 'got', (e) => e.message)
    assert(bad === 'telegram said no', 'error passed on: ' + bad)
    const good = await parts.get('p:9', 4, d.make('p:9'))
    assert(good.length === MB, 'a failed part is asked for again next time')
    s = parts.stats()
    assert(s.running === 0 && s.queued === 0, 'nothing left running: ' + JSON.stringify(s))
    ok('parts are kept up to 24 MB (3 MB here), least recently used out first; a failed download is not kept')
  }

  // 5. the tally of outside requests between two requests reaching the object
  {
    const o = new Outbound(50, 20)
    for (let i = 0; i < 29; i++) o.spend()
    assert(o.left() === 21 && o.canSpare(), '29 used: reports may still go')
    o.spend()
    assert(o.left() === 20 && !o.canSpare(), '30 used: the last 20 are kept for Telegram connections')
    o.arrived()
    assert(o.left() === 50 && o.canSpare() && o.peak === 30, 'a request arrives: 50 again; the peak is remembered')
    const small = new Outbound(10, 20)
    assert(small.reserve === 4, 'the reserve is at most 40% of a small limit: ' + small.reserve)
    ok("Cloudflare's 50 outside requests: reports stop with 20 left (kept for Telegram connections); a request reaching the object starts the count again")
  }

  // 6. in words
  {
    let now = Date.UTC(2026, 10, 29, 8, 0)
    const h = new Health(() => now)
    for (let i = 0; i < 31; i++) h.outbound(i + 1, 50)
    h.reportHeld(); h.reportHeld()
    const lines = healthLines(h.snapshot())
    assert(lines.some((l) => /made up to 31 of the 50 outside requests \(app calls, Telegram connections\) Cloudflare allows on the Free plan/.test(l)), 'peak in words: ' + lines.join(' | '))
    assert(lines.some((l) => /Usage reports to the app waited twice today, to keep room for Telegram connections/.test(l)), 'held in words: ' + lines.join(' | '))
    const quiet = new Health(() => now)
    quiet.outbound(3, 50)
    assert(!healthLines(quiet.snapshot()).some((l) => /outside requests/.test(l)), 'a low count is not mentioned')
    const ex = explainError('Too many subrequests by single Worker invocation. To configure this limit, refer to ...')
    assert(/allowance of outside requests \(50 on the Free plan\)/.test(ex || ''), 'explained: ' + ex)
    ok('dashboard words: the most outside requests between two requests, reports that waited, and "Too many subrequests" explained')
  }
} catch (e) {
  console.error(e)
  process.exit(1)
}
console.log(`\nparts + outbound: ${passed} groups passed`)
