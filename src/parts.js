// File parts shared by every stream in one Durable Object.
//
// - One download per part: a part that is here, or on its way, is not asked for again. A TV that
//   opens a film reads its first and last megabytes several times over (Samsung's player, the TV
//   app's own probes, its subtitle reader), and a seek often lands on parts it just read.
// - At most `perDc` downloads at a time per Telegram data centre, for all streams together. More
//   at once only earns FLOOD_WAITs: 2.3.0 logged 303 in three hours, nearly all at play starts and
//   seeks, and ended 9 streams that way.
// - A queued part that nobody wants any more (its viewer seeked away or left) is dropped before it
//   is asked for, so a viewer who goes away stops costing downloads.
// - Recently used parts are kept, up to `maxBytes`, for the next segment and for seeks.

export class Cancelled extends Error {
  constructor() {
    super('part no longer wanted')
  }
}

export class Parts {
  constructor({ perDc = 4, maxBytes = 24 * 1048576 } = {}) {
    this.perDc = perDc
    this.maxBytes = maxBytes
    this.entries = new Map() // key -> entry, least recently used first
    this.bytes = 0 // size of the finished parts kept
    this.running = new Map() // dc -> downloads running now
    this.queues = new Map() // dc -> entries waiting for a download slot
    this.downloads = 0 // downloads started (for /status and tests)
    this.dropped = 0 // queued parts dropped because nobody wanted them any more
  }

  /**
   * Part `key`: from memory, from a download already on its way, or from a new download
   * (`download()`, started when data centre `dc` has a free slot). `want()` says whether this
   * caller still needs it; a queued part that no caller wants any more is dropped (Cancelled).
   */
  get(key, dc, download, want) {
    let e = this.entries.get(key)
    if (e) {
      this.entries.delete(key) // the most recently used goes last
      this.entries.set(key, e)
      if (e.state !== 'done') e.wants.push(want || (() => true))
      return e.promise
    }
    e = { key, dc, download, wants: [want || (() => true)], state: 'queued', size: 0 }
    e.promise = new Promise((resolve, reject) => {
      e.resolve = resolve
      e.reject = reject
    })
    e.promise.catch(() => {}) // a caller that left doesn't look at it
    this.entries.set(key, e)
    this._queue(dc).push(e)
    this._next(dc)
    return e.promise
  }

  _queue(dc) {
    let q = this.queues.get(dc)
    if (!q) {
      q = []
      this.queues.set(dc, q)
    }
    return q
  }

  _wanted(e) {
    return e.wants.some((w) => {
      try { return !!w() } catch { return false }
    })
  }

  _next(dc) {
    const q = this._queue(dc)
    while ((this.running.get(dc) || 0) < this.perDc && q.length) {
      const e = q.shift()
      if (!this._wanted(e)) {
        if (this.entries.get(e.key) === e) this.entries.delete(e.key)
        e.state = 'dropped'
        this.dropped++
        e.reject(new Cancelled())
        continue
      }
      e.state = 'running'
      this.downloads++
      this.running.set(dc, (this.running.get(dc) || 0) + 1)
      let p
      try {
        p = Promise.resolve(e.download())
      } catch (err) {
        p = Promise.reject(err)
      }
      // the slot is free before anyone gets the part, so the next queued one starts at once
      const free = () => {
        this.running.set(dc, this.running.get(dc) - 1)
        this._next(dc)
      }
      p.then(
        (data) => {
          e.state = 'done'
          e.wants = []
          e.size = data && data.length ? data.length : 0
          if (this.entries.get(e.key) === e) {
            this.bytes += e.size
            this._evict()
          }
          free()
          e.resolve(data)
        },
        (err) => {
          if (this.entries.get(e.key) === e) this.entries.delete(e.key)
          e.state = 'failed'
          free()
          e.reject(err)
        },
      )
    }
  }

  // drop the least recently used finished parts until the rest fit in maxBytes
  _evict() {
    for (const [k, e] of this.entries) {
      if (this.bytes <= this.maxBytes) break
      if (e.state !== 'done') continue
      this.entries.delete(k)
      this.bytes -= e.size
    }
  }

  // for /status: parts kept, MB kept, downloads waiting and running
  stats() {
    let kept = 0
    for (const e of this.entries.values()) if (e.state === 'done') kept++
    let queued = 0, running = 0
    for (const q of this.queues.values()) queued += q.length
    for (const n of this.running.values()) running += n
    return { kept, mb: Math.round(this.bytes / 1048576), queued, running }
  }
}
