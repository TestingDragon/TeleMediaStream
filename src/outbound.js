// Cloudflare counts what a Worker asks of the outside world (fetch() calls, and TCP connections
// such as the ones to Telegram) per invocation: 50 on the Workers Free plan. For a Durable Object
// the count starts again only when a request reaches it, and everything it does in the background
// until then (usage reports, a new Telegram connection for a stream that is already playing) draws
// from the same 50.
//
// 2.3.0 sent a usage report every 15 s. A film is served in segments, one request per segment, and
// a 512 MB segment lasts about 25 minutes of a film, so ~12 minutes into a segment every outside
// request failed ("Too many subrequests by single Worker invocation"): reports first, then the
// Telegram connection a playing stream needed, which ended that stream.
//
// This keeps the tally. Fetches that can wait (reports, a settings refresh) only go out while more
// than `reserve` are left, so a playing stream can always open a new Telegram connection.
export class Outbound {
  constructor(limit = 50, reserve = 20) {
    this.limit = limit
    this.reserve = Math.min(reserve, Math.floor(limit * 0.4))
    this.used = 0
    this.peak = 0 // the most used between two requests (for /status)
  }

  // a request reached the object: Cloudflare's count starts again
  arrived() {
    this.used = 0
  }

  spend() {
    this.used++
    if (this.used > this.peak) this.peak = this.used
  }

  left() {
    return this.limit - this.used
  }

  // whether a fetch that can wait may go out now
  canSpare() {
    return this.left() > this.reserve
  }
}
