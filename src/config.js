// Fixed constants. What each deployer sets (APP_URL, secrets, options) is read from the
// Worker's settings in settings.js.
// __TEST_OVERRIDES__ is only defined by the local test configs; production builds never define
// it, so the values below are the only ones a deployed Worker can use.
/* global __TEST_OVERRIDES__ */
import { TELEGRAM_RSA_KEYS } from './mtproto/rsa-keys.js'

const T = typeof __TEST_OVERRIDES__ !== 'undefined' ? __TEST_OVERRIDES__ : null

export const VERSION = '2.4.0'

// Telegram production data centres (same addresses as pyrofork / Telegram docs)
export const DC_ADDRS = (T && T.dcs) || {
  1: ['149.154.175.53', 443],
  2: ['149.154.167.51', 443],
  3: ['149.154.175.100', 443],
  4: ['149.154.167.91', 443],
  5: ['91.108.56.130', 443],
}

export const RSA_KEYS = ((T && T.rsa) || TELEGRAM_RSA_KEYS).map((k) => ({
  fp: BigInt('0x' + k.fp),
  n: BigInt('0x' + k.n),
  e: BigInt('0x' + k.e),
  old: !!k.old,
}))

export const DH_PRIME_OVERRIDE = T && T.dhPrime ? BigInt('0x' + T.dhPrime) : undefined

// Bytes per Durable Object request; the front Worker chains segments into one response.
// A Durable Object's allowances (30 s of CPU, and on the Free plan 50 outside requests: fetches
// to the app and connections to Telegram) start again only when a request reaches it. Everything
// a stream does in between draws from them, so a segment must end, and the next one reach the
// object, every few minutes of a film: about 25 usage reports (one per 15 s) fit in 6 minutes.
// A segment is about 1/24 of the file, between these bounds: a 3 GB, 2.5-hour film (~0.35 MB/s)
// gets 127 MB, ~6 minutes each. Measured: ~20-35 ms of the object's CPU per MB; the front
// Worker's CPU grows with playing time, not segments (19 ms over a 3.8-hour play).
// Tests set a fixed size; so does the SEGMENT_MB setting.
export const SEGMENT_BYTES = (T && T.segmentBytes) || 0
export const SEGMENT_MIN = 64 * 1024 * 1024
export const SEGMENT_MAX = 512 * 1024 * 1024
export const SEGMENTS_PER_FILE = 24

// File parts requested ahead of the player per stream (1 MB each)
export const PREFETCH = 4

// File parts downloaded at once per Telegram data centre, for all streams together: more only
// earns FLOOD_WAITs (a TV opening a film fires ~10 requests in a few seconds)
export const PARTS_PER_DC = 4

// Recently downloaded parts kept in memory for the next segment, seeks and the TV's repeated
// reads of the first and last megabytes (a Durable Object has 128 MB)
export const PART_CACHE_BYTES = 24 * 1024 * 1024

// Outside requests (fetches, TCP connections) a Durable Object may make between two requests
// reaching it: 50 on the Workers Free plan. Usage reports stop while this many or fewer are left,
// so a playing stream can always open a new Telegram connection.
export const SUBREQUEST_LIMIT = (T && T.subrequestLimit) || 50
export const SUBREQUEST_RESERVE = 20

// Re-read bot settings from the app at most this often (or right away on /api/sync)
export const CONFIG_TTL_MS = 10 * 60 * 1000

// Usage / live-stream reports to the app: every 15 s while bytes move (the app's stats page drops
// a stream whose byte count hasn't grown for 15 s), and when nothing changed (a paused film), at
// most every REPORT_IDLE_MS
export const REPORT_EVERY_MS = (T && T.reportEveryMs) || 15000
export const REPORT_IDLE_MS = REPORT_EVERY_MS * 4
