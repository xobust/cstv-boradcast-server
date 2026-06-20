# GOTV+ Broadcast Server — Implementation Plan

This document is the build spec for a Go implementation of a CS2 GOTV+ (`tv_broadcast`)
ingest/relay/playback server, per:

- https://developer.valvesoftware.com/wiki/Counter-Strike:_Global_Offensive_Broadcast
- Reference implementation: https://github.com/FlowingSPDG/gotv-plus-go

It is written to be handed to a coding agent (e.g. Claude Code) as the source of truth
for scaffolding the project. Implement in the order given in "Build Order" at the bottom.

---

## 1. Goals / constraints

1. Idiomatic Go (stdlib `net/http` + light router, `context.Context` everywhere,
   narrow interfaces defined at point of use, `log/slog`, no global mutable state).
2. Stream fragment bytes through the system without unnecessary buffering — never
   read a fragment fully into memory unless required by a backend.
3. Implement the full broadcast protocol, including the `205 Reset Content` ingest
   semantics and public-facing token redirects (vanity match IDs).
4. Three separate concerns, each independently deployable/firewallable:
   - **Ingest API** (private, SRCDS → server)
   - **Play API** (public, CS2 client / CDN → server)
   - **Admin API** (operator only) + a minimal server-rendered web UI
5. Pluggable fragment storage: local filesystem or S3-compatible object storage,
   behind one interface.
6. Pluggable metadata storage: in-memory or Redis, behind one interface — required
   for horizontal scaling (multiple server instances).
7. Correct, CDN-friendly cache headers so fragment bytes can be served directly from
   S3/CDN without touching the app server at all once published.
8. Support time-delayed playback with a single coarse publish cutoff `T`: fragments
   become publicly fetchable only once they are `>= T` old. Any requested delay
   `0 <= d <= T` is satisfied purely by `/sync`'s fragment-selection logic — no
   per-fragment-GET gating is needed once this cutoff model is used.
9. Scale to multiple stateless server instances behind a load balancer.
10. Defend against a non-browser, protocol-only client (the CS2 binary) hammering
    the system — no cookies/JS challenges available, defenses must be
    network/protocol/rate-limit based.

---

## 2. Project layout

```
gotv-server/
  cmd/
    gotvd/main.go              # server entrypoint (ingest+play+admin), flags/env config
  internal/
    broadcast/
      types.go                 # MatchID, FragmentRef, FragmentKind, StartMeta, MatchState
    store/                     # FRAGMENT BYTES storage
      store.go                 # FragmentStore interface
      fsstore/                 # local filesystem impl
      s3store/                 # S3-compatible impl
      memstore/                # in-memory impl (tests/dev)
    testutil/                  # shared test fixtures, fake clock, conformance suites
    metadata/                  # METADATA storage (NEW — this turn's focus)
      store.go                 # MetadataStore interface
      memory/                  # in-process map impl
      redisstore/               # Redis-backed impl
    playback/
      sync.go                  # Sync()/fragment-selection logic (delay-aware)
    ingest/
      handler.go                # POST /start /full /delta
      auth.go                   # origin auth + per-match token validation
    play/
      handler.go                # GET sync/start/full/delta + redirects
      cache.go                  # Cache-Control header policy
      ratelimit.go               # per-IP / per-match token bucket
    admin/
      api.go
      ui/                        # embed.FS templates + static assets
    resolver/
      resolver.go                # public matchID/alias -> internal token resolution
    config/
      config.go
  go.mod
```

---

## 3. Core domain types

```go
package broadcast

type MatchID string

type FragmentKind int

const (
    KindStart FragmentKind = iota
    KindFull
    KindDelta
)

type FragmentRef struct {
    MatchID MatchID
    Number  int
    Kind    FragmentKind
}

type StartMeta struct {
    Tick           int
    Tps            int
    Map            string
    Protocol       int
    SignupFragment int
}

type MatchState struct {
    ID                 MatchID
    Start              StartMeta
    Started            bool
    LastFullNum        int
    LastDeltaNum       int
    LastFullReceivedAt time.Time
    LastUpdated        time.Time
    Closed             bool
}
```

---

## 4. Fragment byte storage — `internal/store`

Already-decided interface (bytes only, no metadata):

```go
package store

type FragmentReader struct {
    io.ReadCloser
    Size         int64
    ETag         string
    LastModified time.Time
}

type FragmentStore interface {
    // Streams body directly to the backend; never buffers fully in memory.
    PutFragment(ctx context.Context, ref broadcast.FragmentRef, size int64, body io.Reader) error
    GetFragment(ctx context.Context, ref broadcast.FragmentRef) (FragmentReader, error)
    DeleteMatch(ctx context.Context, id broadcast.MatchID) error

    // Only meaningful for object-storage backends with a CDN in front;
    // fsstore returns ErrUnsupported.
    PublicURL(ctx context.Context, ref broadcast.FragmentRef) (string, error)
}
```

Implementations:
- `fsstore`: writes under `data/<matchID>/<num>/<kind>`. Reads use
  `http.ServeContent` for Range/conditional-GET support.
- `s3store`: `PutObject` to `<matchID>/<num>/<kind>` with `r.ContentLength`
  passed straight through (no buffering); sets `Cache-Control: public,
  max-age=31536000, immutable` as object metadata at write time.
  Path matches path to have to posiblity to bypass server entierly. 
- `memstore`: `map[FragmentRef][]byte`.

---

## 5. Metadata storage — `internal/metadata` (NEW)

This is **separate from fragment bytes**. It holds everything needed to answer
"has this match started," "what's the latest full fragment," "when was fragment N
received," and "is fragment N published yet" — all of which must be **shared across
instances** for correctness once horizontally scaled, and must support the
publish-cutoff / delay model.

### Interface

```go
package metadata

var ErrNotFound = errors.New("metadata: not found")

// FragmentMeta is recorded once per ingested fragment.
type FragmentMeta struct {
    Ref        broadcast.FragmentRef
    Tick       int
    ReceivedAt time.Time
}

// MetadataStore is the single shared source of truth for match/fragment state.
// Implementations must be safe for concurrent use across multiple process
// instances (i.e. backed by something with real atomicity guarantees, or
// process-local only for the in-memory dev implementation).
type MetadataStore interface {
    // --- Match lifecycle ---
    BeginMatch(ctx context.Context, id broadcast.MatchID, start broadcast.StartMeta) error
    HasStarted(ctx context.Context, id broadcast.MatchID) (bool, error)
    MatchState(ctx context.Context, id broadcast.MatchID) (broadcast.MatchState, error)
    CloseMatch(ctx context.Context, id broadcast.MatchID) error
    ListMatches(ctx context.Context) ([]broadcast.MatchID, error)
    DeleteMatch(ctx context.Context, id broadcast.MatchID) error

    // --- Fragment metadata ---
    RecordFragment(ctx context.Context, meta FragmentMeta) error
    FragmentMetaByRef(ctx context.Context, ref broadcast.FragmentRef) (FragmentMeta, error)

    // LatestFullBefore returns the newest FULL fragment whose ReceivedAt <=
    // horizon (horizon = now - requested delay, clamped to the configured
    // cutoff T). This is the core of /sync fragment selection, and is the
    // only mechanism enforcing the delay cutoff — see §7.
    LatestFullBefore(ctx context.Context, id broadcast.MatchID, horizon time.Time) (FragmentMeta, error)

    // --- Public alias / vanity URL resolution (admin-managed) ---
    SetAlias(ctx context.Context, publicID string, target broadcast.MatchID) error
    ResolveAlias(ctx context.Context, publicID string) (broadcast.MatchID, error)

    // --- Distributed coordination (used by rate limiting; kept here since
    // Redis is the natural place for it, avoids a third storage interface) ---
    AcquireLock(ctx context.Context, key string, ttl time.Duration) (release func(), ok bool, err error)
}
```

Design notes:
- Keep this interface **narrow and query-shaped**, not a generic KV store — every
  method maps to one real call site (`/sync`, ingest's 205 check). This avoids
  leaking storage-specific querying patterns into callers.
- `AcquireLock` is included here (rather than a separate package) because Redis is
  the natural place for a distributed lock and the in-memory implementation can
  trivially fake it with a `sync.Mutex` map for single-instance/dev use — avoids a
  third storage interface for one small feature.
- `FragmentMeta` is small and cheap to store per-fragment (one row/key per
  fragment); at 3s/fragment a multi-hour match is a few thousand entries — fine
  for both backends.

### `memory` implementation

- Single struct guarded by `sync.RWMutex`, maps keyed by `MatchID` and by
  `FragmentRef`. Correct only within one process — this is the dev/single-instance
  implementation, and must be clearly documented as NOT suitable for multi-instance
  deployments.
- `AcquireLock` backed by a `sync.Mutex` map + TTL via `time.AfterFunc` cleanup.

### `redisstore` implementation

- Suggested key scheme (use a configurable prefix, e.g. `gotv:`):
  - `gotv:match:{id}:state` → hash (started, tps, map, protocol, lastFullNum, lastDeltaNum, lastFullReceivedAt, closed)
  - `gotv:match:{id}:frag:{kind}:{num}` → hash (tick, receivedAt)
  - `gotv:match:{id}:full` → sorted set, score = `ReceivedAt` unix nanos, member = fragment number — makes `LatestFullBefore` a single `ZREVRANGEBYSCORE ... LIMIT 0 1` call
  - `gotv:alias:{publicID}` → string, target MatchID
  - `gotv:lock:{key}` → `SET key val NX PX ttl` for `AcquireLock`
- Use `go-redis/v9`. Wrap multi-step updates (e.g. `RecordFragment` writing both the
  hash and the sorted set) in a `TxPipeline` so the two writes are atomic.
- Set a TTL (e.g. match-duration-aware, or a fixed generous value like 24h) on all
  per-match keys so abandoned/forgotten matches don't leak Redis memory forever;
  refresh TTL on each `RecordFragment` call.

### Why split from `FragmentStore`

Fragment bytes are large, write-once, and want to live in cheap object storage with
a CDN in front. Metadata is small, mutates per-fragment-arrival, and needs strongly
consistent shared reads across instances (`/sync` correctness, the 205 check).
Conflating them would force either S3 to
serve a strongly-consistent-read role it's not optimized for, or force fragment
bytes through Redis, which is wrong for both. Keeping them as two interfaces lets
each backend be chosen for what it's actually good at, and lets `memstore` /
`memory` be swapped independently when testing.

---

## 6. `/sync` logic placement

Lives in `internal/playback`, not in the `play` HTTP handler — handler does
request parsing + JSON encoding only; all decision-making (fragment selection,
delay horizon math) is in `playback.Service`, which depends only on
`metadata.MetadataStore` (and `store.FragmentStore` only if it ever needs byte
access, which `/sync` itself does not).

```go
package playback

type Service struct {
    meta   metadata.MetadataStore
    cutoff time.Duration // T, the coarse publish cutoff
    clock  func() time.Time
}

type SyncOptions struct {
    ExplicitFragment *int
    Delay            time.Duration // clamped to [0, cutoff]
}

func (s *Service) Sync(ctx context.Context, id broadcast.MatchID, opts SyncOptions) (SyncResult, error) {
    state, err := s.meta.MatchState(ctx, id)
    if err != nil {
        return SyncResult{}, err
    }
    delay := opts.Delay
    if delay > s.cutoff {
        delay = s.cutoff
    }
    horizon := s.clock().Add(-delay)

    var target metadata.FragmentMeta
    if opts.ExplicitFragment != nil {
        target, err = s.meta.FragmentMetaByRef(ctx, broadcast.FragmentRef{
            MatchID: id, Number: *opts.ExplicitFragment, Kind: broadcast.KindFull,
        })
    } else {
        target, err = s.meta.LatestFullBefore(ctx, id, horizon)
    }
    if err != nil {
        return SyncResult{}, err
    }

    return SyncResult{
        Tick:           target.Tick,
        RtDelay:        int(s.clock().Sub(target.ReceivedAt).Seconds()),
        RcvAge:         int(s.clock().Sub(state.LastFullReceivedAt).Seconds()),
        Fragment:       target.Ref.Number,
        SignupFragment: state.Start.SignupFragment,
        Tps:            state.Start.Tps,
        Protocol:       state.Start.Protocol,
    }, nil
}
```

`play.HandleSync` resolves the public matchID via `resolver`, parses `?delay=` and
`?fragment=` query params, calls `Service.Sync`, writes JSON with
`Cache-Control: no-store`.

---

## 7. Delay support without a publish worker

Single coarse cutoff `T` (config value, e.g. `120s`) is enforced **entirely by
`/sync`'s fragment selection** — there is no staging area, no promote step, and
no separate worker process. Fragment bytes are written straight to their final
location on ingest and are immediately fetchable by fragment number.

1. Ingest writes fragment bytes via `store.PutFragment` directly (no staging
   prefix) and records `metadata.FragmentMeta{ReceivedAt: now}` via
   `RecordFragment` — single write path, low latency.
2. `/sync` computes `horizon = now - clamp(delay, 0, T)` and selects
   `metadata.LatestFullBefore(ctx, id, horizon)` — this is the only place the
   cutoff is enforced. A delayed viewer is handed a starting fragment number
   that is already `>= delay` old, then walks fragment numbers sequentially
   from there exactly as a live viewer does.
3. Direct fragment-by-number GETs (`/{n}/full`, `/{n}/delta`) are **not
   gated** — they serve whatever exists in storage for that number, full stop.
   This is an intentional, accepted simplification: fragment numbers are not
   guessable ahead of time without going through `/sync` (which is the only
   endpoint that reveals "what number is live right now"), so there is no
   practical way for a delayed viewer to use this to exceed their requested
   delay without already having live access via a separate, undelayed `/sync`
   call. Document this trade-off where the delay feature is configured.
4. This removes the staging/public split, the `PromoteToPublic` store method,
   and the singleton promote worker entirely — fewer moving parts, fewer
   distributed-coordination requirements, at the cost of the small trust
   assumption in point 3.

If a future requirement needs delay to be a *hard* security boundary (not just a
viewing-experience feature), reintroduce per-fragment gating at that point — this
plan deliberately keeps the simpler, ungated version as the default.

---

## 8. Ingest API

```
POST {base}/{token}/start
POST {base}/{token}/full/{fragment}
POST {base}/{token}/delta/{fragment}
```

- Validate `X-Origin-Auth` against configured secret **before** touching
  metadata/storage.
- Validate source IP against an allowlist of known SRCDS IPs (defense in depth,
  network-layer ideally, app-layer as backup).
- `/start`: parse `tick`, `tps`, `map`, `protocol` query params, call
  `metadata.BeginMatch`, store raw body via `store.PutFragment` as the
  `KindStart` fragment.
- `/full`, `/delta`: **must** check `metadata.HasStarted(ctx, token)` first; if
  false, respond `205 Reset Content` (mandatory per protocol — causes SRCDS to
  resend `/start`). This check **must hit shared metadata**, not local memory, so
  it's correct across instances. Otherwise: stream `r.Body` directly into
  `store.PutFragment` (no buffering) and `metadata.RecordFragment`.
- Never expose this listener publicly — separate port/listener, firewalled to
  game-server IPs only.

---

## 9. Play API

```
GET {base}/{matchID}/{fragment}/sync
GET {base}/{matchID}/start
GET {base}/{matchID}/{fragment}/full
GET {base}/{matchID}/{fragment}/delta
```

- `matchID` resolved via `resolver.Resolve` (wraps `metadata.ResolveAlias`) to
  support vanity/public URLs distinct from the raw ingest token, and to allow
  redirecting (e.g. region-specific CDN hosts) via `http.Redirect`.
- `/sync`: see §6. `Cache-Control: no-store`.
- `/start`, `/{n}/full`, `/{n}/delta`: once the publish-cutoff model (§7) is in
  place, these should be served **directly via CDN-from-S3** wherever possible
  (see §9.1) rather than proxied through this handler at all. Keep a proxying
  fallback path (stream via `store.GetFragment` + `io.Copy`, with
  `Cache-Control: public, max-age=31536000, immutable` + `ETag`/`Last-Modified`)
  for local/dev (`fsstore`) and as a degraded-mode fallback.
- Support hidden client args observed in the wild: `?fragment=N` on `/sync`
  (explicit start fragment), and ensure direct fragment GETs work without a prior
  `/sync` call (the "C" playcast modifier skips sync entirely).

### 9.1 Direct CDN-from-S3 serving

- CDN (CloudFront/Cloudflare/Fastly) configured with the S3 bucket/prefix as
  origin for the three fragment path patterns; `/sync` and `/{id}/sync` routed to
  the app server with `no-store`.
- Per §7, fragment GETs are intentionally ungated (delay is enforced only at
  `/sync` time), so **all** fragment traffic can be served CDN/S3-direct with no
  edge-compute visibility check required — simpler than a gated model.
- `Cache-Control: public, max-age=31536000, immutable` is set as S3 object
  metadata at `PutObject` time in `s3store.PutFragment`, since the app server is
  out of the response path for cached fragments.
- Bucket policy: public-read scoped strictly to the fragment key prefix; ingest
  write credentials kept entirely separate from the public-read policy.

---

## 10. Admin API + UI

```
GET    /admin/api/v1/matches
GET    /admin/api/v1/matches/{id}
DELETE /admin/api/v1/matches/{id}
POST   /admin/api/v1/matches/{id}/alias        {publicID}
GET    /admin/api/v1/matches/{id}/aliases
GET    /admin/api/v1/config
PUT    /admin/api/v1/config                     {cutoffSeconds, originAuthSecret, ...}
```

- Separate auth (admin token/session), never shares the ingest origin secret.
- Server-rendered `html/template` UI via `embed.FS`: table of matches (state,
  fragment counts, last-updated, cutoff status), alias management form, copyable
  `playcast` command per match/alias.
- Fully stateless — any instance can serve any admin request, since all state is
  in `MetadataStore`/`FragmentStore`.

---

## 11. Multi-instance scaling

- All per-match and per-fragment state lives in `MetadataStore` (Redis in
  production) — no instance may rely on in-process state surviving across
  requests for correctness (an in-process LRU/cache is fine as a *performance*
  optimization only, never as the source of truth).
- Fragment bytes live in shared object storage (S3) — already instance-agnostic.
- Ingest's `205` check and `/sync`'s fragment selection both read the same
  Redis-backed `MetadataStore`, so correctness holds regardless of which
  instance handles which request for a given match.
- LB routing: plain round-robin is correct; sticky-by-match-token routing is an
  optional latency/cache-locality optimization only, not a requirement.
- Graceful shutdown per instance: drain in-flight ingest POSTs before exit
  (`http.Server.Shutdown` with timeout) so a fragment write is never truncated.

---

## 12. Abuse / rate-limit protections (non-browser client)

No cookies, no JS challenge, no CAPTCHA available — defenses are network/protocol/
rate-limit based, layered by endpoint:

| Layer | Defense | Protects |
|---|---|---|
| Network/firewall | Source IP allowlist (SRCDS fleet only) | Ingest |
| App | `X-Origin-Auth` secret, optionally per-match minted tokens | Ingest |
| CDN/WAF | Rate-based rules (per IP, per ASN), volumetric DDoS protection | All public GET endpoints |
| CDN cache | `immutable` long-TTL headers via the publish-cutoff model | Fragment GETs (absorbs ~all traffic, origin never sees repeat requests) |
| App (`play.ratelimit`) | Per-IP token bucket (`golang.org/x/time/rate` or Redis sliding window) on `/sync` | `/sync` specifically — the one uncacheable, compute-bearing endpoint |
| App | Per-match-token rate limit on `/sync` (cap calls/sec per match) | Detects spikes against a single match distinct from aggregate IP abuse |
| Router | Strict path/param validation (numeric fragment ranges, known matchID format) before handler logic runs | All public GETs — fail fast on malformed requests |
| App | Circuit breaker / load shedding (`503` + `Retry-After`) when `/sync` latency/error-rate crosses threshold | `/sync` under load — CS2 clients already retry/back off (same mechanism the `205 Reset Content` flow relies on) |

Explicitly **not used** (don't waste effort here): CAPTCHA, JS proof-of-work,
cookie/session continuity, browser TLS-fingerprint allowlisting (CS2's HTTP
client won't match expected browser JA3/JA4 fingerprints, so this would false-
positive against legitimate clients).

---

## 13. Build order

1. `broadcast` types + `metadata.MetadataStore` interface + `memory` impl +
   `store.FragmentStore` interface + `memstore` impl. Get ingest → play round trip
   working end-to-end against a local SRCDS instance, single process, no delay/
   publish-cutoff yet (publish immediately = cutoff 0).
2. `fsstore` + `http.ServeContent`; verify cache headers with `curl -I`.
3. Ingest `205 Reset Content` + origin auth + IP allowlist.
4. `resolver` + alias support (vanity public matchID → internal token,
   redirect support).
5. Delay support: `playback.Service` horizon/clamp logic against
   `MetadataStore.LatestFullBefore`. Verify with `delay=0` and `delay=T`
   both behave correctly against `memstore`/`memory`.
6. Admin API + minimal UI.
7. `s3store` behind the existing `FragmentStore` interface — handlers should
   require zero changes if the interface boundary was respected.
8. `redisstore` behind `MetadataStore` — same expectation, zero handler changes.
9. CDN-from-S3 direct serving for fragment GETs; confirm `/sync` remains the only
   endpoint hitting the app server in steady state.
10. Multi-instance: deploy 2+ `gotvd` replicas behind a plain round-robin LB,
    backed by shared Redis + S3; verify correctness under request distribution
    across instances (esp. the 205 check and `/sync` consistency).
11. Rate limiting + WAF rules + load testing (concurrent viewer fan-out,
    `singleflight` on any remaining proxied fragment path, tune CDN TTLs).
12. Testing pass per §14 — backfill any gaps in unit/integration coverage
    surfaced while building steps 1–11; do not treat this as deferred-to-the-end
    work in practice (see §14 for per-step expectations).

---

## 14. Testing strategy

Tests are written alongside each build-order step, not as a separate phase at
the end. This section defines what "done" means for each package in terms of
coverage, and what the integration suite must exercise.

### 14.1 Unit tests

- **`internal/broadcast`**: trivial, but cover any helper parsing/validation
  logic (e.g. fragment-number bounds checking) with table-driven tests.
- **`internal/metadata`**: a single **conformance test suite**
  (`testutil.RunMetadataStoreConformance(t, factory func() MetadataStore)`) that
  both `memory` and `redisstore` are run against, covering:
  - `BeginMatch` / `HasStarted` semantics (false before begin, true after)
  - `RecordFragment` + `FragmentMetaByRef` round trip
  - `LatestFullBefore` correctness: returns the newest FULL with
    `ReceivedAt <= horizon`, returns `ErrNotFound` when none qualify, correctly
    excludes fragments newer than horizon
  - `SetAlias` / `ResolveAlias` round trip and not-found behavior
  - `AcquireLock`: mutual exclusion (second acquire fails while held), release
    behavior, TTL expiry (use an injectable/fake clock where the backend allows
    it; for `redisstore` this becomes an integration test instead, see §14.2)
  - `DeleteMatch` removes all associated fragment/alias data
  - Concurrent `RecordFragment` calls for the same match don't corrupt state
    (run with `-race`)
- **`internal/store`**: same conformance-suite pattern
  (`testutil.RunFragmentStoreConformance`) run against `memstore` and `fsstore`
  (`s3store` covered in integration tests against a local S3-compatible
  backend, e.g. MinIO, not unit tests):
  - `PutFragment` then `GetFragment` returns identical bytes
  - `GetFragment` on a missing ref returns a clear not-found error
  - `PutFragment` does not require the caller to know size up front beyond what
    `io.Reader` provides (test with both a sized and a chunked reader)
  - `DeleteMatch` removes all fragments for that match, leaves others untouched
  - `PublicURL` returns `ErrUnsupported` for `fsstore`, a well-formed URL for
    `s3store`
- **`internal/playback`**: pure logic, no real backends — use a fake
  `MetadataStore` (hand-written or generated) and an injectable clock:
  - `Sync` with no delay returns the latest full
  - `Sync` with `delay > T` is clamped to `T`
  - `Sync` with `ExplicitFragment` set bypasses horizon logic entirely
  - `RtDelay`/`RcvAge` computed correctly against a fixed fake `now`
- **`internal/ingest`**: handler tests using `httptest.NewRecorder` +
  `httptest.NewRequest`, with fake `MetadataStore`/`FragmentStore`:
  - Missing/invalid `X-Origin-Auth` → `403`, no store calls made
  - `/full` or `/delta` before `/start` → `205`, no fragment bytes persisted
  - Valid `/start` → `BeginMatch` called with correctly parsed query params
  - Valid `/full`/`/delta` → `PutFragment` + `RecordFragment` both called with
    matching `FragmentRef`
  - Body streaming: assert the handler does not fully buffer large bodies
    (e.g. pass a reader that errors after N bytes if read twice, or assert
    `io.Copy`/passthrough behavior via a counting reader)
- **`internal/play`**: handler tests, fake `playback.Service` + `resolver`:
  - `/sync` JSON shape and `Cache-Control: no-store` header
  - Fragment GET sets `Cache-Control: public, max-age=31536000, immutable`
    plus `ETag`/`Last-Modified` when proxying
  - Alias resolution failure → `404`
  - Redirect path (vanity alias with a configured external target) → correct
    `30x` + `Location`
  - Rate limiter: requests beyond the configured per-IP/per-match threshold
    receive `429` (or `503` per the circuit-breaker design) — use a fake clock
    to make this deterministic rather than sleeping in tests
  - Malformed path params (non-numeric fragment, oversized fragment number)
    rejected before reaching `playback.Service` (assert via a fake that records
    whether it was called)
- **`internal/resolver`**: alias resolution, redirect-target logic, not-found
  behavior — fake `MetadataStore`.
- **`internal/admin`**: CRUD handler tests for matches/aliases/config, auth
  rejection for missing/invalid admin credentials.

All unit tests must run with `-race` in CI and must not require network access,
Redis, S3, or a real filesystem beyond `t.TempDir()` for `fsstore`.

### 14.2 Integration tests

Live under a separate build tag (e.g. `//go:build integration`) or a
`test/integration` directory, run via `go test -tags=integration ./...` in CI
against real backends started with `docker compose` (Redis + MinIO):

- **Redis-backed `MetadataStore`**: run the same conformance suite from §14.1
  against a real Redis instance, plus Redis-specific behavior not testable with
  fakes: TTL expiry actually removing keys, `AcquireLock` behavior across two
  separate client connections (simulating two server instances), atomicity of
  the `RecordFragment` pipeline under concurrent writers.
- **S3-backed `FragmentStore`** against MinIO: same conformance suite, plus
  verifying `Cache-Control` metadata is actually set on the stored object and
  read back correctly, and that `PutFragment` handles a body without a known
  `Content-Length` if your ingest path can produce one (chunked transfer
  encoding from SRCDS — verify SRCDS behavior here and adjust the interface if
  it never sends unsized bodies).
- **Full ingest → play round trip**, single process, `memory` + `memstore`:
  spin up `gotvd` on a random port via `httptest.NewServer` (or a real
  `net.Listen`), `POST` a synthetic `/start` + several `/full`/`/delta`
  fragments, then `GET /sync` and fragment endpoints, asserting byte-for-byte
  fidelity and correct `205` behavior on out-of-order delivery.
- **Multi-instance correctness**: run two `gotvd` processes pointed at the same
  Redis + MinIO, send fragment A to instance 1 and fragment B (next in
  sequence) to instance 2, then verify `/sync` against *either* instance
  reflects both — this is the test that actually validates the multi-instance
  design goal from §11, not just that each instance works in isolation.
- **Delay correctness end-to-end**: ingest a sequence of fragments with known
  `ReceivedAt` spacing (using an injectable clock in the test harness, not real
  sleeps), then assert `/sync?delay=X` for several values of `X` (including
  `0`, mid-range, and `> T`) returns the expected fragment number.
- **Rate limiting under load**: a small load-test-style integration test
  (not a full benchmark suite) that fires concurrent requests at `/sync` from
  a simulated single IP and asserts throttling kicks in at the configured
  threshold, and that distinct IPs/match tokens are not cross-throttled.

CI should run `go test ./...` (unit, fast, every push) and
`go test -tags=integration ./...` (slower, requires `docker compose up -d`
for Redis/MinIO) as a separate job.
