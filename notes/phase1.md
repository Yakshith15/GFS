# Phase 1: design notes

Brainstorm findings, written before any code. "Decided" means agreed;
"Open" means still to settle.

## Round 1: Master state

### What the master keeps in memory
| What                    | Key                 | Value                                         | Who owns / feeds it          |
|-------------------------|---------------------|-----------------------------------------------|------------------------------|
| Chunk handle counter    | —                   | next handle (uint64), starts at 1             | Master itself                |
| Namespace               | file path           | **ordered** list of chunk handles (index i = i-th chunk of the file) | Master, from client requests |
| Chunk locations         | chunk handle        | **set** of chunkserver addresses (no order)   | Chunkservers, via heartbeats |
| Chunkserver list        | chunkserver address | last heartbeat time, alive/dead               | Chunkservers, via heartbeats |

- The **chunkserver is the truth for locations**: its disk can fail or be wiped
  without the master knowing.
- The **master is the truth** for the namespace and the counter.

### Chunk handles
- A handle is just a chunk's ID. The master hands them out by counting
  (1, 2, 3, …). Only one master exists, so counting is enough to stay unique.
  No UUIDs are needed.
- Chunkservers store each chunk on disk as a file named after its handle.

### When chunks get created: lazily, on write
- `Create("/a.txt")` makes an **empty** file entry with no chunks.
- On a write, the client turns the offset into a chunk index and asks the
  master for the handle of (path, chunk index). If that chunk doesn't exist,
  the master creates it.
- **A write past the end of the file** (for example at 5 MB into a file with
  one chunk): the master creates every missing chunk up to that index, so the
  list has no gaps. Cost: some chunks get allocated empty.

### Who tells the chunkserver a chunk exists: the master
- The master picks the servers, calls each one "create empty chunk N", and
  waits for the replies before answering the client.
- A chunkserver **rejects writes for handles it doesn't know**, so clients
  can't invent chunks.
- **If one server fails to create:** try another live server.
  - Open: what if fewer servers succeed than the replica target? Either fail
    the client's request, or go ahead with fewer replicas.
  - Known gap, ignored in Phase 1: the create may have worked but its reply
    got lost. That leaves an orphan chunk on that server.

### Heartbeats vs. freshly created chunks
- Race: a heartbeat sent *before* chunk N was created can arrive *after* it,
  saying "I don't have N". The master must not drop the location because of it.
- Proposed rule for Phase 1 (to confirm): **heartbeats only add
  locations, never remove them.** A server leaves a chunk's location set only
  when that server is marked dead.
  - Trade-off: if a server silently loses a chunk, the master keeps listing it
    until the server dies. Readers must be ready to try another replica.

## Decided
- Replica target not reached on create → **the client gets an error**.
- **Heartbeats only add locations in Phase 1.** A server is removed from a
  chunk's locations only when it's marked dead.
- Deferred to Phase 5: noticing chunks a live server has lost. Ideas for the
  race when we get there:
  - **Grace period:** ignore "missing" for chunks created a few seconds ago.
  - **Sequence number:** chunkservers number their heartbeats; the master
    ignores any heartbeat older than the chunk's create.

## Round 2: Chunkservers and heartbeats

### Decided
- **No separate register call.** A server's first heartbeat registers it.
- A heartbeat carries the server's address and its list of chunk handles.
- Heartbeat interval and the missed-heartbeat limit are **configurable**
  (for example 30s × 3 in production, around 100ms in tests).

- A dead server is **marked dead**, not deleted. The master stops placing new
  chunks on it and removes it from every chunk's location set.
- A **second map, server → chunk handles**, makes that removal fast with no
  scan of every chunk.
  - Rule: the two location maps must always change **together, under the same
    lock**. Otherwise they drift apart.
- **A dead server comes back:** mark it alive again, and its next heartbeat
  re-adds its chunks ("only add"). Never wipe its data: it may hold the last
  copy, and Phase 1 has no re-replication. Missed writes while it was away
  get handled by version numbers (Phase 2).

### Open
- [ ] Ownership file on disk: likely unnecessary. The chunk files themselves
      (named by handle) are the truth, and a separate index can drift from them
      after a crash. Alternative: list the chunk directory at startup.
- [ ] What does the master reply to a heartbeat in Phase 1? (A plain OK is
      enough.)

## Round 3: Client read and write

### Read across a chunk boundary (worked example)
Read 300 KB at offset 900 KB, with chunk size 1024 KB:
1. Bytes 900 → 1200 KB cover **chunk index 0** (900 → 1024, 124 KB) and
   **chunk index 1** (0 → 176 KB). Index = offset ÷ chunk size; position
   inside the chunk = offset mod chunk size.
2. Ask the master for (path, index 0) and (path, index 1). It returns each
   one's handle and locations. Both can go in one request.
3. Pick one replica per chunk, read each piece, and join them in order.
### End of file
- The chunkserver holding the last chunk knows its real size.
- Reading past it gives a **short read**: return the bytes that exist plus an
  "end of file" signal. Fail only if the read *starts* past the end.
- **Reads never create chunks.** Asking the master for an index past the
  file's last chunk during a read gets "no such chunk". Only writes allocate.

### Location cache
- Key: **(path, chunk index)**, not the handle. The client doesn't know the
  handle until the master tells it. Value: handle + locations.
- An entry goes stale when a server dies or loses the chunk.
- The client finds out when a server is unreachable or says "don't have it".
  It then tries another replica, or drops the entry and asks the master again.
  (Optional: entries also expire after a timeout.)

### Phase 1 write, one replica fails
- The client reports an **error**. The replicas are now **out of sync**: one
  has old bytes, so a read can return old or new data depending on the
  replica. This is accepted in Phase 1. Phase 2 exists to fix it.

## File structure

```
GFS/
├── go.mod
├── cmd/
│   ├── master/main.go        program: flags → start master
│   ├── chunkserver/main.go   program: flags → start chunkserver
│   └── gfs/main.go           program: the CLI (put / get / ls)
├── proto/                    .proto definitions + generated code
├── internal/
│   ├── master/               master logic
│   ├── chunkserver/          chunkserver logic
│   ├── client/               client library (the CLI and tests use it)
│   └── testcluster/          master + N chunkservers in one process
├── docker-compose.yml
├── Dockerfile
└── notes/
```

- The client is a **library** (`internal/client`). The **CLI** is the program
  (`cmd/gfs`) that uses it.

## RPC calls (draft)

Grouped by receiver, which gives **2 gRPC services**.

**Master service**
- client → master: `Create(path)` → OK / already exists
- client → master: list files (for `ls`)
- client → master: get chunks **for write**: path + chunk indexes → handle +
  locations for each; creates missing chunks
- client → master: get chunks **for read**: same, but never creates; returns
  "no such chunk" past the end
- chunkserver → master: heartbeat: **own listening address** + chunk handles
  → OK

**Chunkserver service**
- client → chunkserver: read: handle, offset, length → bytes + end-of-file flag
- client → chunkserver: write: handle, offset, data → OK / error
- master → chunkserver: create empty chunk: handle → OK / error

Notes:
- As built in `proto/`: one `GetChunkAddresses` call with a READ/WRITE flag
  (READ = 0, so the default never creates chunks). The reply includes the
  file's chunk count, so `get` knows which indexes exist.
  `GetFileChunkMapping` was dropped as redundant.
- **Some requested indexes missing:** return the ones that exist (in request
  order) plus the count; no error. Missing indexes are always past the end of
  the file in Phase 1, since files only grow, so this is the chunk-level short
  read. **None exist** → `ErrChunkNotFound`.
- Over gRPC, an error drops the response message, so the client gets no count
  along with an error.
- **Index validation (read and write):** at most **50 chunks per file**
  (valid indexes 0–49, about 3.2 GB with 64 MB chunks). Any index ≥ 50 →
  `ErrInvalidIndex` for the whole call. Indexes are `uint64`, so they can't be
  negative; an underflowed huge value hits the limit. Duplicates are removed,
  and the result is sorted ascending (file order).
- **Empty index list = "just give me the count".** `get` sends an empty list
  first, then asks for the indexes it now knows exist.
- End of file on reads: **no flag.** Fewer bytes than requested means the read
  hit the end. The client must check this.
- The chunkserver must reject writes where offset + data length goes past the
  chunk size. The proto can't enforce it.
- The master doesn't need the byte offset, only path + chunk index.
- The heartbeat must carry the server's listening address. The address the
  master sees on the connection is the outgoing port, not the one clients can
  dial.

## Replica placement
- It is in Phase 1: when creating a chunk, pick which live servers hold it,
  spread out rather than always the first N.
- **Pick the live servers holding the fewest chunks** (count from the
  server → chunks map).
  - Only live servers. Dead ones are never picked.
  - N **different** servers: never two copies of one chunk on one server.
  - Update counts after each chunk. A single write can create several chunks
    (filling gaps), and they shouldn't all land on the same servers.
- Fewer live servers than the replica target → **error** (decided in Round 1).
  The master can't start chunkservers. It only learns about one from its
  first heartbeat.

## Master config
- `metadata.Config`, passed to `NewMetadataStore(cfg)`. It's not a global, so
  tests can run side by side with different settings.
- Fields and defaults (`DefaultConfig()`): replication factor 3, max chunks
  per file 50, heartbeat interval 30s, missed-heartbeat limit 3.
- **Validated** by `Config.Validate()`, which `NewMetadataStore` calls, so a
  bad config can never build a store (`ErrInvalidConfig`):
  - replication factor ≥ 1
  - max chunks per file ≥ 1
  - missed-heartbeat limit ≥ 1
  - heartbeat interval and create timeout > 0
- `Heartbeat` rejects an empty server address (`ErrInvalidAddress`).
- Master-only. Clients and chunkservers don't need these. Chunk size is the one
  value that must match everywhere; decide it when building the client and
  chunkserver.

## Heartbeats and dead servers (as built)
- Any heartbeat, from a new or known server, sets it **alive** and updates
  `lastSeen`. A dead server comes back on its next heartbeat.
- Dead servers stay in the location maps, but **reads leave them out** of
  `Addresses`. They reappear as soon as the server is alive again.
- **Orphan handles** (on disk but in no file) are recorded like any other.
  Cleaning them up is **Phase 5 GC**.

## Request context
- Every public store method takes the request's `ctx` first.
- `createMissingChunks` stops before each new chunk if `ctx` is done.
  `CreateChunk` derives each attempt's timeout from it, so a client giving up
  or timing out stops the master's work too. Chunks already created are kept
  (prefix rule).
- Context errors map to gRPC `Canceled` / `DeadlineExceeded`. A graceful
  shutdown no longer waits minutes for abandoned writes.

## Handle counter across master restarts
- The master keeps nothing on disk in Phase 1, so `nextHandle` restarts at 1.
- **Learned from heartbeats:** any reported handle ≥ `nextHandle` raises it
  past that handle.
- **Startup grace** (`StartupGracePeriod`, default 90s, i.e. heartbeat interval × missed limit, so a server that heartbeated just before startup still reports in time; flag `-startup-grace`,
  0 disables): for that long after startup, a write lookup that would create a
  **new** chunk gets `ErrWarmingUp` (gRPC `Unavailable`; the client retries).
  This gives chunkservers time to report existing handles. Writes to existing
  chunks, reads and `CreateFile` still work.
- Phase 4's operation log replaces this.

## Known issues (deferred)
- **Placement skew under concurrent creates:** `CreateChunk` picks the
  least-loaded servers under the lock, but locations are recorded only after
  the network calls. Simultaneous creates see the same counts and pick the
  same servers. Deferred to **Phase 5 rebalancing** (GC doesn't fix it).

## Errors over gRPC
- **No `Status` field in any reply.** Errors travel as gRPC status codes only.
  A reply is either a message or an error, never both.
- Store error → gRPC code (`server.toStatus`):
  | Store error | Code |
  |---|---|
  | `ErrFileExists` | `AlreadyExists` |
  | `ErrFileNotFound` | `NotFound` |
  | `ErrChunkNotFound` | `OutOfRange` (read past end) |
  | `ErrInvalidPath`, `ErrInvalidIndex`, `ErrInvalidAddress` | `InvalidArgument` |
  | `ErrNotEnoughServers` | `Unavailable` (worth retrying later) |
  | anything else | `Internal` |
- An unknown `OperationType` → `InvalidArgument`.

## Running the master
- `cmd/master` flags: `-addr` (default `:7000`), `-replication`, `-max-chunks`,
  `-heartbeat-interval`, `-missed-heartbeats`, `-create-timeout`. Defaults
  come from `DefaultConfig()`.
- A bad config exits with an error at startup.
- Ctrl-C or SIGTERM stops the gRPC server gracefully, stops the dead-server
  checker, and closes the chunkserver connections.

## Talking to chunkservers from the master
- The store doesn't know about gRPC. It depends on a small interface,
  `metadata.ChunkServerClient` (`CreateChunk(ctx, addr, handle) error`),
  passed into `NewMetadataStore(cfg, client)`.
- The real implementation is `internal/master/chunkclient`. It uses gRPC and
  **reuses one connection per address**. `cmd/master` plugs it in; unit tests
  plug in a fake.
- **Timeouts:** the store sets them, **per attempt**
  (`Config.CreateChunkTimeout`, default 5s), so one slow server can't use up
  the whole retry loop. The implementation just respects the context.

## Creating chunks on write (`createMissingChunks`)
- A handle goes into the file's chunk list **only after** its chunkservers
  have created it, so no one is ever handed a chunk with zero locations.
- **Placement with retries:** live servers sorted by fewest chunks; try each
  in turn until `replicationFactor` succeed. If the list runs out →
  `ErrNotEnoughServers`, and the write fails.
- **Partial creates aren't rolled back.** Servers that did create the chunk
  keep it as an orphan: nothing refers to it, so no client reaches it. Phase 5
  GC deletes it. (Eager delete can fail too; lazy GC is simpler. Paper §4.4.)
- **Concurrent creators: check on return.** If another writer filled the
  index while this one was creating, this one's chunk is dropped (orphan).
- **Several new chunks, one fails:** keep the successful prefix, stop, return
  the error. The file's chunk list never has a gap.

## Paths
- A valid path starts with `/`, and `/` is the only separator.
- Rejected with `ErrInvalidPath`:
  - empty segments (`/a//b.txt`)
  - the root `/` on its own
  - a trailing slash (`/a/`)
  - `.` or `..` segments
- Checked by every store method that takes a path: `CreateFile` and
  `GetChunks`.

## Chunkserver storage (`internal/chunkserver/storage`)
- **Layout:** one file per chunk, named by its handle (`<data-dir>/34`, no
  extension). The data dir is a parameter; the chunkserver runs only in Docker
  with `/gfs` (flag `-data-dir`). Tests use a temp dir.
- **Chunk size:** `common.DefaultChunkSize` = 64MB, shared with the client;
  passed in as a parameter (flag `-chunk-size`), must be > 0. Not enforced
  across the cluster in Phase 1.
- **Startup:** create the dir if missing, list it, parse each name as a
  `uint64` handle; skip folders and non-numeric names (`.DS_Store`, `foo`,
  `34.tmp`). The map is filled before serving. No separate manifest file: the
  chunk files are the record.
- **In memory:** `map[handle]*chunk`, each chunk holding a `sync.RWMutex`. The
  map has its own RWMutex, held only to touch the map, never during disk I/O.
- **CreateChunk:** check the map (read lock); exists → `ErrChunkExists`.
  Create the empty file without the lock, fsync it and the directory, then add
  the entry under the write lock. File errors return as-is (→ `Internal`).
- **ReadChunk:** `length` > chunk size → `ErrInvalidArgument`. Unknown handle →
  `ErrChunkNotFound`. Chunk read lock, open per request. Empty chunk at offset 0
  → empty data. Otherwise offset ≥ size on disk → `ErrOutOfRange`; else up to
  `length` bytes, cut at EOF.
- **WriteChunk:** unknown handle → `ErrChunkNotFound`. Chunk write lock.
  `offset + len(data)` > chunk size → `ErrInvalidArgument`; offset past current
  EOF → `ErrInvalidArgument`. Offset == EOF appends, below EOF overwrites.
  `WriteAt`, then fsync before acking.
- **Handles():** sorted map keys, for heartbeats.

## Chunkserver gRPC handlers (`internal/chunkserver/server`)
- `CreateChunk`, `WriteChunk`, `ReadChunk` call the storage and map its errors
  with `toStatus`: `ErrChunkExists` → AlreadyExists, `ErrChunkNotFound` →
  NotFound, `ErrOutOfRange` → OutOfRange, `ErrInvalidArgument` →
  InvalidArgument, anything else → Internal.
- **Pieces:** gRPC's default message limit is 4MB, so a 64MB chunk is never
  moved in one message. The client splits reads and writes into pieces of at
  most `common.MaxPieceSize` (1MB). The handler rejects a `length` or
  `len(data)` above it with InvalidArgument before touching storage.

## Chunkserver heartbeat (`internal/chunkserver/server/heartbeat.go`)
- `HeartbeatConfig{MasterAddr, AdvertiseAddr, Interval, Timeout}`; defaults
  30s interval (matches the master) and 5s per-call timeout. `Validate()`
  requires both addresses and positive durations (a zero interval would panic
  the ticker).
- **AdvertiseAddr** is the address the master hands to clients, so in Docker it
  is the service name (`chunkserver1:7001`), not `:7001`.
- `RunHeartbeat(ctx, masterClient, cfg)`: sends one heartbeat immediately at
  startup (so the master learns existing handles inside its 90s startup wait),
  then one per tick. Each sends the advertise address plus `store.Handles()`.
- **Failure:** log it and try again at the next tick; the chunkserver keeps
  serving. Stops when ctx is cancelled. The master client is created once by
  the caller and reused.

## Running the chunkserver (`cmd/chunkserver`)
- Flags: `-addr` (`:7001`), `-data-dir` (`/gfs`), `-chunk-size` (64MB),
  `-master` and `-advertise-addr` (both required), `-heartbeat-interval` (30s),
  `-heartbeat-timeout` (5s).
- Startup order: validate the heartbeat config → open storage (scan) → create
  the master client → listen → serve gRPC → start the heartbeat loop. Any
  startup error exits 1. SIGINT/SIGTERM cancels the heartbeat loop and does a
  graceful stop.

## Client library (`internal/client`)
- `New(Config)`; `DefaultConfig(masterAddr)`: chunk size 64MB, cache TTL 1m,
  RPC timeout 10s, 5 master attempts, backoff from 500ms doubling.
  `Validate()` checks all of them. `Close()` closes every connection.
- API: `Create(ctx, path)`, `List(ctx)`,
  `Write(ctx, path, offset, data) (n int, err)`,
  `Read(ctx, path, offset, length) ([]byte, error)`.
- **Master calls** retry only on `Unavailable`, with doubling backoff, up to
  `MaxAttempts`; every other error returns at once. Each call (master or
  chunkserver) gets its own `RPCTimeout`, bounded by the caller's ctx.
- **Cache:** (path, chunk index) → handle + locations, with a TTL. Lookups hit
  the cache first and ask the master only for misses (one request for all of
  them). A chunkserver `NotFound` removes the entry.
- **Read:** chunk index = offset ÷ chunk size. Each chunk is read in 1MB pieces.
  Each piece tries the replicas in the master's order; if all fail, drop the
  entry, ask the master once more, try that list, then error. A chunkserver
  `OutOfRange` counts as "no more data" (empty piece), `InvalidArgument`
  returns at once.
  - A chunk that comes back **short**: ask the master for the chunk count
    (one extra call, only in this case). Last chunk → return the bytes +
    `io.EOF`. Middle chunk → **fill the rest with zeros** (like a hole in a
    Linux file) and keep going, so byte i is always file offset + i.
  - An index the master says doesn't exist → bytes so far + `io.EOF`.
- **Write:** the master creates missing chunks. Each chunk is written in 1MB
  pieces, in order; each piece goes to every replica in parallel. The first
  failed piece stops the write and returns `n` = bytes fully written to every
  replica before it, plus the error. No retry.

## `gfs` CLI (`cmd/gfs`)
- `gfs [-master addr] [-chunk-size bytes] put|get|ls`. `-master` defaults to
  `master:7000` (the docker-compose service name); `-chunk-size` defaults to
  64MB and must match the chunkservers.
- **put <local> <remote>:** open the local file first (missing → error, nothing
  created), then `Create` (exists → error, nothing written). Stream the file
  one chunk-size slice at a time, each `Write` at the next offset, so memory
  stays at about one chunk. An empty file is only created.
- **get <remote> <local>:** read one chunk-size at a time until `io.EOF` into a
  temp file next to `<local>`, fsync, then rename over `<local>`. A failed get
  removes the temp file and leaves an existing `<local>` untouched.
- **ls:** one path per line.
- Usage errors (unknown command, wrong argument count, bad flag) print the
  usage and exit 2; any other error prints `gfs: ...` to stderr and exits 1.
- The commands take a small `fileSystem` interface, so tests use an in-memory
  fake instead of a cluster.

## Docker (`Dockerfile`, `docker-compose.yml`)
- **One image** (`gfs:phase1`) with all three binaries (`master`,
  `chunkserver`, `gfs`), built in a Go stage and copied onto Alpine. Every
  compose service uses it and picks its own command.
- **Services:** `master` (`:7000`), `chunkserver1..3` (`:7001` each, own data
  dir `/gfs`, advertise `chunkserverN:7001`, master `master:7000`), and `gfs`
  (the CLI, in the `cli` profile, so `up` doesn't start it).
- **Data:** each chunkserver has a named volume (`cs1-data`..`cs3-data`) at
  `/gfs`. `docker compose down` keeps them; `down -v` wipes them.
- **Files in and out:** `./data` on the host is mounted at `/data` in the `gfs`
  container (`/data/` is gitignored):
  ```
  docker compose up -d --build
  docker compose run --rm gfs put /data/photo.jpg /photo.jpg
  docker compose run --rm gfs get /photo.jpg /data/copy.jpg
  docker compose run --rm gfs ls
  ```
- The master refuses to create new chunks for its first 90s (startup wait), so
  a `put` right after `up` gets `Unavailable`.

## Process
- Agreed after Round 1: shorten the brainstorm: two more rounds
  (chunkservers + heartbeats, client read/write), then file structure.
  Failure handling and the test cluster get decided while coding.
