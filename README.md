# GFS

A from-scratch implementation of the **Google File System** in Go, built to
understand how a large-scale distributed file system works end to end.

> Reference: Sanjay Ghemawat, Howard Gobioff, Shun-Tak Leung.
> [*The Google File System*](https://research.google/pubs/the-google-file-system/), SOSP 2003.

**Status:** early development. Nothing runs yet; see the [roadmap](#roadmap).

## Architecture

GFS splits a file into fixed-size **chunks** and stores several copies of each
on different machines. There are three roles:

| Component       | Responsibility |
|-----------------|----------------|
| **Master**      | Holds all metadata: the namespace, the file → chunk mapping, and where each chunk's replicas live. Grants leases and makes placement decisions. Never handles file data. |
| **Chunkserver** | Stores chunks as local files and serves reads and writes on them. Reports the chunks it holds to the master through heartbeats. |
| **Client**      | A library that asks the master where the data lives, then reads and writes directly with the chunkservers. |

```
            metadata requests
  Client ─────────────────────────▶ Master
    │                                  ▲
    │ data reads / writes              │ heartbeats, chunk reports
    ▼                                  │
  Chunkserver   Chunkserver   Chunkserver
```

Components talk to each other over gRPC.

## Roadmap

- [ ] **Phase 1: Skeleton and happy path.** Master, chunkservers with heartbeats, client library, `put` / `get` / `ls` CLI, docker-compose cluster.
- [ ] **Phase 2: Leases and write ordering.** Chunk versions, primary leases, data flow separated from control flow.
- [ ] **Phase 3: Atomic record append.** Many concurrent writers on one file, with at-least-once semantics.
- [ ] **Phase 4: Master durability.** Operation log, checkpoints, full namespace with prefix locks.
- [ ] **Phase 5: Fault tolerance.** Re-replication, stale replica detection, checksums, garbage collection.

## Requirements

- Go 1.25+
- `protoc` with the Go and gRPC plugins (once the gRPC APIs land)
- Docker and Docker Compose (optional, for running a local cluster)

## Getting started

```bash
git clone https://github.com/Yakshith15/GFS.git
cd GFS
```

Build and run instructions will be added as the components come together in
Phase 1.

## License

[MIT](LICENSE)
