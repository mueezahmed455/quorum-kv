# quorum-kv

[![CI](https://github.com/mueezahmed455/quorum-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/mueezahmed455/quorum-kv/actions/workflows/ci.yml)

Minimal storage engine primitives written in pure Rust (`std` only, zero external crates, edition 2024):

1. **CRC32 (`src/lib.rs`)** — IEEE 802.3 reflected polynomial `0xEDB88320` (verified against `b"123456789" == 0xCBF43926`).
2. **Write-Ahead Log (`src/wal.rs`)** — File-backed append-only binary frame format:
   `[len: u32 LE][crc32: u32 LE][op: u8 (1=Put,2=Delete)][klen: u32 LE][vlen: u32 LE][key][val]`.
   - Truncates partial or corrupted *tail* frames back to the last valid offset.
   - Returns an explicit `WalError::MidLogCorruption` for corruption before EOF.
3. **Bloom Filter (`src/bloom.rs`)** — Fixed-size `u64` bitset with double hashing (`FNV-1a` + `SplitMix64`), zero false negatives.
4. **LSM / SSTable Engine (`src/storage.rs`)** — Sorted `BTreeMap` memtable with tombstone deletes, flush to immutable in-memory sorted `SsTable`s guarded by Bloom filters, newest-to-oldest point and range queries, optional on-disk WAL backing, and full compaction dropping obsolete tombstones.
5. **Deterministic 3-Node Raft Simulator (`src/raft.rs`)** — Seeded LCG PRNG, `RequestVote` elections with monotonic terms and up-to-date log checks, `AppendEntries` replication with log rollback, commit-index advancement honoring current-term quorum rules (majority = 2/3), `isolate(node)` / `heal()` partition injection, and explicit safety invariant checks:
   - No two leaders in the same term.
   - Committed entries present on every elected future leader.
   - Linearizable consistency across majority (every committed entry on ≥ 2/3 nodes; matching committed prefixes across all nodes).

## Honest Scope Note

- **No encryption-at-rest**: AES-256-GCM envelope encryption is intentionally omitted until a vetted cryptographic crate (such as `aes-gcm` or `ring`) is added. There is no custom/homemade crypto in this repository.
- **In-memory SSTables**: `Wal` is persisted and truncated on disk; `SsTable`s are immutable in-memory structures for this minimal build. Reopening `KvStore::open_wal` replays the WAL into the memtable.

## Run & Test

```sh
cargo test
cargo run
```
