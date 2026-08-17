# pylsm

A log-structured merge-tree (LSM-tree) key/value storage engine, written
from scratch in pure stdlib Python. No dependencies, no C extensions —
just `bisect`, `struct`, `heapq`, and the filesystem.

The LSM-tree (O'Neil et al., 1996) is the storage backbone of LevelDB,
RocksDB, HBase, Cassandra, and ScyllaDB. Writes land in an in-memory
sorted structure (the **memtable**), get flushed to immutable sorted
on-disk files (**SSTables**), and **compaction** merges those files so
reads stay cheap and stale versions get garbage-collected.

```
WAL (append-only log, optional fsync)          ← every write lands here first
  │  replayed on open; torn tails truncated
  ▼
memtable (sorted list + bisect)
  │  puts/deletes; the newest data always lives here
  ▼
flush when full
  ▼
L0 SSTables (sorted runs, sparse index, bloom filter, real file seeks)
  │  point lookups check them L0 → L1 → L2, newest file first
  ▼
leveled compaction (overlap-based selection): when a level reaches the
table-count threshold, ALL of it is merged — newest version per key —
with the tables one level below whose key ranges overlap, into one new
table one level down. The merge into the deepest level is where
tombstones are garbage-collected: nothing older remains to shadow a
delete.
```

## Features

- **WAL** — every put/delete appends a length-prefixed record before the
  memtable sees it; a crash leaves a torn tail that is detected and
  truncated on reopen. Optional `fsync` per write.
- **Memtable** — a sorted list with `bisect`; the newest value for a key
  always lives here.
- **SSTables** — immutable sorted runs with a sparse in-memory index
  (one entry every N keys, seeked into the file on read), a per-table
  bloom filter that skips most absent-key lookups without touching disk,
  and length-prefixed records with per-record checksums.
- **Leveled compaction** — age-ordered levels (every table in L2 is older
  than every table in L1, older than every table in L0), whole-level
  merges with overlap selection, and tombstones GC'd at the deepest
  level.
- **Scan** — range queries with a merge over the memtable and all levels.
- **Stats** — every engine keeps a `stats` dict (lookups, hits, bloom
  admit/checks/false positives, compactions, tombstones collected).

## Usage

```python
from pylsm import LSMTree

db = LSMTree("/tmp/mydb")
db.put("alpha", "1")
db.put("beta", "2")
print(db.get("alpha"))      # ("value", "1", "memtable")
print(list(db.scan()))      # [("alpha", "1"), ("beta", "2")]
db.delete("alpha")          # tombstone: read as missing after reopen
db.close()
```

### CLI

```
pylsm --dir /tmp/mydb put alpha 1
pylsm --dir /tmp/mydb get alpha
pylsm --dir /tmp/mydb scan
pylsm --dir /tmp/mydb stats
```

## Tests

```sh
python3 -m unittest discover -s tests -v
```

The suite covers point lookups through memtable, WAL replay, and flushed
SSTables; overwrite/tombstone semantics; flush-by-capacity; range scans;
and reopen-after-close persistence.

## Design notes

- Keys and values are byte strings; the API is `put(key, value)` /
  `get(key)` / `delete(key)` / `scan(start=None, end=None)`.
- `get` returns `(kind, value, source)` where `kind` is `"value"`,
  `"tombstone"`, or `"missing"` — a deleted key reads as `None` the way
  a real store does, but the caller can tell the cases apart.
- `LSMTree(dir, memtable_capacity=…, compaction_threshold=…,
  index_interval=…, wal=True, wal_fsync=False)` tunes the knobs; the
  defaults are small enough to exercise compaction in a test run.
- Compaction runs synchronously in the calling thread (a production
  engine schedules it in the background; the demo keeps it deterministic).

## License

Apache-2.0. The engine is an original implementation; the LSM-tree
design it follows is from O'Neil et al., *The Log-Structured Merge-Tree*,
Acta Informatica 33, 1996.
