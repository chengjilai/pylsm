#!/usr/bin/env python3
"""pylsm.lsm — a complete LSM-tree storage engine in pure stdlib Python.

SPDX-License-Identifier: Apache-2.0

The Log-Structured Merge-Tree (O'Neil et al., 1996) is the storage backbone
of LevelDB, RocksDB, HBase, Cassandra, ScyllaDB...: writes land in an
in-memory sorted structure (the *memtable*), get flushed to immutable,
sorted on-disk files (*SSTables*), and *compaction* merges those files so
reads stay cheap and stale versions are garbage-collected.

The engine runs the whole pipeline over one data directory:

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
  with the tables one level below whose key ranges overlap its own, into
  one new table one level down (L0 → L1 → L2). The merge into the deepest
  level, L2, is where tombstones are garbage-collected: nothing older
  remains to shadow a delete.

  * WAL       — every put/delete appends a length-prefixed record to
                wal.log *before* the memtable sees it (write-ahead). With
                wal_fsync on, each record is fsynced before being applied,
                so an acknowledged write survives power loss; with fsync
                off (the demo default — the classic durability/latency
                tradeoff) the log still guards against process death and
                makes reopen-replay cheap. On open the log is replayed
                into the memtable; a torn tail — a record cut short by a
                crash mid-append — is detected via its length prefix and
                truncated away. Each flush resets the log: everything in
                it has become durable in an SSTable.
  * memtable  — a genuinely sorted structure: parallel key/value arrays
                kept in order with bisect; puts upsert in place, deletes
                write tombstones (value None).
  * SSTable   — binary file: 20-byte header (magic, record count, level),
                sorted (key, value) records, a trailer with the sparse
                index (every Nth record's key + file offset), min/max
                keys and a per-file bloom filter, and a 12-byte footer
                pointing at the trailer. A point lookup range-checks
                min/max, consults the bloom filter (bit array, k double
                hashes — the classic space/time tradeoff: ~10 bits per
                key buy a skipped seek+scan for keys the file cannot
                contain), binary-searches the sparse index, seeks to the
                block, and scans at most `index_interval` records.
  * compaction— leveled, levels 0..2, overlap-based selection. L0 tables
                overlap arbitrarily (each flush can rewrite the same
                keys); compacting level L consumes ALL of L plus every
                level-(L+1) table whose [min, max] overlaps [min L, max L]
                (conservative but exact: a table's range covers every key
                it holds, so a non-overlapping table cannot shadow a key
                in the merged range). Consuming whole levels keeps tables
                age-ordered across levels — all of L2 is older than all of
                L1, older than all of L0 — so "newest version wins" is a
                matter of checking L0 → L1 → L2 in order. The k-way merge
                is streaming (heapq.merge — whole files are never loaded);
                per key the newest version wins; stale versions are
                dropped; tombstones are carried forward and garbage-
                collected only by the merge into the deepest level.
  * scan      — a range iterator that merges the memtable and every
                sstable oldest → newest (a stable k-way merge; the last
                record of each key group is the newest version), skipping
                tombstones, streaming at most one record per file at a
                time. A seeded range query in the workload demonstrates it.

Point lookups check the memtable first, then L0 → L1 → L2 newest-file
first within each level. The seeded workload (puts skewed to a hot key
range, deletes, gets) exercises the whole pipeline, verifies every live
key is still readable, runs a seeded range query, and prints the full LSM
state — memtable, every sstable per level, WAL, bloom/compaction counters
— plus a small benchmark (point-get latency by source, insert throughput
with and without flush activity).

Known simplifications, kept on purpose for a one-file demo:
  * memtable insert is O(n) (a sorted list, not a skiplist)
  * no real MANIFEST — on open, the data dir is scanned for sst-*.sst
    files and each file's level is read from its header
  * WAL fsync is off by default (see above); SSTables are fsynced only
    when the WAL is
  * compaction consumes whole levels — no sub-range picking, so L1→L2
    (and L2 self-compaction) fire only when key ranges are disjoint
    enough for L1 to accumulate. The self-test forces this; the seeded
    hot-range workload mostly exercises L0→L1 because every flush's
    range overlaps the L1 tables and re-absorbs them.
  * single process, no concurrency, no crash-consistency for SSTables

Run:
  python3 lsm_tree.py            # seed 42, 220 ops
  python3 lsm_tree.py 7 500      # custom seed / op count
"""

from __future__ import annotations

import bisect
import hashlib
import heapq
import itertools
import os
import random
import struct
import sys
import tempfile
import time

MAGIC = b"LSM2"                          # file-format magic (header + footer)
TOMBSTONE_LEN = 0xFFFF_FFFF_FFFF_FFFF    # value-length marker for tombstones

MEMTABLE_CAPACITY = 8        # entries in the memtable before a flush
COMPACTION_THRESHOLD = 4     # table count per level that triggers a compaction
INDEX_INTERVAL = 4           # sparse index: every Nth record gets an entry
BLOOM_BITS_PER_KEY = 10      # bloom filter sizing: m = n × bits/key
MAX_LEVEL = 2                # deepest level; tombstones die on the merge into it


# --------------------------------------------------------------------------
# On-disk SSTable format
# --------------------------------------------------------------------------

def _write_prefixed(f, s):
    """Length-prefixed UTF-8 string: 8-byte little-endian length + bytes."""
    b = s.encode()
    f.write(struct.pack("<Q", len(b)))
    f.write(b)


def _read_prefixed(f):
    (n,) = struct.unpack("<Q", f.read(8))
    return f.read(n).decode()


def _read_record(f):
    """One (key, value) record; value is None for a tombstone."""
    key = _read_prefixed(f)
    (vallen,) = struct.unpack("<Q", f.read(8))
    if vallen == TOMBSTONE_LEN:
        return key, None
    return key, f.read(vallen).decode()


# --------------------------------------------------------------------------
# Bloom filter: a bit array + k double hashes, per SSTable
# --------------------------------------------------------------------------

def _bloom_params(n, bits_per_key=BLOOM_BITS_PER_KEY):
    """Classic sizing for n keys: m = -n·ln p / ln²2 bits, k = (m/n)·ln 2
    hashes — with the default 10 bits/key, k ≈ 7 and p ≈ 1% false-positive
    rate. m is floored at 64 bits so tiny tables still get a real filter."""
    m = max(64, n * bits_per_key)
    k = max(1, int(round(m / n * 0.6931))) if n else 1
    return m, k


def _bloom_positions(key, m, k):
    """k bit positions via double hashing (pos_i = h1 + i·h2 mod m), so one
    16-byte digest yields all k hashes instead of k independent hashes."""
    d = hashlib.blake2b(key.encode(), digest_size=16).digest()
    h1 = int.from_bytes(d[:8], "little")
    h2 = int.from_bytes(d[8:], "little") | 1    # odd ⇒ the probe walks the ring
    return [(h1 + i * h2) % m for i in range(k)]


def _bloom_add(bits, m, k, key):
    for pos in _bloom_positions(key, m, k):
        bits[pos >> 3] |= 1 << (pos & 7)


def _bloom_check(bits, m, k, key):
    for pos in _bloom_positions(key, m, k):
        if not (bits[pos >> 3] >> (pos & 7)) & 1:
            return False
    return True                                  # "maybe" — could be a false positive


def _write_sstable_file(path, records, index_interval, level=0):
    """Write a sorted run of (key, value) records to `path`.

    Layout:
      header   : MAGIC, record count, level
      records  : sorted (key, value) pairs, tombstones as value-len marker
      trailer  : index count, min key, max key, bloom m, bloom k, bloom bits,
                 sparse index entries (key, absolute record offset)
      footer   : MAGIC, trailer offset
    """
    with open(path, "wb") as f:
        f.write(struct.pack("<4sQQ", MAGIC, len(records), level))
        index = []                              # (key, offset) every Nth record
        for i, (key, value) in enumerate(records):
            if i % index_interval == 0:
                index.append((key, f.tell()))
            _write_prefixed(f, key)
            if value is None:
                f.write(struct.pack("<Q", TOMBSTONE_LEN))
            else:
                _write_prefixed(f, value)
        index_start = f.tell()
        f.write(struct.pack("<Q", len(index)))
        _write_prefixed(f, records[0][0] if records else "")
        _write_prefixed(f, records[-1][0] if records else "")
        bloom_m, bloom_k = _bloom_params(len(records))
        f.write(struct.pack("<QQ", bloom_m, bloom_k))
        bits = bytearray((bloom_m + 7) // 8)
        for key, _ in records:                  # tombstoned keys stay in the filter
            _bloom_add(bits, bloom_m, bloom_k, key)
        f.write(bytes(bits))
        for key, offset in index:
            _write_prefixed(f, key)
            f.write(struct.pack("<Q", offset))
        f.write(struct.pack("<4sQ", MAGIC, index_start))


class SSTable:
    """An immutable sorted run on disk, with an in-memory sparse index
    and bloom filter."""

    __slots__ = ("path", "seq", "level", "count", "_index_start", "_index",
                 "_index_keys", "_first", "_last", "size",
                 "_bloom_m", "_bloom_k", "_bloom")

    def __init__(self, path, seq, level, count, index, index_start, first, last,
                 size, bloom_m, bloom_k, bloom_bits):
        self.path = path
        self.seq = seq
        self.level = level
        self.count = count                      # number of records
        self._index_start = index_start         # trailer offset (scan boundary)
        self._index = index                     # [(key, offset), ...]
        self._index_keys = [k for k, _ in index]
        self._first = first                     # None when the table is empty
        self._last = last
        self.size = size                        # bytes on disk
        self._bloom_m = bloom_m
        self._bloom_k = bloom_k
        self._bloom = bloom_bits

    @property
    def name(self):
        return f"sst-{self.seq:04d}.sst"

    def __repr__(self):
        rng = f"[{self._first} .. {self._last}]" if self.count else "[empty]"
        return f"<SSTable L{self.level} {self.name} {self.count} records {rng}>"

    def iter_records(self):
        """Stream (key, value) pairs in key order — the only thing
        compaction and scans need, so a merge never loads whole files."""
        with open(self.path, "rb") as f:
            magic, count, _level = struct.unpack("<4sQQ", f.read(20))
            assert magic == MAGIC
            for _ in range(count):
                yield _read_record(f)

    def get(self, key, stats=None):
        """Point lookup in this file: (kind, value), kind in value/tombstone/missing."""
        if self.count == 0 or not (self._first <= key <= self._last):
            return ("missing", None)            # min/max range check
        if stats is not None:
            stats["bloom_checks"] += 1
            if not _bloom_check(self._bloom, self._bloom_m, self._bloom_k, key):
                stats["bloom_skips"] += 1       # no seek, no scan — filter paid off
                return ("missing", None)
            stats["bloom_admit"] += 1
        i = bisect.bisect_right(self._index_keys, key) - 1
        with open(self.path, "rb") as f:
            f.seek(self._index[max(i, 0)][1])   # jump to the block, then scan
            while f.tell() < self._index_start:
                k, v = _read_record(f)
                if k == key:
                    if stats is not None:
                        stats["bloom_true"] += 1
                    return ("tombstone", None) if v is None else ("value", v)
                if k > key:
                    break
        if stats is not None:
            stats["bloom_fp"] += 1              # admitted, then found absent
        return ("missing", None)


def load_sstable(path):
    """Open an sstable the way a manifest would: footer → trailer → header.
    The level and record count come from the header; the seq from the name."""
    seq = int(os.path.basename(path)[4:-4])    # "sst-0012.sst" → 12
    size = os.path.getsize(path)
    with open(path, "rb") as f:
        magic, count, level = struct.unpack("<4sQQ", f.read(20))
        assert magic == MAGIC, f"bad sstable header: {path}"
        f.seek(size - 12)
        magic, index_start = struct.unpack("<4sQ", f.read(12))
        assert magic == MAGIC, f"bad sstable footer: {path}"
        f.seek(index_start)
        (nidx,) = struct.unpack("<Q", f.read(8))
        min_key = _read_prefixed(f)
        max_key = _read_prefixed(f)
        bloom_m, bloom_k = struct.unpack("<QQ", f.read(16))
        bloom_bits = f.read((bloom_m + 7) // 8) if bloom_m else b""
        index = []
        for _ in range(nidx):
            index.append((_read_prefixed(f), struct.unpack("<Q", f.read(8))[0]))
    return SSTable(path, seq, level, count, index, index_start,
                   min_key if count else None, max_key if count else None, size,
                   bloom_m, bloom_k, bloom_bits)


# --------------------------------------------------------------------------
# Memtable: a sorted in-memory structure
# --------------------------------------------------------------------------

class Memtable:
    """Parallel key/value arrays kept in key order with bisect.

    Real engines use a skiplist or an AVL tree; a sorted list is the same
    idea and plenty for a demo — O(log n) lookups, O(n) insertion. Deletes
    are tombstones (value None), so a key's newest version — in the
    memtable or in an SSTable — is always enough to answer a lookup.
    """

    def __init__(self, capacity):
        self.capacity = capacity
        self._keys: list[str] = []
        self._values: list[str | None] = []

    def __len__(self):
        return len(self._keys)

    def __repr__(self):
        return f"<Memtable {len(self)}/{self.capacity}>"

    def is_full(self):
        return len(self._keys) >= self.capacity

    def get(self, key):
        i = bisect.bisect_left(self._keys, key)
        if i < len(self._keys) and self._keys[i] == key:
            v = self._values[i]
            return ("tombstone", None) if v is None else ("value", v)
        return ("missing", None)

    def put(self, key, value):
        i = bisect.bisect_left(self._keys, key)
        if i < len(self._keys) and self._keys[i] == key:
            self._values[i] = value             # upsert: newest version wins
        else:
            self._keys.insert(i, key)           # keep the array sorted
            self._values.insert(i, value)

    def delete(self, key):
        self.put(key, None)                     # tombstone

    def sorted_items(self):
        return list(zip(self._keys, self._values))


# --------------------------------------------------------------------------
# Write-ahead log
# --------------------------------------------------------------------------

def _bytes_prefixed(s):
    """Length-prefixed bytes (the in-memory twin of _write_prefixed)."""
    b = s.encode()
    return struct.pack("<Q", len(b)) + b


def _unprefixed_bytes(b, off):
    """Read one length-prefixed string out of a byte string; (value, next offset)."""
    (n,) = struct.unpack("<Q", b[off:off + 8])
    return b[off + 8:off + 8 + n].decode(), off + 8 + n


def _wal_make_record(op, key, value=None):
    """WAL record: 8-byte payload length + op byte + prefixed key [+ value].
    The length prefix is what makes torn-tail detection possible: a record
    whose prefix claims more bytes than remain was cut short by a crash."""
    payload = op + _bytes_prefixed(key)
    if op == b"P":
        payload += _bytes_prefixed(value)
    return struct.pack("<Q", len(payload)) + payload


def _parse_wal_payload(payload):
    op = payload[:1]
    key, off = _unprefixed_bytes(payload, 1)
    value = None
    if op == b"P":
        value, _ = _unprefixed_bytes(payload, off)
    return op, key, value


def _wal_read_records(path):
    """Replay pass: read valid records, remember the last good offset, and
    flag a torn tail (a trailing record truncated by a crash mid-append)."""
    records = []
    last_good = 0
    torn = False
    with open(path, "rb") as f:
        while True:
            hdr = f.read(8)
            if len(hdr) == 0:
                break                           # clean end of log
            if len(hdr) < 8:
                torn = True                     # torn length prefix
                break
            (n,) = struct.unpack("<Q", hdr)
            payload = f.read(n)
            if len(payload) < n:
                torn = True                     # torn payload
                break
            try:
                op, key, value = _parse_wal_payload(payload)
            except (struct.error, UnicodeDecodeError, ValueError, IndexError):
                torn = True                     # corrupt record: treat as torn
                break
            records.append((op, key, value))
            last_good = f.tell()
    return records, last_good, torn


# --------------------------------------------------------------------------
# The LSM tree: WAL + memtable + leveled SSTables + compaction + scans
# --------------------------------------------------------------------------

class LSMTree:
    """WAL in front, memtable in the middle, leveled SSTable runs behind.

    `levels[l]` holds level-l tables oldest → newest. Levels are strictly
    age-ordered: every table in L2 is older than every table in L1, older
    than every table in L0 — a whole level is always consumed in one
    compaction, which is what keeps that true. Newer files win on
    duplicate keys; lookups check L0 → L1 → L2, newest file first.
    """

    def __init__(self, data_dir, memtable_capacity=MEMTABLE_CAPACITY,
                 compaction_threshold=COMPACTION_THRESHOLD,
                 index_interval=INDEX_INTERVAL, wal=True, wal_fsync=False,
                 quiet=False):
        if compaction_threshold < 3:
            raise ValueError("compaction_threshold must be >= 3 "
                             "(compaction must reduce the file count)")
        self.dir = data_dir
        os.makedirs(self.dir, exist_ok=True)
        self.memtable_capacity = memtable_capacity
        self.compaction_threshold = compaction_threshold
        self.index_interval = index_interval
        self.wal_fsync = wal_fsync
        self.quiet = quiet
        self.mem = Memtable(memtable_capacity)
        self.levels: dict[int, list[SSTable]] = {l: [] for l in range(MAX_LEVEL + 1)}
        self.stats = dict(puts=0, deletes=0, flushes=0, compactions=0,
                          comp_l0=0, comp_l1=0, comp_l2=0,
                          merged_in=0, merged_out=0, stale=0, tombstones_gc=0,
                          lookups=0, hit_mem=0, hit_sst=0, misses=0,
                          bloom_checks=0, bloom_skips=0, bloom_admit=0,
                          bloom_true=0, bloom_fp=0, scans=0, scan_keys=0,
                          wal_replayed=0, wal_torn=0)
        # "Manifest" = directory scan: every sst-*.sst, level from its header.
        seqs = []
        for name in sorted(os.listdir(self.dir)):
            if not (name.startswith("sst-") and name.endswith(".sst")):
                continue
            table = load_sstable(os.path.join(self.dir, name))
            self.levels[table.level].append(table)
            seqs.append(table.seq)
        for l in self.levels:
            self.levels[l].sort(key=lambda t: t.seq)
        self._next_seq = max(seqs) + 1 if seqs else 0
        # WAL: open for append; replay whatever survived the last crash.
        self.wal_path = os.path.join(self.dir, "wal.log")
        self.wal_bytes = 0
        self.wal_f = open(self.wal_path, "ab") if wal else None
        if wal and os.path.getsize(self.wal_path) > 0:
            records, last_good, torn = _wal_read_records(self.wal_path)
            if torn:
                os.truncate(self.wal_path, last_good)   # drop the torn tail
                self.stats["wal_torn"] = 1
                if self.wal_fsync:                      # make the truncation durable
                    self.wal_f.flush()
                    os.fsync(self.wal_f.fileno())
            self.stats["wal_replayed"] = len(records)
            for op, key, value in records:
                if op == b"P":
                    self.mem.put(key, value)
                else:
                    self.mem.delete(key)
                self._maybe_flush()       # a replayed flood can fill the memtable
            self.wal_bytes = os.path.getsize(self.wal_path)
            if not quiet:
                print(f"── wal replay: {len(records)} records, "
                      f"{'torn tail truncated' if torn else 'clean shutdown'} ──")
        self._assert_invariants()

    # ---- writes ---------------------------------------------------------

    def put(self, key, value):
        self.stats["puts"] += 1
        if self.wal_f is not None:
            self._wal_append(b"P", key, value)   # write-ahead: durable first
        self.mem.put(key, value)
        self._maybe_flush()

    def delete(self, key):
        self.stats["deletes"] += 1
        if self.wal_f is not None:
            self._wal_append(b"D", key)
        self.mem.delete(key)
        self._maybe_flush()

    def close(self):
        if self.wal_f is not None:
            self.wal_f.close()
            self.wal_f = None

    def _wal_append(self, op, key, value=None):
        rec = _wal_make_record(op, key, value)
        self.wal_f.write(rec)
        self.wal_bytes += len(rec)
        if self.wal_fsync:                         # durability before visibility
            self.wal_f.flush()
            os.fsync(self.wal_f.fileno())

    def _wal_reset(self):
        """A flush made everything in the log durable as an SSTable, so the
        log starts a fresh epoch (truncate instead of delete keeps the file
        in place for the next appends)."""
        if self.wal_f is not None:
            self.wal_f.seek(0)
            self.wal_f.truncate(0)
            if self.wal_fsync:
                self.wal_f.flush()
                os.fsync(self.wal_f.fileno())
            self.wal_bytes = 0

    def flush(self, reason):
        """Write the memtable out as a new immutable L0 SSTable, start fresh."""
        if not self.mem:
            return
        records = self.mem.sorted_items()
        seq = self._next_seq
        self._next_seq += 1
        path = os.path.join(self.dir, f"sst-{seq:04d}.sst")
        _write_sstable_file(path, records, self.index_interval, level=0)
        if self.wal_fsync:
            # fsync the sstable BEFORE the wal resets, or a crash could
            # lose data the log no longer protects.
            with open(path, "rb") as f:
                os.fsync(f.fileno())
        table = load_sstable(path)         # read back the on-disk format
        self.levels[0].append(table)
        self.stats["flushes"] += 1
        n_tomb = sum(1 for _, v in records if v is None)
        if not self.quiet:
            print(f"── flush ({reason}): {len(records)} records "
                  f"({len(records) - n_tomb} values, {n_tomb} tombstones) → {table.name} ──")
        self.mem = Memtable(self.memtable_capacity)
        self._wal_reset()
        self._maybe_compact()

    # ---- read path ------------------------------------------------------

    def get(self, key):
        """Point lookup: memtable first, then L0 → L1 → L2, newest file
        first within each level.

        Returns (kind, value, source); kind is "value", "tombstone" or
        "missing" — a deleted key reads as None, like a real key-value store.
        """
        self.stats["lookups"] += 1
        kind, value = self.mem.get(key)
        if kind != "missing":
            self.stats["hit_mem"] += 1
            return kind, value, "memtable"
        for level in range(MAX_LEVEL + 1):          # L0 is newest, L2 oldest
            for table in reversed(self.levels[level]):
                kind, value = table.get(key, self.stats)
                if kind != "missing":
                    self.stats["hit_sst"] += 1
                    return kind, value, f"L{table.level} {table.name}"
        self.stats["misses"] += 1
        return "missing", None, None

    def scan(self, start=None, end=None):
        """Yield (key, value) for live keys with start <= key <= end, in key
        order, newest version per key, tombstones skipped. Streaming: the
        merge holds at most one record per source in memory at a time."""
        def in_range(items):
            it = iter(items)
            if start is not None:
                it = itertools.dropwhile(lambda kv: kv[0] < start, it)
            if end is not None:
                it = itertools.takewhile(lambda kv: kv[0] <= end, it)
            return it
        self.stats["scans"] += 1
        sources = []
        for level in range(MAX_LEVEL, -1, -1):      # oldest data first
            for t in self.levels[level]:
                sources.append(in_range(t.iter_records()))
        sources.append(in_range(self.mem.sorted_items()))   # memtable is newest
        stream = heapq.merge(*sources, key=lambda kv: kv[0])
        for key, group in itertools.groupby(stream, key=lambda kv: kv[0]):
            value = list(group)[-1][1]              # last record = newest version
            if value is None:
                continue                            # tombstone: not live
            self.stats["scan_keys"] += 1
            yield key, value

    # ---- compaction -----------------------------------------------------

    def _maybe_flush(self):
        if self.mem.is_full():
            self.flush("memtable full")

    def _maybe_compact(self):
        """Compaction cascade: keep compacting the lowest level that is over
        the threshold — an L0→L1 compaction may push L1 over it, and so on
        down to L2, which compacts into itself (a pure garbage-collection
        pass)."""
        while True:
            if len(self.levels[0]) >= self.compaction_threshold:
                self._compact_level(0)
            elif len(self.levels[1]) >= self.compaction_threshold:
                self._compact_level(1)
            elif len(self.levels[2]) >= self.compaction_threshold:
                self._compact_level(2)
            else:
                break

    def _compact_level(self, level):
        """Merge ALL of `level` with the tables one level down whose key
        ranges overlap [min L, max L], newest-wins, into one new table in
        the level below (L2 compacts into itself).

        Overlap-based selection is conservative but exact: a table's
        [min, max] covers every key it holds, so a non-overlapping table
        cannot shadow any key in the merged range — which is what makes
        dropping stale versions, and (into the deepest level) tombstones,
        safe.
        """
        emit = level + 1 if level < MAX_LEVEL else level
        selected = self.levels[level]               # the whole level is consumed
        assert all(t.count for t in selected)
        lo = min(t._first for t in selected)
        hi = max(t._last for t in selected)
        overlap = []
        if emit != level:
            overlap = [t for t in self.levels[emit]
                       if t.count and t._first <= hi and t._last >= lo]
        inputs = overlap + selected     # oldest → newest; group[-1] wins
        # Streaming k-way merge. heapq.merge is stable, so when several
        # files share a key, the group arrives oldest → newest and the
        # last record of the group is the newest version.
        stream = heapq.merge(*(t.iter_records() for t in inputs), key=lambda kv: kv[0])
        out = []
        merged_in = stale = tombstones_gc = 0
        gc = emit == MAX_LEVEL          # deepest level: nothing older can shadow
        for key, group in itertools.groupby(stream, key=lambda kv: kv[0]):
            group = list(group)
            merged_in += len(group)
            newest_val = group[-1][1]
            if newest_val is None and gc:
                tombstones_gc += len(group)   # the delete is final here
                continue
            out.append((key, newest_val))
            stale += len(group) - 1           # older versions of this key
        assert merged_in == len(out) + stale + tombstones_gc
        assert all(out[i][0] <= out[i + 1][0] for i in range(len(out) - 1))
        for t in inputs:
            os.remove(t.path)                 # old runs are gone
        if not out:                           # everything was tombstones
            self.levels[level] = []
            if emit != level:
                self.levels[emit] = [t for t in self.levels[emit] if t not in inputs]
            self.stats["compactions"] += 1
            self.stats[f"comp_l{level}"] += 1
            self.stats["merged_in"] += merged_in
            self.stats["stale"] += stale
            self.stats["tombstones_gc"] += tombstones_gc
            names = ", ".join(t.name for t in inputs)
            if not self.quiet:
                print(f"── compact L{level}→L{emit}: {len(inputs)} tables ({names}) → "
                      f"nothing left (all tombstones GC: {tombstones_gc}) ──")
            self._assert_invariants()
            return
        seq = self._next_seq
        self._next_seq += 1
        path = os.path.join(self.dir, f"sst-{seq:04d}.sst")
        _write_sstable_file(path, out, self.index_interval, level=emit)
        merged = load_sstable(path)
        self.levels[level] = [t for t in self.levels[level] if t not in inputs]
        if emit == level:
            self.levels[level].append(merged)
        else:
            self.levels[emit] = ([t for t in self.levels[emit] if t not in inputs]
                                 + [merged])
        self.stats["compactions"] += 1
        self.stats[f"comp_l{level}"] += 1
        self.stats["merged_in"] += merged_in
        self.stats["merged_out"] += len(out)
        self.stats["stale"] += stale
        self.stats["tombstones_gc"] += tombstones_gc
        names = ", ".join(t.name for t in inputs)
        if not self.quiet:
            print(f"── compact L{level}→L{emit}: {len(inputs)} tables ({names}) → "
                  f"{merged.name}: {merged_in} records in → {len(out)} out "
                  f"(stale {stale}, tombstones GC {tombstones_gc}) ──")
        self._assert_invariants()

    def _assert_invariants(self):
        """The structural invariants leveled compaction relies on: within a
        level, tables are oldest → newest by seq; and every table in a
        higher level is strictly older than every table in the level below
        (all of L2 < all of L1 < all of L0)."""
        for level, tables in self.levels.items():
            seqs = [t.seq for t in tables]
            assert seqs == sorted(seqs), f"level {level} not age-ordered: {seqs}"
        for level in range(1, MAX_LEVEL + 1):
            older, newer = self.levels[level], self.levels[level - 1]
            if older and newer:
                assert max(t.seq for t in older) < min(t.seq for t in newer), \
                    f"level {level} tables must be older than level {level - 1}"

    # ---- introspection --------------------------------------------------

    def status(self):
        s = self.stats
        lines = ["=" * 62, "LSM state", "=" * 62]
        lines.append(f"data dir        : {self.dir}")
        wal = "on" if self.wal_f is not None else "off"
        lines.append(f"wal             : {wal}, fsync {'on' if self.wal_fsync else 'off'}, "
                     f"{self.wal_bytes} B, {s['wal_replayed']} records replayed, "
                     f"{s['wal_torn']} torn tail(s) truncated")
        entries = self.mem.sorted_items()
        if entries:
            lines.append(f"memtable        : {len(entries)}/{self.mem.capacity} entries  "
                         f"[{', '.join(k for k, _ in entries)}]")
        else:
            lines.append(f"memtable        : 0/{self.mem.capacity} entries (empty)")
        nfiles = sum(len(t) for t in self.levels.values())
        lines.append(f"sstables        : {nfiles} file(s), levels 0..{MAX_LEVEL}, "
                     f"oldest → newest per level")
        for level in range(MAX_LEVEL + 1):
            for i, t in enumerate(self.levels[level]):
                rng = f"[{t._first} .. {t._last}]" if t.count else "[empty]"
                mark = "  ← newest" if i == len(self.levels[level]) - 1 else ""
                lines.append(f"  L{level} {t.name:<11} {t.count:>3} records  {rng:<36} "
                             f"{t.size:>4} B  bloom {t._bloom_m}b×{t._bloom_k}h{mark}")
        lines.append("counters:")
        lines.append(f"  writes       : {s['puts']} puts, {s['deletes']} deletes")
        lines.append(f"  flushes      : {s['flushes']}")
        if s["compactions"]:
            lines.append(f"  compactions  : {s['compactions']}  "
                         f"(L0→L1 {s['comp_l0']}, L1→L2 {s['comp_l1']}, L2 self {s['comp_l2']})  "
                         f"{s['merged_in']} in → {s['merged_out']} out, "
                         f"stale {s['stale']}, tombstones GC {s['tombstones_gc']}")
        else:
            lines.append("  compactions  : 0")
        lines.append(f"  lookups      : {s['lookups']}  (memtable {s['hit_mem']}, "
                     f"sstables {s['hit_sst']}, miss {s['misses']})")
        absent = s["bloom_skips"] + s["bloom_fp"]
        rate = f"{s['bloom_fp'] / absent:.2%}" if absent else "n/a"
        lines.append(f"  bloom        : {s['bloom_checks']} probes, "
                     f"{s['bloom_skips']} seeks skipped, "
                     f"{s['bloom_fp']} false positives ({rate} of absent-key probes)")
        lines.append(f"  scans        : {s['scans']} ({s['scan_keys']} keys emitted)")
        return "\n".join(lines)


# --------------------------------------------------------------------------
# Demo driver: format self-test + seeded workload + verification + bench
# --------------------------------------------------------------------------

def self_test(data_dir):
    """Deterministic checks (no rng): sstable round-trip with bloom, WAL
    replay + torn-tail truncation, leveled compaction through L2 (overlap
    selection, newest-wins, tombstone GC, L2 self-compaction) and scans."""
    # -- 1. sstable format round-trip + bloom --------------------------------
    path = os.path.join(data_dir, "sst-0099.sst")
    records = [("alpha", "1"), ("bravo", None), ("charlie", "3"),
               ("delta", "4"), ("echo", "5")]
    _write_sstable_file(path, records, index_interval=2, level=1)
    t = load_sstable(path)
    assert t.seq == 99 and t.level == 1          # seq from name, level from header
    assert t.get("alpha") == ("value", "1")      # first record, index hit
    assert t.get("bravo") == ("tombstone", None)  # scanned from record 0
    assert t.get("charlie") == ("value", "3")    # index hit
    assert t.get("del") == ("missing", None)     # scanned inside a block
    assert t.get("echo") == ("value", "5")       # last record
    assert t.get("zzz") == ("missing", None)     # rejected by the range check
    assert all(_bloom_check(t._bloom, t._bloom_m, t._bloom_k, k) for k, _ in records)
    assert list(t.iter_records()) == records     # streaming read-back
    os.remove(path)
    print("self-test: sstable round-trip + bloom ok")
    # -- 2. WAL: replay + torn-tail truncation --------------------------------
    d = os.path.join(data_dir, "wal-test")
    os.makedirs(d, exist_ok=True)
    t = LSMTree(d, memtable_capacity=64, wal=True, wal_fsync=True, quiet=True)
    t.put("a", "1")
    t.put("b", "2")
    t.delete("c")
    t.close()
    with open(os.path.join(d, "wal.log"), "ab") as f:   # simulate a crash mid-append
        f.write(struct.pack("<Q", 1000))               # length prefix...
        f.write(b"half a record")                      # ...but no payload
    t = LSMTree(d, memtable_capacity=64, wal=True, quiet=True)   # reopen
    assert t.get("a")[:2] == ("value", "1")
    assert t.get("b")[:2] == ("value", "2")
    assert t.get("c")[1] is None                       # delete survived replay
    assert t.stats["wal_replayed"] == 3 and t.stats["wal_torn"] == 1
    with open(os.path.join(d, "wal.log"), "rb") as f:
        assert b"half a record" not in f.read()        # tail was truncated
    t.close()
    print("self-test: wal replay + torn-tail truncation ok")
    # -- 3. leveled compaction L0→L1→L2: newest-wins, tombstone GC, scans -----
    #    Disjoint key regions (k, a, b) let L1 accumulate and drive L1→L2;
    #    L2 reaches the threshold for a self-compaction (pure GC pass).
    d = os.path.join(data_dir, "leveled-test")
    os.makedirs(d, exist_ok=True)
    lsm = LSMTree(d, memtable_capacity=4, compaction_threshold=3,
                  index_interval=2, wal=False, quiet=True)
    live = {}

    def put(key, value):
        lsm.put(key, value)
        live[key] = value

    def rm(key):
        lsm.delete(key)
        live.pop(key, None)

    for i in range(1, 37):                       # region k: 9 flushes → L2(k)
        put(f"k{i:02d}", f"v{i:02d}")
    for i in range(1, 37):                       # region a: 9 flushes → L2(k+a)
        put(f"a{i:02d}", f"va{i:02d}")
    for i in range(1, 73):                       # region b: 18 flushes
        put(f"b{i:02d}", f"vb{i:02d}")
        if i == 33:
            rm("b33")                            # tombstone; GC'd by the L1→L2 merge
    put("k05", "v5b")                            # newest-wins updates, then
    put("a20", "vA20")                           # a c region to create L1 vs L2
    put("b07", "vB07")                           # overlap — the cross-level case
    for i in range(1, 14):
        put(f"c{i:02d}", f"vc{i:02d}")
    s = lsm.stats
    assert s["comp_l0"] == 13 and s["comp_l1"] == 4 and s["comp_l2"] == 1
    assert s["tombstones_gc"] == 1
    # Final shape: L2 holds the whole k+a+b dataset minus the GC'd b33
    # (143 = 36+36+71 records), L1 the c-region merge (12 = 3 flushes), L0 one flush.
    assert len(lsm.levels[0]) == 1 and len(lsm.levels[1]) == 1 and len(lsm.levels[2]) == 1
    assert lsm.levels[2][0].count == 143 and lsm.levels[1][0].count == 12
    assert lsm.get("k05")[:2] == ("value", "v5b")    # L1 newer than L2's copy
    assert lsm.get("a20")[:2] == ("value", "vA20")
    assert lsm.get("b07")[:2] == ("value", "vB07")
    assert lsm.get("b33")[1] is None                 # tombstone, GC'd out of L2
    got = list(lsm.scan())
    assert got == sorted(live.items())               # full scan == workload belief
    assert list(lsm.scan("a19", "a21")) == [("a19", "va19"), ("a20", "vA20"),
                                            ("a21", "va21")]
    assert list(lsm.scan("k05", "k05")) == [("k05", "v5b")]
    lsm._assert_invariants()
    print(f"self-test: leveled compaction ok (L0→L1 {s['comp_l0']}, L1→L2 "
          f"{s['comp_l1']}, L2 self {s['comp_l2']}, tombstones GC {s['tombstones_gc']}, "
          f"scan {len(got)} keys)")


def run_workload(lsm, seed, ops):
    """Seeded mix of puts (hot-key skewed), deletes and point lookups."""
    rng = random.Random(seed)
    hot = [f"user:{i:04d}" for i in range(12)]      # hot range, 70% of keys
    cold = [f"order:{i:04d}" for i in range(48)]
    live = {}                                       # what the workload believes
    print(f"workload: {ops} ops (seed {seed}), 55% put / 10% delete / 35% get; "
          f"hot keys {hot[0]}..{hot[-1]} get 70% of the picks")
    for op in range(ops):
        r = rng.random()
        if r < 0.55:                                # put (upsert)
            key = rng.choice(hot) if rng.random() < 0.7 else rng.choice(cold)
            value = f"v{rng.randrange(1000)}"
            lsm.put(key, value)
            live[key] = value
            print(f"op {op:03d}  put    {key} = {value}   "
                  f"(memtable {len(lsm.mem)}/{lsm.memtable_capacity})")
        elif r < 0.65:                              # delete
            key = rng.choice(hot)
            lsm.delete(key)
            live.pop(key, None)
            print(f"op {op:03d}  delete {key}")
        else:                                       # point lookup
            key = rng.choice(hot) if rng.random() < 0.7 else rng.choice(cold)
            kind, value, source = lsm.get(key)
            if kind == "value":
                print(f"op {op:03d}  get    {key} → {value}   [{source}]")
            elif kind == "tombstone":
                print(f"op {op:03d}  get    {key} → deleted   [{source}]")
            else:
                print(f"op {op:03d}  get    {key} → miss")
    # Verification: every key the workload believes is live must read back.
    m0, s0 = lsm.stats["hit_mem"], lsm.stats["hit_sst"]
    bad = [(k, v) for k, v in sorted(live.items())
           if lsm.get(k)[:2] != ("value", v)]
    if bad:
        print(f"VERIFY FAILED: {len(bad)} wrong keys, e.g. {bad[:5]}")
        return False
    print(f"verify: {len(live)} live keys checked, all found with correct values "
          f"({lsm.stats['hit_mem'] - m0} via memtable, "
          f"{lsm.stats['hit_sst'] - s0} via sstables)")
    # Seeded range query: a contiguous slice of the hot range, answered by a
    # streaming newest-wins merge across the memtable and every sstable.
    a = rng.randrange(0, 10)
    b = rng.randrange(a + 3, 13)                     # end-exclusive, ≥ 3 keys
    start, end = hot[a], hot[b - 1]
    got = list(lsm.scan(start, end))
    expect = sorted((k, v) for k, v in live.items() if start <= k <= end)
    assert got == expect, f"scan mismatch: {got!r} vs {expect!r}"
    nfiles = sum(len(t) for t in lsm.levels.values())
    print(f"scan: {start} .. {end} → {len(got)} live keys (newest-wins merge of "
          f"memtable + {nfiles} sstables, tombstones skipped):")
    for k, v in got:
        print(f"  scan  {k} = {v}")
    lsm._assert_invariants()
    return True


def bench():
    """Small latency/throughput numbers on fresh trees. WAL off so the
    engine, not the log, is measured; the last row's flushes are plain
    file writes, no fsync."""
    print()
    print("── benchmark (fresh trees, wal off) ──")
    n, reps = 100, 100
    keys = [f"bench:{2 * i:04d}" for i in range(n)]        # even keys [0000..0198]
    absent_in = [f"bench:{2 * i + 1:04d}" for i in range(n)]  # in range, absent
    absent_out = [f"zzz:{i:04d}" for i in range(n)]            # out of range
    t = LSMTree(tempfile.mkdtemp(prefix="lsm-bench-"), memtable_capacity=10**6,
                compaction_threshold=10**9, wal=False, quiet=True)
    for i, k in enumerate(keys):
        t.put(k, f"v{i}")

    def ns_per_get(ks):
        t0 = time.perf_counter()
        for _ in range(reps):
            for k in ks:
                t.get(k)
        return (time.perf_counter() - t0) / (len(ks) * reps) * 1e9

    mem_ns = ns_per_get(keys)                  # memtable hits
    t.flush("bench")
    sst_ns = ns_per_get(keys)                  # sstable hits (bloom admit + seek)
    fp_ns = ns_per_get(absent_in)              # in-range absent: bloom rejects
    miss_ns = ns_per_get(absent_out)           # out-of-range: min/max rejects

    def ns_per_insert(capacity):
        t2 = LSMTree(tempfile.mkdtemp(prefix="lsm-bench-"), memtable_capacity=capacity,
                     compaction_threshold=10**9, wal=False, quiet=True)
        t0 = time.perf_counter()
        for i in range(500):
            t2.put(f"w:{i:04d}", "x")
        return (time.perf_counter() - t0) / 500 * 1e9

    no_flush_ns = ns_per_insert(10**6)         # stays in the memtable
    flush_ns = ns_per_insert(8)                # a flush every 8 puts
    print(f"  point get  memtable hit : {mem_ns:9.0f} ns/op   ({n} keys × {reps} reps)")
    print(f"  point get  sstable hit  : {sst_ns:9.0f} ns/op   (bloom admit + sparse-index seek)")
    print(f"  point get  bloom reject : {fp_ns:9.0f} ns/op   (in-range absent key, no seek)")
    print(f"  point get  range reject : {miss_ns:9.0f} ns/op  (out-of-range key)")
    print(f"  insert     memtable only: {no_flush_ns:9.0f} ns/op  (500 puts, no flush)")
    print(f"  insert     with flushes : {flush_ns:9.0f} ns/op  (500 puts, memtable cap 8)")


def main(argv):
    seed = int(argv[1]) if len(argv) > 1 else 42
    ops = int(argv[2]) if len(argv) > 2 else 220
    data_dir = tempfile.mkdtemp(prefix="lsm-demo-")
    print("=" * 62)
    print("LSM-tree demo: WAL → memtable → SSTables → leveled compaction")
    print(f"config: memtable capacity {MEMTABLE_CAPACITY} entries, compaction at "
          f"{COMPACTION_THRESHOLD}+ sstables per level, sparse index every "
          f"{INDEX_INTERVAL} records, bloom {BLOOM_BITS_PER_KEY} bits/key, "
          f"levels 0..{MAX_LEVEL}, wal on (fsync off)")
    print(f"data dir: {data_dir}   (temp files kept for inspection)")
    print("=" * 62)
    self_test(data_dir)
    lsm = LSMTree(data_dir)
    ok = run_workload(lsm, seed, ops)
    print()
    print("── final drain: flush the last memtable contents ──")
    lsm.flush("final drain")
    print()
    print(lsm.status())
    print()
    print("── wal: write a few keys, close the tree, reopen the same dir ──")
    lsm.put("wal:ping", "pong")
    lsm.put("wal:ping", "pong2")           # newest version wins on replay
    lsm.delete("wal:gone")
    lsm.close()
    reopened = LSMTree(data_dir)           # sstables re-discovered, wal replayed
    assert reopened.get("wal:ping")[:2] == ("value", "pong2")
    assert reopened.get("wal:gone")[1] is None
    print(f"reopened {data_dir}: {reopened.stats['wal_replayed']} wal records replayed "
          f"(wal:ping → 'pong2', wal:gone → deleted), "
          f"{sum(len(t) for t in reopened.levels.values())} sstables rediscovered")
    reopened.close()
    bench()
    print()
    print(f"inspect the files:  ls -la '{data_dir}'   (sstables are binary — "
          f"xxd any sst-*.sst for the header / records / trailer / footer)")
    print(f"remove the demo data with:  rm -rf '{data_dir}'")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
