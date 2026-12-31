# Meridian Storage Engine Specification

The Meridian storage subsystem combines a segmented append-only Write-Ahead Log (WAL), an in-memory Adaptive Radix Tree (ART), Multi-Version Concurrency Control (MVCC) with inverted timestamp encoding, and a direct-mapped block cache.

```mermaid
flowchart TD
    subgraph Write Path
        Write[Write Request: Key, Value, CommitTS] --> WAL[WAL Segment File]
        WAL --> CRC[CRC32-C Checksum Verification]
        CRC --> MVCCEnc[Encode Inverted Version Key]
        MVCCEnc --> ARTInsert[ART Index Mutation]
        ARTInsert --> BlockCache[Update Cache Block]
    end
    
    subgraph Read Path
        Read[Read Request: Key, ReadTS] --> CacheCheck{Cache Hit?}
        CacheCheck -->|Yes| FastPath[Return Cached Entry]
        CacheCheck -->|No| ARTLookup[ART Prefix Search: Inverted TS]
        ARTLookup --> Decoded[Decode Newest Visible Version]
        Decoded --> Populate[Populate Block Cache]
    end
```

---

## 1. Segmented Write-Ahead Log (WAL) Format

The local segment writer creates files named by monotonically increasing segment ID, for example `0000000000000001.wal`. Each segment begins with sixteen bytes: four-byte magic `0x4D57414C` (MWAL), eight-byte segment ID, and four reserved bytes.

### Binary Record Layout

Every record is a 25-byte fixed header followed by a variable-length payload. All multi-byte values use big-endian encoding.

| Offset | Bytes | Field |
| --- | --- | --- |
| 0 | 4 | Payload length (uint32) |
| 4 | 1 | Operation type |
| 5 | 8 | Term (uint64) |
| 13 | 8 | Index (uint64) |
| 21 | 4 | CRC32-C of payload |
| 25 | length | Payload |

`pkg/storage/wal/writer.go` and `reader.go` share this exact layout. The Castagnoli checksum covers payload bytes only, including the empty payload. It does **not** authenticate the header, so header corruption that resembles a torn payload cannot in general be distinguished from an interrupted write.

### Local recovery contract

A sequential scan advances its offset only after reading and validating the complete record. The reader compares the declared length to the remaining segment bytes before allocating the payload. Clean EOF is the exact segment boundary; an incomplete header or payload has a separate error. A checksum mismatch is corruption, not a recoverable short write.

`Recover` orders segment IDs numerically. It truncates only an incomplete record in the final segment, to the last verified offset, and syncs that repair. A checksum mismatch, incomplete nonfinal record or other I/O error returns an error without truncating the corrupt segment and closes opened handles. These are local file semantics, not proof of distributed durability, authenticated metadata, or crash-atomic multi-record batches. The reader's working payload storage is O(record length); the recovery result retains all successfully scanned records.

`go test ./pkg/storage/wal -run TestRecoveryRepairsOnlyIncompleteFinalRecords` exercises partial headers and payloads, empty-record and middle-record checksum mismatches, and nonfinal truncation; it compares the actual on-disk bytes against the expected prefix or unchanged input.

---

## 2. Adaptive Radix Tree (ART) Architecture

The in-memory primary index implements an Adaptive Radix Tree, which dynamically adapts its node representations to key density:

### Node Size Classes

1. **Node4**: Holds up to 4 child pointers and 4 keys. Keys and child pointers are kept in sorted order.
2. **Node16**: Holds up to 16 child pointers and 16 keys. Keys are searched using binary search or vectorized SIMD equality comparisons.
3. **Node48**: Holds an array of 256 byte-sized indices pointing into an array of 48 child pointers. Replaces direct child pointers with indirect byte indices to minimize space.
4. **Node256**: The largest node size, storing an array of 256 child pointers indexed directly by byte value. Provides $O(1)$ child lookup.

### Path Compression and Lazy Expansion

* **Pessimistic Path Compression**: When nodes share a common prefix, the prefix bytes are stored directly inside the parent node's header (`prefix []byte`), compressing long non-branching key segments into a single node.
* **Node Growth and Shrinkage**: When a node exceeds its capacity during insertion, it is automatically replaced by the next larger node class. When deletions reduce node occupancy below the lower threshold, it shrinks back down, preserving memory efficiency.

---

## 3. MVCC Inverted Timestamp Encoding

Meridian provides Snapshot Isolation by appending new versions rather than overwriting existing records.

### Key Encoding Format

To allow the newest version of a key to sort first in the radix tree, timestamps are inverted using bitwise NOT (`^`) over the big-endian representation:

```
+--------------------------+---------------------+-----------------------+--------------+
| User Key Bytes           | Inverted Wall (8B)  | Inverted Logical (2B) | Tag (1 Byte) |
+--------------------------+---------------------+-----------------------+--------------+
```

* **Inverted Wall Time**: `^uint64(commitTS.WallTime)` in big-endian format.
* **Inverted Logical Counter**: `^uint16(commitTS.Logical)` in big-endian format.
* **Tag Byte**:
  * `0x01` (TagRecord): Active committed record.
  * `0x02` (TagTombstone): Deletion marker.
  * `0x03` (TagLock): Transactional write intent lock.

Because `^t_newer < ^t_older`, an in-order radix tree prefix scan for `UserKey` immediately encounters the latest committed version first. Point lookups complete at the first matching leaf without traversing older historical versions.

---

## 4. Garbage Collection (Vacuum Protocol)

Historical versions and tombstones accumulate over time. The vacuum engine (`pkg/storage/mvcc/vacuum.go`) scans the index against a cluster-wide safe garbage collection watermark ($T_{watermark}$):

1. **Active Key Retention**: For each user key, the newest version created at or before $T_{watermark}$ is preserved.
2. **Obsolete Version Reclamation**: All versions older than the preserved version are deleted from the radix tree.
3. **Tombstone Pruning**: If the newest version at or before $T_{watermark}$ is a tombstone, both the tombstone and all older versions are permanently expunged.
