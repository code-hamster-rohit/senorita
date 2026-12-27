# Senorita's file formats

Everything that Senorita 1.0 stores: the layout of each structure, its version, how it is checked, and what a reader refuses. This document is written from the code. Where the two disagree, one of them has a bug.

Integers are little-endian unless a field says otherwise. Big-endian numbers appear only inside keys, where the order of the bytes must be the order of the values. **CRC32C** is the Castagnoli CRC of iSCSI (RFC 3720): reflected polynomial `0x82F63B78`, initial value and final XOR `0xFFFFFFFF`; the CRC32C of `123456789` is `0xE3069283`. Offsets and sizes are in bytes.

The rules for changing any of this after 1.0 are in [section 10](#10-versions-from-10-on); [upgrading.md](upgrading.md) says what they mean for an upgrade.

## 1. What is where

A cluster is a folder:

| Name | What | Section |
|---|---|---|
| `data.sdb` | the data file: pages | 2, 3 |
| `wal/<number>.wal` | the write-ahead log, in segments; `<number>` is 16 lowercase hexadecimal digits | 4 |
| `KEYS`, `KEYS.bak` | the keys of an encrypted cluster, twice | 5 |
| `LOCK` | empty; a process that has the cluster open holds an operating-system lock on it | |
| `LOCK.owner` | text, `pid <n> on <host>`: who opened it last, for the error message of another process. Not synced, never read otherwise | |
| `senorita.toml` | settings, optional | 9 |
| `data.sdb.new` | a data file being made by a restore or a salvage. It gets its real name once it is complete; one left behind by a crash is never opened | |

A backup is a folder of its own (section 6). The log archive is a folder of folders, one per history of a cluster (section 7). NDJSON exports are single files (section 8).

The structures and their versions in 1.0:

| Structure | Version | Where it says so |
|---|---|---|
| Data file | 3 | each meta page |
| Layout of the trees: records, keys, catalog | 1 | the catalog record `("meta", "format")`; without it, 1 |
| Record codec | 1 | the first byte of each record |
| Log segment | 2 | each segment header |
| Commit record | 2; format 1 is still read | its first byte |
| Key file | 1 | its header |
| Backup manifest | 1 | its `"format"` |
| Pages file of an incremental backup | 1 | byte 9 |
| NDJSON with extended JSON | none: types are named | the `$` keys |
| `senorita.toml` | none: keys are named | |

## 2. The data file

### 2.1 Pages

The file is an array of pages of one size, `P`: a power of two from 4,096 to 65,536, chosen when the cluster is created (16,384 by default) and fixed from then on. Page `n` starts at offset `n × P`.

| Offset | Size | Field |
|---|---|---|
| 0 | 4 | CRC32C of bytes 4 to `P`, as stored |
| 4 | 1 | page type |
| 5 | 3 | reserved, zero |
| 8 | 8 | page id: `n` |
| 16 | 8 | page LSN: the LSN of the last log record that changed the page (0 if none has) |
| 24 | 8 | owner: for a page of a B+tree or of an overflow chain, its tree's owner number (section 2.6); 0: none or unknown |
| 32 | `P − 80` | body |
| `P − 48` | 24 | nonce |
| `P − 24` | 16 | tag |
| `P − 8` | 4 | number of the data key that encrypted the page; 0: not encrypted |
| `P − 4` | 4 | reserved, zero |

The last 48 bytes are the **trailer**. In a page that is not encrypted the trailer is zero. In an encrypted one, bytes 4 to `P − 48` are encrypted (section 5.3): the checksum and the trailer stay outside. So a wrong checksum means a damaged disk, and a right checksum on a page that does not decrypt means that somebody changed the page.

Page types:

| Type | Name | Body |
|---|---|---|
| 1 | meta | section 2.2 |
| 2 | free | section 2.3 |
| 3 | B+tree leaf | section 2.4 |
| 4 | B+tree internal node | section 2.4 |
| 5 | overflow | section 2.5 |
| 6 | raw | for tests; not in a cluster |

A reader of page `n` refuses it (`CorruptionError`) if:
- its checksum is wrong (the message says when the page is all zeros, as a page that was never written or was lost);
- it is encrypted and does not decrypt, or names a data key that the key file does not have;
- it is not encrypted, in an encrypted cluster, while the key file does not say that some data is still plain (section 5.1);
- its page id is not `n` (a write that went to the wrong place);
- its type is not one of the six.

Reserved bytes are written as zero and not checked. A later format may give them a meaning, and the data file's version then changes (section 10).

### 2.2 Meta pages

Pages 0 and 1 are the two meta pages. Each save of the meta state goes to the one that does not hold the newest copy, with a counter one higher. On open, the valid meta page with the highest counter is the state, so a crash in the middle of a save falls back to the copy before.

The body of a meta page (offsets from the start of the body, which is byte 32 of the page):

| Offset | Size | Field |
|---|---|---|
| 0 | 8 | magic `SENORITA` |
| 8 | 4 | format version: 3 |
| 12 | 4 | page size `P` |
| 16 | 8 | counter |
| 24 | 8 | page count: the file holds pages `0` to `count − 1` |
| 32 | 8 | first page of the free list (0: none) |
| 40 | 8 | pages in the free list |
| 48 | 8 | checkpoint LSN: replay starts here (the redo point) |
| 56 | 64 | eight root slots, 8 bytes each |
| 120 | 16 | history: says which copies of the cluster belong together; a restored cluster gets a new one. Zero in files from before M5, which get one with their next save |
| 136 | | zero, to the end of the body |

The root slots:

| Slot | Holds |
|---|---|
| 0 | the root page of the tree directory (section 2.7) |
| 1 | the timestamp of the last commit (section 2.6) |
| 2 | the time of the last commit, in microseconds since 1970-01-01 UTC; 0 before M5 |
| 3 | not 0 while a compaction runs: free pages may exist that the free list does not have, because the compaction took the list apart |
| 4–7 | zero |

The page size is not known before a meta page is read, so a reader tries each page size from 4,096 to 65,536 at offsets 0 and `P`. It refuses the file:
- with `IncompatibleFormatError` if an intact meta page has a version other than 3: a newer version is "written by a newer Senorita"; an older one comes with the advice to export the data with the build that wrote it and import it with this one;
- with `EncryptionKeyError` if the meta pages are encrypted and the key file is missing;
- with `CorruptionError` if it finds the magic but no valid meta page ("both meta pages are corrupt"). One that counts more than 2^47 pages is not valid, because no file can have so many;
- with `IncompatibleFormatError` if it finds neither: not a Senorita data file.

### 2.3 Free pages

A page that no tree uses is on the free list: type 2, and the first 8 bytes of its body name the next free page (0 at the end of the list). The meta page names the first one and counts them. Nothing else is stored about free space. A compaction keeps a map of the pages in use in memory only, and sets root slot 3 while the list is gone.

### 2.4 B+tree nodes

A node is a slotted page. Its body:

| Offset | Size | Field |
|---|---|---|
| 0 | 2 | number of cells `n` |
| 2 | 2 | where the cell area starts |
| 4 | 2 | a hint for writers: the slot after that of the last insert (0: none) |
| 6 | 2 | a hint for writers: how many inserts in a row, up to that one, went right after the one before (`i16`; negative: right before it) |
| 8 | 8 | leaf: the next leaf (0: none). Internal node: the rightmost child |
| 16 | 8 | leaf: the previous leaf (0: none). Internal node: 0 |
| 24 | `2n` | slot array: the offset of each cell in the body, in key order |
| | | free space, then the cells |

A leaf cell: `u16 key length | u8 flags | u32 value length | key | value`. Flag bit 0 says that the value is in an overflow chain (section 2.5). The value field then holds the `u64` id of the chain's first page, and the value length is the length of the whole value. No other flag bit is defined.

An internal cell: `u16 key length | u64 child | key`. The child holds the keys below the cell's key, and at or above the key of the cell before. The rightmost child holds the rest. The cell's key need not be one of the tree's: a writer takes the shortest beginning of the right side's first key that is greater than the left side's last.

The keys of a node increase strictly in slot order. Cells are found only through the slot array, so they may lie anywhere after it, in any order, with free space between them that is zero. A write puts a new cell into the free space beside the slot array, and leaves a hole where it removes one, until the node is written whole again.

The two hints say where a node is being filled in the order of its keys, so that it is split there and its pages stay full. They may be wrong: a reader ignores them, and a writer may leave both at zero.

A value is stored in the leaf if its cell (with its slot) takes at most a quarter of the space after the node header, `(P − 80 − 24) / 4` bytes. A larger one goes to an overflow chain. Keys are at most that size minus 17 bytes: about a quarter of a page.

A reader refuses a node (`CorruptionError`) if:
- the slot array overlaps the cell area, or that begins outside the body;
- a slot points outside the cell area;
- a cell runs past the end of the body;
- two cells overlap;
- a leaf cell has a flag other than bit 0;
- the keys do not increase strictly;
- the page is not of type 3 or 4 where a node is expected.

### 2.5 Overflow chains

A value too large for a leaf is stored in a chain of overflow pages (type 5, owned by the tree of the leaf), front to back. Each body is `u64 next page (0: the end) | u32 length | data`.

A reader refuses a chain (`CorruptionError`) if:
- it has more pages than the file, or the value length is more than all pages of the file hold;
- a page in it is not an overflow page;
- a length runs past its page;
- the lengths do not add up to the value length in the leaf.

### 2.6 Multi-version keys

Every B+tree of a cluster holds versions of keys, not keys. A commit adds a version; vacuum removes the versions that no reader can see any more.

```text
stored key   = escape(key) + be64(2^64 − 1 − commit timestamp)
stored value = 0x00 + value        a value
             = 0x01                a tombstone: the key was deleted
             = 0x02 + bytes        the end of a value that vacuum is removing
escape(k)    = k with every 0x00 written as 0x00 0xFF, then 0x00 0x01
```

Escaping makes stored keys prefix-free, so the suffix never changes the order of two keys, and the range `[lo, hi)` of keys is the range `[escape(lo), escape(hi))` of stored keys. The inverted timestamp puts the versions of a key newest first. A tombstone is one byte, so it is always in the leaf.

Vacuum removes a value of many overflow pages in steps, with a commit after each. Each step frees the first pages of the chain; the leaf then names the next page and the length that is left, and that page's data begins with 0x02. No reader comes to such a version, because a newer one hides it.

Commit timestamps are 1, 2, 3, and so on; 0 means "before the first commit". Root slot 1 holds the last one given.

Trees are numbered. A tree's pages name an owner number in their header: the tree's number plus 2. The tree directory's pages name 1, and 0 means none or unknown. Salvage uses the owner to sort pages into trees without the tree that leads to them.

A reader refuses (`CorruptionError`):
- a stored key without its terminator, with an escape other than `0x00 0xFF`, or shorter than its suffix;
- a stored value that is empty, or whose kind is not 0 or 1 when it is read;
- a tombstone longer than one byte.

### 2.7 The tree directory

Root slot 0 names the root of the directory, a versioned tree like the others. Its key for tree `t` is `be64(t)`, its value `u64 root page`. A tree appears in the directory when a commit creates it empty, which Senorita does for a collection and for each index in the commit that makes them, or else with its first write. Dropping it writes a tombstone there, and its pages stay until vacuum frees them. Since the directory is versioned, a reader sees exactly the trees that existed at its timestamp. A directory entry whose key or value is not 8 bytes is refused (`CorruptionError`).

## 3. Records, keys and the catalog

The engine stores bytes. What follows is the layout that the Python library gives them: the **layout version** 1. A cluster that a newer build laid out says so in its catalog (section 3.5).

### 3.1 Records (codec version 1)

A record is `u8 version (1) | value`, where the value is a dict. A value is a tag and what follows it:

| Tag | Type | Then |
|---|---|---|
| 0 | `None` | |
| 1 | `False` | |
| 2 | `True` | |
| 3 | `int` from −2^63 to 2^63 − 1 | `i64` |
| 4 | any other `int` | `u32 length | two's complement, little-endian, in the fewest bytes that hold the sign` |
| 5 | `float` | IEEE 754 double, as its 8 bytes |
| 6 | `str` | `u32 length | UTF-8` |
| 7 | `bytes` | `u32 length | bytes` |
| 8 | `list` (and tuple) | `u32 count | values` |
| 9 | `dict` | `u32 count | (u32 length | UTF-8 name | value) × count` |
| 10 | `datetime` | `i64`: microseconds since 1970-01-01 UTC, years 1 to 9999 |
| 11 | `date` | `i32`: the proleptic Gregorian ordinal, 1 for 0001-01-01 |
| 12 | `Decimal` | `u32 length | ASCII`: `str()` of the value, including `NaN`, `sNaN` and `Infinity` |
| 13 | `UUID` | 16 bytes |

An aware datetime is stored in UTC and read back in UTC. A naive one is refused when it is written, or taken as UTC where the setting `naive_datetime = "utc"` says so. The names of a record's fields are not empty, do not start with `$`, and hold no `.` and no NUL; the catalog's own records (section 3.5) are not held to that.

What the writer guarantees and the reader does not ask for: a dict names each field once, and a reader that finds a name twice keeps the last value; tag 4 is used only for integers outside the `i64` range.

A reader refuses a record:
- with `IncompatibleFormatError` if its version is not 1;
- with `CorruptionError` if it is empty, ends early, goes on after its value, is not a dict at the top, has an unknown tag, a string that is not UTF-8, a date or datetime outside years 1 to 9999, or a decimal that does not parse.

The writer also refuses records larger than `max_record_size` (16 MiB by default) or nested deeper than `max_nesting_depth` (100 by default).

### 3.2 Keys

Keys are encoded so that comparing their bytes compares the values. Two encodings are equal exactly when the values are equal, and every encoding is prefix-free, so a concatenation of keys sorts like a tuple. A value starts with a tag:

| Tag | Values | Then |
|---|---|---|
| `0x05` | `None` | |
| `0x0F` | NaN (float or Decimal) | |
| `0x10` | −∞ | |
| `0x11` | negative numbers | the bytes of the positive form below, each inverted (255 − b) |
| `0x12` | zero, in any form (`0`, `-0.0`, `Decimal("0E+5")`) | |
| `0x13` | positive numbers | `be64(e + 2^63)`, then the decimal digits of the exact value without leading or trailing zeros, each digit `d` as the byte `d + 1`, then `0x00`. `e` is the exponent of the first digit: the value is d₁.d₂d₃… × 10^e |
| `0x14` | +∞ | |
| `0x20` | `str` | `escape(UTF-8)` |
| `0x30` | `dict` | for each field, by name: `0x20 escape(name)`, then the value; then `0x00` |
| `0x40` | `list` | the values, then `0x00` |
| `0x50` | `bytes` | `escape(bytes)` |
| `0x51` | `UUID` | 16 bytes |
| `0x60` | `bool` | `0x00` or `0x01` |
| `0x70` | `datetime` | `be64(microseconds since 1970-01-01 UTC + 2^63)` |
| `0x71` | `date` | `be32(ordinal)` |

`escape` is that of section 2.6. All numbers, `int`, `float` and `Decimal` alike, share one encoding by their exact value, so `1`, `1.0` and `Decimal("1")` are one key, and `2**53 + 1` is above `2.0**53`. A descending part of a key has its bytes inverted. Keys are never decoded: the value of a record's key comes from the record.

### 3.3 The trees of a collection

One field identifies a record of a collection, its key: `_id`, unless the collection's options name another one (section 3.4). Every record has it, and it is the record's first field. Below, `key` is `encode(value)` of this field.

A collection has a primary tree: key `key`, value the record. Each index has a tree of its own:

| Index | Key | Value |
|---|---|---|
| not unique | `fields + key` | `key` |
| unique | `fields`; and `fields + key` if one of the values is `None` or an empty array | `key` |

`fields` is the concatenation of `encode(value)` for each indexed field, inverted for a descending one. A missing field is indexed as `None`. An array is indexed once per element (a multikey index); an empty array is indexed as itself. So in a unique index, records without a value never have the same key. A compound index holds at most one array field per record. Entries are written in the same commit as their record.

### 3.4 The catalog

Tree 0 is the catalog. Its keys are tuples of strings and numbers in the key encoding of section 3.2, and its values records (section 3.1):

| Key | Record |
|---|---|
| `("meta", "format")` | `{"version": 1}`: the layout version (section 3.5) |
| `("meta", "next_tree")` | `{"value": n}`: the next tree number to give out (trees start at 1) |
| `("meta", "backup")` | `{"time", "history", "to", "ids"}`: the last backup, and the ids of the last 100 |
| `("db", <database>)` | `{"name", "created"}` |
| `("coll", <database>, <collection>)` | `{"name", "tree", "created", "options", "indexes"}` |
| `("texts", <tree of an index>, <field>, <UUID>)` | `{"tree", "field"}`: the field held a text (see below) |
| `("migration", <database>, <version>)` | `{"version", "name", "applied"}` |

A collection's `"options"` hold `"key"`, the name of the field that identifies its records, if it is not `_id`.

Each index in `"indexes"` is `{"name", "fields": [[path, 1 or -1], ...], "unique", "tree", "state", "multikey", "texts"}`, and `"expire_after"` (seconds) for an index that makes records expire. `"setup"` is true if a setup file asked for the index, and missing otherwise. `"multikey"` is true once a field has held an array. `"state"` is `"building"` while an index is being filled, and `"ready"` after. An index still building when a cluster opens was interrupted, and is dropped. A reader takes a missing `"indexes"` as none, a missing `"state"` as `"ready"`, and a missing `"multikey"` as false: older clusters lack them.

A field of an index that holds a text, bytes or a dict directly, not in an array, can contain something that has no entry of its own. If `"texts"` is true, the catalog has a `("texts", ...)` entry for the index's tree and the field if a record has, or had, such a value there. The entry is written in the same commit as the first such record. Writers that do not see it write one each, with a new UUID, so there can be several. They go with the index. If `"texts"` is missing, as in older clusters, every field may hold such values.

### 3.5 The layout version

The catalog record `("meta", "format")` says how the cluster's trees are laid out: version 1 is sections 3.1 to 3.4. It is written with the cluster's first collection, in the same commit. A cluster without it is of version 1. Its key is encoded as in version 1 in every later version, so that any build can find it.

A cluster opens only if its layout version is one that the build knows. One with a newer version is refused with `IncompatibleFormatError` before anything is written; a record without a positive integer `"version"` with `CorruptionError`.

## 4. The write-ahead log

### 4.1 Segments

The log is a sequence of records in segment files, `wal/<number>.wal`, numbered from 0. An **LSN** is a position in the whole log: the bytes of all records, without the segments' headers. A new log starts at LSN 0. Each segment is made at its full size (`wal_segment_size`, 64 MiB by default), zero after its records. A record larger than that makes its segment longer. The next segment is made ahead, and gets its header only when it starts.

The header, 32 bytes:

| Offset | Size | Field |
|---|---|---|
| 0 | 8 | magic `SNRTAWAL` |
| 8 | 4 | version: 2 |
| 12 | 4 | CRC32C of bytes 0–12 and 16–32 |
| 16 | 8 | segment number |
| 24 | 8 | LSN of its first record |

A reader checks the version before the checksum, and refuses another version with `IncompatibleFormatError`. Checked the other way round, an older build would report a newer cluster as damaged.

A segment whose header is all zeros, or whose file ends before it does, never started, or a power loss took it before anything in it was durable. There can be more than one, always at the end of the log, and recovery deletes them. Any other header that is not valid is damage, and refused with `CorruptionError`. So is a log in which no segment started: the old ones are deleted only once the header of a later one is durable. Only a cluster whose checkpoint LSN is 0 may be without: nothing was ever written to it.

### 4.2 Records

| Offset | Size | Field |
|---|---|---|
| 0 | 4 | payload length (not 0) |
| 4 | 4 | CRC32C of the record without these 4 bytes: bytes 0–4 and 8 to the end |
| 8 | 8 | LSN |
| 16 | 1 | kind: 1, a commit |
| 17 | 4 | number of the data key that encrypted the payload; 0: not encrypted |
| 21 | | payload |

An encrypted payload is `24-byte nonce | 16-byte tag | ciphertext`, and its length counts all three (section 5.3). The record at LSN `l` of a segment whose first LSN is `f` starts at byte `32 + l − f`; the next record follows directly.

Recovery reads from the checkpoint LSN of the meta page, record by record; what lies before it in the same segment does not matter any more. A log that ends before the checkpoint is refused with `CorruptionError`. In the last segment it stops at the first record that is incomplete, has a wrong checksum or another LSN: that is where a crash tore the unsynced end. The non-zero bytes after that point are erased, so they can never pass for records later. In an earlier segment the same is damage, because a segment is synced whole before the next one starts, and it is refused with `CorruptionError`. So is a record with a right checksum that does not decrypt. A record of an unknown kind is refused with `IncompatibleFormatError`.

If only the program ended before, and not the machine, the last records may be in the system's memory and not on the disk yet. So recovery syncs the last segment before it uses anything from it. Otherwise pages made from those records could reach the disk before the records do.

### 4.3 Commit records

A commit is one record holding every page that it changed and the meta state after it:

```text
u8 format (2) | u64 page count | u64 first free page | u64 free pages
| 8 × u64 root slots | u32 n | n × page
```

Each page, in format 2:

```text
u64 page id | u8 0 | u32 length | the page, zero-run packed
u64 page id | u8 1 | u32 base checksum | u32 length | runs
```

Format 1 (before M6) has only whole pages, without the byte that says so: `u64 page id | u32 length | the page, zero-run packed`.

The pages are those of the commit as they are in memory: not encrypted, trailer zero. The record's LSN becomes their page LSN.

**Zero-run packing:** `(u32 literal length | literal | u32 zeros)`, repeated to the end. It must give exactly `P` bytes.

**Runs** are the bytes that changed since the page's last version: `(u32 offset | u32 length | bytes)`, ascending and apart, none empty, none in bytes 0–4. The base checksum is the CRC32C of bytes 4 to `P` of the version they apply to, in memory, page LSN included. A page is logged whole the first time it changes after the checkpoint LSN, so replay, which starts there, always meets a page whole before any runs of it. The whole page is also what repairs a page that a crash tore while it was being written.

A reader refuses a commit record:
- with `IncompatibleFormatError` if its format is not 1 or 2;
- with `CorruptionError` if it ends early, goes on after its last page, names an unknown way of storing a page, has a packed page that does not give `P` bytes, or runs that are out of order, overlap or leave the page; if it counts more than 2^47 pages, which no file can have; or if the checksum of the page that runs would change is not their base checksum.

## 5. Encryption

### 5.1 The key file

An encrypted cluster has a key file, stored twice: `KEYS` and `KEYS.bak`. Each copy is written whole to a new file that then takes the name. Opening reads both, uses the valid one with the higher generation, and writes it again if the two differ.

```text
magic "SNRTKEYS" | u32 version (1) | u32 CRC32C of everything after it
| u64 generation | 16-byte cluster id | u32 page size | u8 cipher
| u8 flags | u16 slots | u16 data keys
| slots | data keys
| HMAC-SHA256 of everything before it, with the CRC field as zero
```

- **Generation:** one higher with each save.
- **Cipher:** 1, AES-256-GCM in the XAES-256-GCM construction (<https://c2sp.org/XAES-256-GCM>); 2, XChaCha20-Poly1305 (section 5.2).
- **Flags:** 1 while the cluster is being encrypted, so that pages and log records without encryption may still exist; otherwise 0.
- **A slot** is one way to open the cluster: `u8 kind | u16 length | parameters | wrapped master key`.

| Kind | Opens with | Parameters | Key that wraps the master key |
|---|---|---|---|
| 1 | the Windows account (`"keyring"`) | the DPAPI blob of a random key, made with the entropy `"senorita cluster key" ‖ cluster id` | that random key |
| 2 | a passphrase | 16-byte salt, then `u32` memory (KiB), passes, lanes | Argon2id (version 0x13) of the passphrase with that salt and cost |
| 3 | a key from the environment (`"env"`) | 16-byte salt | HKDF-SHA256 of the key, with the salt, info `"senorita env key"` |
| 4 | the recovery key | 16-byte salt | HKDF-SHA256 of its 16 bytes, with the salt, info `"senorita recovery key"` |

A **wrapped key** is `24-byte nonce | 32-byte key, encrypted | 16-byte tag`, made with XChaCha20-Poly1305 and a random nonce. For the master key, the associated data is `"senorita master key" ‖ cluster id ‖ kind ‖ parameters`.

A **data key** is `u32 number | u8 state | wrapped data key`, where state 0 is the key in use and 1 is one being retired. It is wrapped with the master key, and the associated data is `"senorita data key" ‖ cluster id ‖ u32 number`. Exactly one data key is in use.

The **HMAC** is keyed with HKDF-SHA256 of the master key, with the cluster id as salt and the info `"senorita key file"`. It is checked once a slot has opened the master key: before that, only the checksum vouches for the file.

A reader refuses a key file:
- as damaged (`CorruptionError`) if it does not start with the magic, has version 0 or a wrong checksum, an unknown cipher, flag, kind or state, lengths that run past its end, bytes after the HMAC, or not exactly one data key in use;
- with `IncompatibleFormatError` if its version is above 1;
- with `CorruptionError` if the HMAC is wrong ("it was changed"), or a data key does not open;
- with `EncryptionKeyError` if no slot of the kind asked for exists, or if the key, passphrase or account does not open it;
- with `CorruptionError` if a passphrase slot names a cost outside what this build would write (1–16 lanes, memory from 8 KiB for each lane to 4 GiB, 1–64 passes), so that a changed file cannot make opening take all memory, or forever.

### 5.2 Ciphers

Both ciphers take a 256-bit key and a 192-bit nonce, and give a 128-bit tag. Nonces are random: with 192 bits, a repeat is out of the question whatever happens to the files, where a counter would start again when an old copy of the folder is put back. The cipher is chosen when a cluster is encrypted: AES where the processor has instructions for it (AES and carry-less multiplication), XChaCha20-Poly1305 otherwise.

### 5.3 What is encrypted, and bound to what

Pages are encrypted from byte 4 to `P − 48`, log records in their payload, each with a data key and a new random nonce. The associated data binds each to its place, 30 bytes:

| Offset | Size | Field |
|---|---|---|
| 0 | 1 | `P` for a page, `R` for a log record |
| 1 | 1 | the record's kind; 0 for a page |
| 2 | 16 | cluster id |
| 18 | 4 | data key number |
| 22 | 8 | page id, or the record's LSN |

A page or a record that was moved, or exchanged with another one, therefore does not open. Putting back an older version of a page at the same place is not noticed: that would need a trusted counter outside the folder.

### 5.4 The recovery key

The recovery key is text to write down: 28 characters of Crockford's base 32 (`0123456789ABCDEFGHJKMNPQRSTVWXYZ`) in seven groups of four, joined by dashes. It holds 140 bits: 16 random bytes, then the first 12 bits of SHA-256 of `"senorita recovery key"` followed by those bytes. A reader ignores case, spaces and dashes, and reads `O` as `0` and `I` and `L` as `1`. It refuses text of another length, another character, or a wrong checksum as mistyped (`EncryptionKeyError`): that tells a typing mistake from a key that is simply the wrong one.

## 6. Backups

A backup is a folder:

| Name | What |
|---|---|
| `BACKUP.json` | the manifest, written last |
| `BACKUP.incomplete` | there until the manifest is written: the backup is not complete |
| `data.sdb` | a full backup: the data file at a checkpoint, page for page as on the disk |
| `pages.sdb` | an incremental backup: the pages changed since the checkpoint of the backup before |
| `wal/<number>.wal` | the log from that checkpoint to the backup's end, segments copied byte for byte. If nothing was committed in between, there is no such folder; an empty one means the same |
| `KEYS`, `KEYS.bak` | an encrypted cluster's key file, with every data key that was in use while the backup was made |
| `senorita.toml` | the cluster's settings, if it has a file |

The pages are copied while commits go on, so they are not of one moment; the log from the checkpoint repairs that, as recovery does after a crash. An incremental backup holds the pages changed since the checkpoint of the backup it builds on, not since that backup's end: that one's copy of a page that changed in between may be half written.

**The manifest** (format 1) is a JSON object:

| Key | Value |
|---|---|
| `format` | 1 |
| `id` | a random UUID, as text |
| `kind` | `"full"` or `"incremental"` |
| `created` | when, ISO 8601 with offset |
| `base` | the `id` of the backup this one builds on, or `null` |
| `history` | the cluster's history, 32 hexadecimal digits |
| `from`, `to` | the LSNs where its log starts and ends; a restore gives the state at `to` |
| `page_size` | `P` |
| `page_count` | pages of the data file at the checkpoint |
| `pages` | data pages copied, without the meta pages |
| `last_ts`, `last_time` | the last commit in it: its timestamp, and its time in microseconds since 1970 UTC |
| `encrypted` | `true` or `false` |
| `files` | for every other file of the backup, by its path relative to the folder with `/`: `{"size", "sha256"}` |

It is written to `BACKUP.json.partial`, synced, and renamed. A manifest of another format is refused with `IncompatibleFormatError`, one that does not parse, lacks a key, or has a value of another kind, such as the path of a file outside of the backup, with `CorruptionError`, and so are backups of a chain that name different histories or page sizes. `verify_backup()` checks every file of a backup, and of the backups it builds on, against its size and SHA-256. A restore relies on the checksums of the pages and the log records, and by default checks the cluster it made.

**The pages file** (version 1):

```text
"SNRTPAGES" | u8 version (1) | 2 zero bytes | u32 page size
| (u64 page id | the page, P bytes as on the disk) for each page
```

The pages are the two meta pages, 0 then 1, then the data pages in ascending order. A restore refuses a newer version with `IncompatibleFormatError`. It refuses with `CorruptionError` a file with another start, a page size that is not valid, pages out of that order, a page that would leave a gap after the end of the data so far, one cut short, or no meta pages.

## 7. The log archive

With the setting `wal_archive`, a cluster copies its log into `<wal_archive>/<history>/`, segment by segment, byte for byte, under their own names. A copy is a log like any other: a restore reads it to bring a backup forward to a chosen moment. When it starts, the archive compares its newest segment with the cluster's log. If they differ, somebody put back an older copy of the cluster's files, so the copy since went another way. The cluster then starts a new history, which gets a folder of its own.

## 8. NDJSON

An export is UTF-8 text with one record per line, ended by `\n`, in the order of their keys. Each line is a JSON object in **extended JSON**: values that JSON lacks become objects with one key, which starts with `$`:

| Value | Written as |
|---|---|
| `datetime` | `{"$date": "2026-12-10T10:00:00.000000Z"}`, in UTC |
| `date` | `{"$dateOnly": "2026-12-10"}` |
| `Decimal` | `{"$decimal": "12.50"}` |
| `bytes` | `{"$binary": "<base64>"}` |
| `UUID` | `{"$uuid": "0193…"}` |
| `int` beyond ±(2^53 − 1) | `{"$bigint": "123…"}` (JavaScript would round it) |
| NaN, ±∞ | `{"$float": "NaN"}`, `"Infinity"`, `"-Infinity"` |

An import also reads what `mongoexport` writes, in both of its forms: `$oid` becomes a text, `$numberInt` and `$numberLong` an `int`, `$numberDouble` a `float`, `$numberDecimal` a `Decimal`, a `$date` may have another time zone or be a dict with `$numberLong` (milliseconds since 1970), and a `$binary` may be a dict with `base64` and `subType`: bytes, or for subtype `04` a `UUID`.

No field name starts with `$`, so this cannot be ambiguous. There is no header, so that every NDJSON tool reads the file; the types are its version. An import refuses (`ValidationError`, with the line and how to resume after it) a line that is not a JSON object, a bare `NaN` or `Infinity`, an unknown `$` type, or a `$` value that does not parse. Empty lines are skipped.

## 9. `senorita.toml`

Settings, in TOML: tables of keys, `[storage]`, `[durability]`, `[transactions]`, `[limits]`, `[data]`, `[security]`, `[backup]` and `[observability]`. The [readme](../readme.md#configuration) lists the keys and their defaults. Sizes may be written as `"16MiB"`, durations as `"60s"`. Two more tables make it the [setup file](api.md#the-setup-file) of a program: `[database]` says where its database is, and `[collections.<name>]` what a collection needs. `open_cluster()` passes over both.

The file has no version. A setting that the build does not know is ignored with a warning, so that a newer file still loads. In the two tables of a setup file, an unknown key is refused with `ConfigurationError`, and so is a typing mistake in their names: the records would be in another place, or have another key. Invalid TOML, a top-level key that is not a table, and a value of the wrong kind are refused as well.

## 10. Versions, from 1.0 on

1. **Every structure has a version**, in the place of the table in section 1. NDJSON and `senorita.toml` name their parts instead.
2. **A build reads every version written since 1.0.** It refuses a newer one with `IncompatibleFormatError`, which says that a newer Senorita wrote it.
3. **A newer build raises a version only when it writes the new form**, and only where it writes it. A file that the new form never touched keeps its version, so an older build still opens it. An older build never misreads a file in a newer form: it refuses it.
4. **A change is made as a new version, with a reader of the old one.** It comes with compatibility fixtures of the new version, every older set of fixtures still passing, and a note in the changelog and in [upgrading.md](upgrading.md).
5. **What 1.0 does not define stays as it is:** reserved bytes stay zero, the rest of a meta page stays zero, unused root slots stay zero, and the undefined flag bits of a leaf cell stay clear. A later version may define them, and then it is a new version.
6. **Development builds before 1.0:** their files open where their format is the same as 1.0's. That holds for data files of version 3, logs of version 2, key files of version 1 and backups of format 1. Older files are refused, with the advice to export with the build that wrote them and import with this one.

The compatibility fixtures of each release are in `tests/compat/<release>/`, with the program that made them. `tests/test_compat.py` opens every set, and no set is ever made again.
