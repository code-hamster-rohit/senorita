# M4 design: security for embedded applications

**Status:** implemented. Written 2026-12-15 from the code at the end of M3 (0499c0f). "As built" notes record where an implemented step refined the design.

Read this with plan sections 6.7, 8.12, 10.5 and 14.

## 1. Goals and exit criteria

- **Operator injection is refused by default.** Input that arrives as a dict cannot become a query operator unless the developer's code says so.
- **Encryption at rest** for everything the engine writes: pages and the WAL. Keys come from the Windows account (DPAPI), a passphrase or an environment variable, and can be rotated.
- **Resource limits** on query time, sort and group memory, regex length and list growth.
- **No stored or queried values in error messages.**

**Exit criteria:**

1. The injection suite is green.
2. The crash, recovery and model tests pass with encryption on.
3. The redaction suite finds no planted value in any error message.
4. ~~The cost of encryption is measured and published in `docs/benchmarks.md`.~~ Moved to after v1.0, with the other benchmarks.

**Changed from the original roadmap (decided 2026-12-15):**

- **Fuzzing moves to M7,** when every file format and parser is final. M4 keeps ordinary tests with damaged input, which run in seconds as part of the suite.
- **Benchmarks move to after v1.0,** when the whole library is reviewed once more. The harness can measure encrypted clusters already.
- **The external security review is no longer required.** The plan and `SECURITY.md` state instead that the library has had no independent review and is used at the reader's own discretion.

**Out of scope:** users, roles, the audit log and TLS (M8+); encrypted backups (M5, with backups themselves); field-level encryption; KMS plugins.

## 2. Threat model

| Attacker | Protected? |
|---|---|
| A user of the application who sends crafted input | Yes: sections 4 and 5 |
| Someone who copies the data folder, steals the disk, or finds it on a discarded drive | Yes: contents are unreadable without a key |
| Someone who edits the files while the application is stopped | Changed pages and log records are detected. Going back to an older state is not: see below |
| Another non-administrator account on the same machine | Yes, with the DPAPI provider, or where Windows permissions deny access |
| An administrator of the machine, or malware running as the application's account | **No.** They can read the process's memory or use its keys |

**Not detected:** replacing the whole folder with an older copy, putting back an older version of one page at its own position, or cutting commits off the end of the WAL (it looks like a crash). Detecting these needs a trusted counter outside the folder.

**Visible without a key:** file sizes, page count, the size and position of each WAL record, the `LOCK.owner` text, `senorita.toml`, and any NDJSON export.

## 3. Decisions

| Question | Decision |
|---|---|
| Default for `strict_values` | On. Operators in a filter need `trusted()` or the `F` builder |
| `encryption = "auto"` | Encrypts a new cluster when a key provider is configured. Otherwise the cluster is plaintext, with one warning at creation |
| Windows key store | DPAPI, user scope |
| Number of data keys | One per cluster, not one per database (section 6.1) |
| Nonces | 192-bit random, not a durable counter (section 6.2) |
| Crypto library | RustCrypto crates: pure Rust, so the build needs no C compiler or assembler |

## 4. Operator injection

### 4.1 What is exposed today

Checked against the M3 build:

| Code in the application | Input | Result today |
|---|---|---|
| `find({"user": u, "password": p})` | `p = {"$ne": ""}` | Matches without the password |
| `update_one(f, {"$pull": {"tags": t}})` | `t = {"$ne": ""}` | Empties the list |
| `update_one(f, {"$push": {"tags": t}})` | `t = {"$each": [...]}` | Adds many items instead of one |
| `aggregate([{"$addFields": {"label": s}}])` | `s = "$secret"` | Copies another field into the output |

`literal()`, the protection M2 offered, has holes of its own. In `$pull`, `$push`, `$addToSet`, `$not` and `$elemMatch` it is unwrapped too early, so `literal({"$ne": ""})` is still read as an operator. In aggregation expressions the `Literal` object itself ends up in the result. Step 1 fixes both, in strict mode or not.

### 4.2 Strict values

With `[security] strict_values = true`, the default, a plain dict with `$` keys is refused wherever a **value** is expected:

```python
users.find({"age": {"$gt": 18}})  # ValidationError
users.find({"age": trusted({"$gt": 18})})  # allowed
users.find(F.age > 18)  # allowed
users.find({"password": user_input})  # a dict with "$" keys raises
```

- **Where it applies:** every filter (`find`, updates, deletes, counts, `$match`, NDJSON export, `$elemMatch` and `$pull` sub-filters) and the modifiers of `$push` and `$addToSet`.
- **Where it doesn't:** `$and`, `$or` and `$nor` as filter keys, update operators (`$set`, `$inc`) and aggregation stages. Those are structure the developer writes. The filters inside `$and`, `$or` and `$nor` follow the strict rule themselves.
- **The error** names the field and operator, and suggests `trusted()`, `F` and `strict_values = false`. It never shows the operand.
- **`strict_values = false`** restores today's behaviour.

### 4.3 `trusted()`

`trusted({...})` accepts only a dict whose keys are all operators. It covers those operators and nothing inside them: a dict of operators further in needs its own mark.

```python
{"items": trusted({"$elemMatch": {"sku": sku, "qty": trusted({"$gt": 1})}})}
```

The first draft let one mark cover everything inside it. That would have reopened the hole for `sku` here, which may well come from outside. For the same reason it refuses a whole filter such as `trusted({"user": u, "password": p})`.

### 4.4 The `F` builder

`F` is a first version of the builder in plan section 5: `== != < <= > >=`, `in_`, `not_in`, `contains`, `exists`, `matches`, `elem_match`, combined with `& | ~`, plus `F.price` and `-F.price` as sort keys. Every operand is treated as a literal, so `F.password == user_input` is always an equality test.

`and`, `or`, `not`, `in` and chained comparisons (`1 < F.n < 5`) cannot be overloaded in Python and would silently drop a condition, so they raise `TypeError`.

### 4.5 Aggregation expressions

`"$price"` is a legitimate field reference, so strict mode cannot tell it from hostile input. Untrusted strings in expressions need `literal()`, which step 1 makes work there. The plan says so in section 5.

### 4.6 As built (step 1)

- **Code:** `query/operators.py` holds `Literal`, `Trusted` and `operators_in()`, the one function that decides whether a dict is operators. `query/builder.py` holds `F`. A condition is a filter dict with its operators marked and its operands as literals, so the planner, upserts and the async API needed almost no change, and conditions use indexes like any dict.
- **One entry point:** every filter of a collection goes through `Collection._compile_filter`, which applies the cluster's setting. The compiler functions themselves default to strict, so a caller that forgets the setting fails safe.
- **`F.tags.contains(x)`** means an array with that element. It uses an index on the field, and unlike `{"tags": x}` it leaves out records whose field is the value itself.
- **`$and`, `$or` and `$nor` inside `$elemMatch`** now work, as in MongoDB: `F` needs them for `elem_match((F.a == 1) | (F.b == 2))`.
- **Also fixed on the way:** the nesting limit now covers `$not` and `$elemMatch` chains, which could end in a `RecursionError`. A `$literal` list was shared between output records, so a later stage could change records it had already returned. `count()` ignored `naive_datetime` on a missing collection.
- **Not covered, and documented:** a client that chooses field names or sort keys, or sends a whole filter or update. `None` still matches a missing field.
- **Speed:** compiling an equality filter takes 0.3 to 0.5 µs longer, and a range marked with `trusted()` about 1.2 µs. The planner used to read each filter twice and now reads it once, so `find_one` by `_id` on the memory engine went from 84 to 78 µs.
- **Tests:** `tests/test_injection.py` sends 27 hostile values through every method that takes a filter or an update, on both engines and both APIs, and fails if a method is missing from it. A control shows that the attacks work with strict mode off. Property tests check that any JSON value is either refused or compared as plain data. 18 deliberate breakages of the protections each made the suite fail. The existing operator tests run in both modes and must agree.

## 5. Limits and redaction

### 5.1 Limits

**Goal:** no single request can take the server's time or memory for itself. Going through the code for step 2 showed more ways to do that than the first draft of this section listed. Measured on the M3 build, btree engine:

| Request | Before | After step 2 |
|---|---|---|
| Reading 600 records of 1 MiB, one at a time | 412 MiB, because a read fetches up to 4,096 records at once, whatever their size | 9 MiB |
| `delete_many` on them | 1,141 MiB: every match is loaded before any limit is checked | 9 MiB |
| `count()` of a million records | Holds the engine's latch until it is done, so every write waits: 390 ms | Writes wait 2 to 10 ms |
| `$unwind` of an array | Time grows with the square of its length: 1.4 s for 4,000 elements | 0.01 s |
| `$all` with 20,000 values | 2.1 s for one record | 0.02 s |

#### Settings

All in `[limits]`. Going over one raises `ResourceLimitExceeded`, and the message names the setting.

| Setting | Default | Covers |
|---|---|---|
| `query_timeout` | `30s` | Time spent executing one operation. `timeout=` sets it for one call, and `inf` turns it off |
| `sort_memory_limit` | `100MiB` | What one sort, `$group`, `distinct` or `$lookup` result may hold |
| `max_in_values` | `100000` | Values in `$in`, `$nin` and now `$all`: today's fixed limit |
| `max_regex_length` | `4096` | Bytes in a pattern: today's fixed limit |

Already in place: record size, nesting depth, 1,000,000 groups, write-set size, and how long transactions and cursors may stay open.

#### Time

- **Which operations:** every method with a filter or a pipeline, except `export_ndjson`. Inserts, index builds, NDJSON import and export, `stats()` and `check()` are jobs whose length the caller chose, so they have no limit.
- **What counts:** the time the operation runs. Time a cursor waits for its reader does not count.
- **How:** the clock is read every 16 records examined, which costs nothing measurable. Much less often could overshoot badly, because a filter can have any length. Stages that hand out more records than they read (`$unwind`, `$group`, `$sort`) check too.
- **A write that runs out of time writes nothing:** the limit is checked only before the commit starts.

#### Memory

- **Reads are bounded by size as well as count.** A chunk stops at about 4 MiB, always with at least one record. Snapshots get a `chunk()` method that returns entries and where the next chunk starts. Point reads, index builds, exports and the async API's batches follow the same rule.
- **Sorts, `$group`, `distinct` and `$lookup`** count the encoded size of what they hold, as MongoDB does. The Python objects take several times as much. They fail rather than spill to disk, so no temp files exist in M4. If spilling is added later, its files must be encrypted.
- **`update_many` and `delete_many` stream** their matches and stop as soon as the writes cannot fit in one commit.

#### Processor time and the latch

- **`count()` walks in slices** and lets writers in between them.
- **`$unwind`** copies each record without the array it unwinds. **`$all`** compares sets.

#### Sizes and errors

- **List growth:** `{"$set": {"tags.999999999": 1}}` pads the list with that many `None` values today, which can exhaust memory. An update may pad a list by at most 1,000 positions.
- **List positions:** a path part such as `²` counts as a digit and then raises a bare `ValueError`, and so does a number of 5,000 digits. Only up to 9 ASCII digits will count as a position.
- **Extended JSON** whose top level is a single typed value, such as `{"$date": "..."}`, raises a bare `AssertionError` instead of a `ValidationError`.
- **A filter dict changed after `find()`** but before the cursor is read can give wrong results: the records are checked against the old filter, but the index range comes from the new one. Both will come from the filter as it was passed in.

#### As built (step 2)

- **`query/limits.py`** has `Budget`: an operation's deadline and how much it may hold. A cursor moves the deadline back by the time its reader keeps each record. Loops inside the library read the cursor's generator directly and skip that, which also makes `to_list()`, `count()` and pipelines a little faster than before.
- **Snapshots** gained `chunk()`, and `get_many()` is now part of the interface. Both stop at `CHUNK_BYTES` (4 MiB). A transaction's view merges its own writes into each chunk, and no longer walks its whole write set for every one.
- **Slices alone did not let writers in.** Windows' locks are not fair: the counting thread took the latch back before the waiting commit woke up, and one commit got in during the whole count. The engine now counts the threads that wait to write, and a read that comes in a series lets them go first, for at most 2 ms (`Engine::next_reader`). With a busy writer, counting a million cached records takes about 260 ms instead of 166 ms, and 244 commits got in. The same lock behaviour hurts checkpoints, which stays on the M6 list.
- **The early stop for big writes** is at twice `cache_size`, where a commit certainly fails. Until then the commit itself decides, as before.
- **Also fixed on the way:** `ejson.loads` raised a bare `RecursionError` for deeply nested text and a bare `ValueError` for numbers of thousands of digits.
- **Speed:** most operations run within 3% of step 1, or faster. A `for` loop over a cursor costs up to 5% more. `find_one` by `_id` takes 85 µs, as at the end of M3.
- **Tests:** `tests/test_limits.py` drives every method with a filter or a pipeline past its time limit, and fails if a new method has none. The random model test of the engine also reads every tree in chunks and counts it in slices.

### 5.2 Redaction

Applications log exceptions, so messages must not carry data. Today `DuplicateKeyError` prints the key, and `$abs needs a number` prints the stored value.

- **Rule:** a message may name databases, collections, indexes, fields, operators and types. It never includes a value from a record, filter, update or expression.
- **`DuplicateKeyError.key`** still carries the value for code that needs it.
- **`Literal`, `Trusted`, `F` conditions and `Encryption`** hide their contents in `repr`.
- **Logs:** Senorita logs nothing today. The slow-query log in M5 must follow the same rule.
- **Test:** a suite plants a marker value, drives every error path, and fails if the marker appears in the message, the arguments or a chained exception.

**As built (step 3):**

- **`shown()` in `errors.py`** writes every name in a message: quoted, escaped and cut to 80 characters, because a name can come from outside too, as a key in a client's JSON. A value shows only its type.
- **A check reads the library's own source** and fails if an error message contains a raw `{value!r}`, so a message added later cannot bring the problem back.
- **Duplicates in one `insert_many`** are reported by position ("records 3 and 7"), which helps more than the value did. Errors for a bad regular expression still give the reason ("unclosed group"), but no longer quote the pattern.
- **Some errors were not ours at all:** a number out of range in `$inc`, `$divide` or `$sum`, and a field name with half of a surrogate pair, raised bare Python exceptions, some of which carry the value. They are `ValidationError` now.

## 6. Encryption at rest

### 6.1 Keys

```
unlock key   from DPAPI, a passphrase or an environment variable   ┐ each wraps
recovery key printed once, kept offline                            ┘ the master key
master key   random, 256-bit: wraps the data keys
data key     random, 256-bit, numbered: encrypts pages and WAL records
```

The middle layer is what lets a data key be rotated without asking for the recovery key.

**One data key per cluster.** The plan describes one per database, but all databases share `data.sdb` and the WAL, so per-database keys would mean splitting the file first. What is lost for now is making a single database unreadable by deleting its key (tier "Later" in plan 6.7). Every page and record stores its key number, so the format leaves room for it.

**Providers:**

| Provider | Unlock key | Notes |
|---|---|---|
| `keyring` | DPAPI, user scope, no UI prompts | Only the same Windows account on the same machine can unlock it. A forced password reset by an administrator can break this for a local account: then the recovery key is needed. A service account may need its user profile loaded |
| `passphrase` | Argon2id, with the salt and parameters in the key file | Accepts a `str`, a `bytearray` or a function that returns one. Parameters are tuned in step 4, never below the OWASP minimum in plan 8.12 |
| `env` | `SENORITA_MASTER_KEY`, 32 random bytes in base64 | `senorita.generate_key()` makes one. Anything else is refused, so a weak password cannot be used by mistake |

**Recovery key:** `cluster.encryption.create_recovery_key()` returns it once, and calling it again replaces the old one. It holds 128 random bits plus a checksum, in groups of four characters. A library cannot print it safely by itself (it would land in server logs), so an encrypted cluster using `keyring` warns with `NoRecoveryKeyWarning` at every open until one exists.

**Key file:** `KEYS` in the cluster folder, with a second copy `KEYS.bak`, because losing it loses the data. It holds the cluster id, cipher, page size, the wrapped keys and a generation number, authenticated with a key derived from the master key. It is replaced atomically, and the valid copy with the highest generation wins.

**In memory:** keys live only in the Rust core, are wiped on drop (`zeroize`), and are locked against paging where Windows allows it. Page contents in the buffer pool are plaintext and can reach the page file or a crash dump.

### 6.2 Cipher and nonces

- **AES-256-GCM** with a 192-bit nonce, following the published XAES-256-GCM construction, when the CPU has AES instructions. **XChaCha20-Poly1305** otherwise. Both can be chosen explicitly. The construction is checked against its published test vectors.
- **Why not the plan's counter:** restoring an old copy of the folder also restores the counter. The next writes would then reuse nonces with the same key, which breaks AES-GCM. Random 192-bit nonces need no durable state and make a repeat practically impossible, whatever is copied or restored.
- **Bound to position:** each ciphertext is authenticated together with the cluster id, its key number and the page id, or the LSN and record kind. A page or record moved elsewhere fails. The page's LSN sits inside the encrypted part, so it is authenticated too.

**As built (step 4):** `crates/senorita-core/src/crypto/`.

- **Both ciphers match their published test vectors.** Sealing a 16 KiB page takes 10 µs with AES and 16 µs with XChaCha20 on the development laptop, close to the 12 µs of the page checksum.
- **The key file** is refused if any byte of it changes, also when the checksum is fixed to match. A simulated crash at every moment of a save leaves keys that open, either the old or the new.
- **Passphrases** cost 64 MiB, 3 passes and 4 lanes of Argon2id, the second choice of RFC 9106: 0.13 s for each guess, and once for each open. The file stores the cost, so it can be raised later, and absurd values in a changed file are refused.
- **The recovery key** has 28 characters in groups of four. A checksum tells a typing mistake from a wrong key.
- **Secrets** are in memory pages of their own, locked against paging, and wiped when dropped. Windows calls are the crate's only `unsafe` code, in `memory.rs`.

### 6.3 Pages (format version 3)

Every page, encrypted or not, gives up its last 48 bytes:

```
0..4      CRC32C of the stored bytes, in the clear
4..P-48   page header and body: ciphertext, or plaintext with key number 0
P-48..P   nonce (24) | tag (16) | key number (4) | reserved (4)
```

- **The CRC stays outside the encryption.** A bad CRC means disk damage; a good CRC with a bad tag means tampering or the wrong key. Damage can then be checked without a key.
- **Encryption happens in `Disk::write_page`, decryption in `Disk::read_page`.** The buffer pool, B+tree and MVCC code don't change, apart from `body_size()` and the body slices leaving out the last 48 bytes. Encryption writes to a scratch buffer, because the cached page must stay readable.
- **Meta pages are encrypted as well.** The page size then comes from `KEYS`.
- **The same layout for plaintext clusters** costs 0.3% of space and lets an existing cluster be encrypted in place (section 6.6).
- **Version 2 clusters are refused,** as in M3: export with the old build and import with the new one. There is no released version yet.

**As built (step 5):**

- **Writing always works on a copy of the page,** also without a key. A first version copied only if there was a key, and a key that appeared in between would have encrypted the page in the cache. Next to writing the page, the copy costs little.
- **The checksum uses the processor's instruction** (SSE4.2) if there is one: 2 µs for a page of 16 KiB instead of 12 with the table it falls back to. It runs over every page beside the encryption.
- **One damaged meta page is survived in more cases:** damage that happened to hit its version number kept the cluster from opening, although the other copy was good.
- **Tests:** the test files of the log, the store and the engine are compiled twice, for plain and for encrypted files, so every crash, torn-write and recovery test runs on both.

### 6.4 The WAL (version 2)

The record header gains a key number. When it isn't 0, the payload is `nonce | tag | ciphertext`, and the CRC covers the stored bytes.

- **Recovery:** a bad CRC in the newest segment is a torn tail, as today. A good CRC with a bad tag cannot come from a crash, so it is reported as corruption and the cluster doesn't open.
- **`append` returns the record's end.** The store computes it from the payload length today, which encryption changes.
- **Page images are compressed before encryption,** as now, so records don't grow much.

### 6.5 Opening a cluster

```python
cluster = senorita.open("./data", create=True, encryption=senorita.Encryption("keyring"))
```

| Cluster | Key provider configured | No key provider |
|---|---|---|
| New, `auto` | Encrypted | Plaintext, with `UnencryptedClusterWarning` |
| New, `none` | Error: contradictory settings | Plaintext, no warning |
| New, named cipher | Encrypted with it | Error |
| Existing, encrypted | Opened | Error that says a key is needed |
| Existing, plaintext | **Error**, never opened silently | Opened |

- The bold case stops an attacker from swapping an encrypted cluster for a plaintext one. It holds only when the provider is set in code or the environment, because `senorita.toml` sits in the folder the attacker can edit.
- the plan's default `key_provider = "keyring"` becomes unset. Otherwise a key would always be configured.
- A wrong key raises a new `EncryptionKeyError`, a `ConfigurationError`, never "corruption".
- `KEYS` is written and synced before `data.sdb`. If creation crashes in between, the next `create=True` reuses the file if it unlocks and refuses otherwise. It never overwrites it.
- **Folder permissions:** when Senorita creates the folder, only the current account, administrators and the system get access. Existing folders are left alone.

**As built (step 6):**

- **`client/encryption.py`** has `Encryption`, which decides nothing: it only says where the key comes from. The table above is `resolve()` for the settings and `unlock()` in the engine's `keys.rs` for the files.
- **`UnencryptedClusterWarning` comes before anything is created,** so a program that turns it into an error leaves no cluster behind.
- **A wrong setting is never repeated in the error:** whoever writes `encryption="my passphrase"` by mistake would find it in their logs.
- **A passphrase is compared in one Unicode form** (NFC), because keyboards and systems write letters such as "é" in two ways.

### 6.6 Rotation, and encrypting an existing cluster

All of these are methods of `cluster.encryption`, with async versions:

| Method | Effect | Cost |
|---|---|---|
| `change_provider(Encryption(...))` | Wraps the master key with a new passphrase, variable or account | Rewrites `KEYS` |
| `rotate_master_key()` | New master key. The old recovery key stops working, so it returns a new one | Rewrites `KEYS` |
| `rotate_data_key()` | New data key, then every page is rewritten | About the size of the data, written twice |
| `enable(Encryption(...))` | Encrypts a plaintext cluster: a rotation from key number 0 to 1 | As above |

**Rewriting pages safely.** A page overwritten in place can be torn by a crash, and only its image in the WAL repairs it. So the rewrite goes through ordinary write transactions, a few pages at a time, as vacuum does:

1. Add the new key to `KEYS` as active and mark the old one as retiring. New writes use the new key at once.
2. Walk every page, free pages included, in small transactions that log the page images. Reads and writes continue in between.
3. Checkpoint, and write both meta pages.
4. Scan the stored key numbers. When none is old, remove the old key from `KEYS`.

A crash leaves the old key marked as retiring, and the next open continues the walk. While key 0 is retiring, plaintext pages are accepted; afterwards they are refused.

**Limits to document:** old copies of the folder still open with the old keys, and an SSD may keep old blocks until it erases them.

**After a leak, the order matters:** first a new master key, then a new data key. Whoever has the old master key could open a data key wrapped with it later.

**As built (step 7):**

- **The engine works in steps** (`Engine::reencrypt_step`) of up to 64 pages, one transaction each, with a pause of 1 ms in between. `rotate_data_key()` and `enable()` call them until all is done. The async versions await each step, so they keep no thread, and a cancelled one returns at once.
- **What was interrupted goes on by itself:** the maintenance thread gives it a quarter of a second in each of its half-second rounds.
- **Step 3 is two checkpoints,** because each writes one of the two meta pages. Step 4 reads the key number of every page on the disk, and starts again at step 2 if one is old.
- **Adding a key and forgetting the old ones exclude each other.** Without that, a change begun at the very end of another one would have made the cluster forget the key in use. A review found this; the tests had not.
- **Tests:** a simulated crash at each of 900 moments of a change, then a check that nothing is lost and the change can be finished. Processes are also killed at random while the key changes and four threads write.

## 7. Steps

Each step ends with every check green, a commit and a push. The pull request opens after step 1.

1. **Injection protection:** `strict_values`, `trusted()`, `F`, `literal()` in expressions, the injection suite. Update the existing tests, benchmarks and the plan's examples that use plain operator dicts.
2. **Limits:** everything in 5.1.
3. **Redaction:** the message rule, hidden `repr`s and the marker suite.
4. **Crypto core (Rust):** ciphers with published test vectors, the key file, Argon2id, DPAPI and wiping. Measure page encryption speed for both ciphers.
5. **Encrypted pages and WAL:** format 3 and WAL version 2. The Rust crash, torn-write and recovery tests run in both modes.
6. **Python API:** `Encryption`, providers, the recovery key, the table in 6.5, warnings and folder permissions. The model, transaction, async and process-kill tests gain an encrypted variant.
7. **Rotation and `enable()`**, with crashes injected at every stage.
8. **Documents:** a [security guide](../security.md) with the threat model, and [`SECURITY.md`](../../SECURITY.md). The benchmark harness has an encrypted system and reads that miss the cache; running it waits until after v1.0.

**Tests for steps 5 to 7** also include: flip any byte of a page, record or key file and get a clean error; swap two pages; open with a wrong key; lose `KEYS` and recover from `KEYS.bak`; and search all files for a planted value and find nothing.

## 8. Risks

| Risk | Answer |
|---|---|
| Strict mode breaks every query with plain operators | There is no release yet, so now is the cheapest time. The error message says how to fix the call, and one setting turns it off |
| Lost key means lost data | Recovery key, a repeated warning until one exists, and two copies of the key file |
| Encryption slows the engine | Pages are encrypted only when they reach or leave the disk, so cached reads cost nothing extra. Commits encrypt their WAL record inside the latch; smaller records follow in M6 |
| DPAPI behaves differently under a service account | Tested under the account that runs CI; the guide explains how to test the real one, and the recovery key covers a failure |
| `unsafe` code for the Windows calls | One small module, the only exception to the workspace's `unsafe_code = "deny"`. (M7 added a second one, `objects.rs` in the extension: see the [M7 design](m7-v1.md), step 7b.) |
| A 30-second query limit breaks long jobs | The limit is per operation, can be raised per call, and the error names the setting |
| No independent review | Standard constructions only, published test vectors, and a plain statement in the documentation |
