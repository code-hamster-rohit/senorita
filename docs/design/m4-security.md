# M4 design: security for embedded applications

**Status:** step 1 (operator injection) is implemented; the rest is design. Written 2026-12-15 from the code at the end of M3 (0499c0f). "As built" notes record where an implemented step refined the design.

Read this with readme sections 6.7, 8.12, 10.5 and 14.

## 1. Goals and exit criteria

- **Operator injection is refused by default.** Input that arrives as a dict cannot become a query operator unless the developer's code says so.
- **Encryption at rest** for everything the engine writes: pages and the WAL. Keys come from the Windows account (DPAPI), a passphrase or an environment variable, and can be rotated.
- **Resource limits** on query time, sort and group memory, regex length and list growth.
- **No stored or queried values in error messages.**

**Exit criteria:**

1. The injection suite is green.
2. The crash, recovery and model tests pass with encryption on.
3. The redaction suite finds no planted value in any error message.
4. The cost of encryption is measured and published in `docs/benchmarks.md`.

**Changed from the original roadmap (decided 2026-12-15):**

- **Fuzzing moves to M7,** when every file format and parser is final. M4 keeps ordinary tests with damaged input, which run in seconds as part of the suite.
- **The external security review is no longer required.** The readme and `SECURITY.md` state instead that the library has had no independent review and is used at the reader's own discretion.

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

`F` is a first version of the builder in readme section 5: `== != < <= > >=`, `in_`, `not_in`, `contains`, `exists`, `matches`, `elem_match`, combined with `& | ~`, plus `F.price` and `-F.price` as sort keys. Every operand is treated as a literal, so `F.password == user_input` is always an equality test.

`and`, `or`, `not`, `in` and chained comparisons (`1 < F.n < 5`) cannot be overloaded in Python and would silently drop a condition, so they raise `TypeError`.

### 4.5 Aggregation expressions

`"$price"` is a legitimate field reference, so strict mode cannot tell it from hostile input. Untrusted strings in expressions need `literal()`, which step 1 makes work there. The readme says so in section 5.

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

Already in place: record size, nesting depth, filter depth, 100,000 values per `$in`, 1,000,000 groups, write-set size, transaction and cursor lifetimes. The ones to add or make configurable, all in `[limits]` and all raising `ResourceLimitExceeded`:

| Setting | Default | Covers |
|---|---|---|
| `query_timeout` | `30s` | Time spent executing one operation. A cursor's idle time doesn't count. Also a `timeout=` argument per call |
| `sort_memory_limit` | `100MiB` | In-memory sorts, and the data `$group` collects |
| `max_regex_length` | `4096` | Bytes in a pattern: today's fixed limit, now configurable |
| `max_in_values` | `100000` | Today's fixed limit, now configurable |

- **How time is checked:** Python checks a deadline between chunks and every few hundred records. `count()` walks a whole tree in one Rust call, so the deadline is passed down to it.
- **Sort size** is estimated from encoded record sizes. Sorts over the limit fail rather than spill to disk, so no temp files exist in M4. If spilling is added later, its files must be encrypted.
- **List growth:** `{"$set": {"tags.999999999": 1}}` pads the list with that many `None` values today, which can exhaust memory. An update may pad a list by at most 1,000 positions.
- **Related bugs:** a path part such as `²` counts as a digit and then raises a bare `ValueError`. Only ASCII digits will count as list positions. Extended JSON whose top level is a single typed value, such as `{"$date": "..."}`, raises a bare `AssertionError` instead of a `ValidationError`.
- **A filter dict changed after `find()`** but before the cursor is read can give wrong results: the records are checked against the old filter, but the index range comes from the new one. Both will come from the filter as it was passed in.

### 5.2 Redaction

Applications log exceptions, so messages must not carry data. Today `DuplicateKeyError` prints the key, and `$abs needs a number` prints the stored value.

- **Rule:** a message may name databases, collections, indexes, fields, operators and types. It never includes a value from a record, filter, update or expression.
- **`DuplicateKeyError.key`** still carries the value for code that needs it.
- **`Literal`, `Trusted`, `F` conditions and `Encryption`** hide their contents in `repr`.
- **Logs:** Senorita logs nothing today. The slow-query log in M5 must follow the same rule.
- **Test:** a suite plants a marker value, drives every error path, and fails if the marker appears in the message, the arguments or a chained exception.

## 6. Encryption at rest

### 6.1 Keys

```
unlock key   from DPAPI, a passphrase or an environment variable   ┐ each wraps
recovery key printed once, kept offline                            ┘ the master key
master key   random, 256-bit: wraps the data keys
data key     random, 256-bit, numbered: encrypts pages and WAL records
```

The middle layer is what lets a data key be rotated without asking for the recovery key.

**One data key per cluster.** The readme describes one per database, but all databases share `data.sdb` and the WAL, so per-database keys would mean splitting the file first. What is lost for now is making a single database unreadable by deleting its key (tier "Later" in readme 6.7). Every page and record stores its key number, so the format leaves room for it.

**Providers:**

| Provider | Unlock key | Notes |
|---|---|---|
| `keyring` | DPAPI, user scope, no UI prompts | Only the same Windows account on the same machine can unlock it. A forced password reset by an administrator can break this for a local account: then the recovery key is needed. A service account may need its user profile loaded |
| `passphrase` | Argon2id, with the salt and parameters in the key file | Accepts a `str`, a `bytearray` or a function that returns one. Parameters are tuned in step 4, never below the OWASP minimum in readme 8.12 |
| `env` | `SENORITA_MASTER_KEY`, 32 random bytes in base64 | `senorita.generate_key()` makes one. Anything else is refused, so a weak password cannot be used by mistake |

**Recovery key:** `cluster.encryption.create_recovery_key()` returns it once, and calling it again replaces the old one. It holds 128 random bits plus a checksum, in groups of four characters. A library cannot print it safely by itself (it would land in server logs), so an encrypted cluster using `keyring` warns with `NoRecoveryKeyWarning` at every open until one exists.

**Key file:** `KEYS` in the cluster folder, with a second copy `KEYS.bak`, because losing it loses the data. It holds the cluster id, cipher, page size, the wrapped keys and a generation number, authenticated with a key derived from the master key. It is replaced atomically, and the valid copy with the highest generation wins.

**In memory:** keys live only in the Rust core, are wiped on drop (`zeroize`), and are locked against paging where Windows allows it. Page contents in the buffer pool are plaintext and can reach the page file or a crash dump.

### 6.2 Cipher and nonces

- **AES-256-GCM** with a 192-bit nonce, following the published XAES-256-GCM construction, when the CPU has AES instructions. **XChaCha20-Poly1305** otherwise. Both can be chosen explicitly. The construction is checked against its published test vectors.
- **Why not the readme's counter:** restoring an old copy of the folder also restores the counter. The next writes would then reuse nonces with the same key, which breaks AES-GCM. Random 192-bit nonces need no durable state and make a repeat practically impossible, whatever is copied or restored.
- **Bound to position:** each ciphertext is authenticated together with the cluster id, its key number and the page id, or the LSN and record kind. A page or record moved elsewhere fails. The page's LSN sits inside the encrypted part, so it is authenticated too.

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

### 6.4 The WAL (version 2)

The record header gains a key number. When it isn't 0, the payload is `nonce | ciphertext | tag`, and the CRC covers the stored bytes.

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
- The readme's default `key_provider = "keyring"` becomes unset. Otherwise a key would always be configured.
- A wrong key raises a new `EncryptionKeyError`, a `ConfigurationError`, never "corruption".
- `KEYS` is written and synced before `data.sdb`. If creation crashes in between, the next `create=True` reuses the file if it unlocks and refuses otherwise. It never overwrites it.
- **Folder permissions:** when Senorita creates the folder, only the current account, administrators and the system get access. Existing folders are left alone.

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

## 7. Steps

Each step ends with every check green, a commit and a push. The pull request opens after step 1.

1. **Injection protection:** `strict_values`, `trusted()`, `F`, `literal()` in expressions, the injection suite. Update the existing tests, benchmarks and readme examples that use plain operator dicts.
2. **Limits:** the settings in 5.1, the list-growth cap and the digit fix.
3. **Redaction:** the message rule, hidden `repr`s and the marker suite.
4. **Crypto core (Rust):** ciphers with published test vectors, the key file, Argon2id, DPAPI and wiping. Measure page encryption speed for both ciphers.
5. **Encrypted pages and WAL:** format 3 and WAL version 2. The Rust crash, torn-write and recovery tests run in both modes.
6. **Python API:** `Encryption`, providers, the recovery key, the table in 6.5, warnings and folder permissions. The model, transaction, async and process-kill tests gain an encrypted variant.
7. **Rotation and `enable()`**, with crashes injected at every stage.
8. **Benchmarks and documents:** encryption cost, a security guide with the threat model, and `SECURITY.md`.

**Tests for steps 5 to 7** also include: flip any byte of a page, record or key file and get a clean error; swap two pages; open with a wrong key; lose `KEYS` and recover from `KEYS.bak`; and search all files for a planted value and find nothing.

## 8. Risks

| Risk | Answer |
|---|---|
| Strict mode breaks every query with plain operators | There is no release yet, so now is the cheapest time. The error message says how to fix the call, and one setting turns it off |
| Lost key means lost data | Recovery key, a repeated warning until one exists, and two copies of the key file |
| Encryption slows the engine | Pages are encrypted only when they reach or leave the disk, so cached reads cost nothing extra. Commits encrypt their WAL record inside the latch: measured in step 5, and smaller records follow in M6 |
| DPAPI behaves differently under a service account | Tested under the account that runs CI; the guide explains how to test the real one, and the recovery key covers a failure |
| `unsafe` code for the Windows calls | One small module, the only exception to the workspace's `unsafe_code = "deny"` |
| A 30-second query limit breaks long jobs | The limit is per operation, can be raised per call, and the error names the setting |
| No independent review | Standard constructions only, published test vectors, and a plain statement in the documentation |
