# Security guide

For developers who build an application on Senorita: what it protects, what it does not, and what you need to do. The reasons behind the choices are in the [design](design/m4-security.md).

**No independent review.** No outside security expert has reviewed Senorita. It uses well-known ciphers and constructions from the RustCrypto libraries, checked against their published test vectors, but whether that is enough for your data is your own decision.

## What is protected

| Attacker | Protected? |
|---|---|
| A user of your application who sends crafted input | Yes, if you follow [Input from users](#input-from-users) |
| Someone who copies the data folder, steals the disk or finds it on a discarded one | Yes, if the cluster is encrypted |
| Someone who edits the files while the application is stopped | Changed pages and log records are noticed if the cluster is encrypted. **An older copy put back in their place is not** |
| Another account on the same machine, not an administrator | Yes, if the cluster uses the `keyring` provider, or the folder's permissions keep them out |
| An administrator, or malware running as your application's account | **No.** They can read your program's memory or use its keys |

## Input from users

A dict from outside is never read as query operators, so `{"$ne": ""}` in place of a string gets an error instead of a match. Three things are left to you:

- **Aggregation expressions:** put `literal(value)` around outside input. There, the text `"$name"` means the field `name`.
- **Field names, sort keys, whole filters and whole updates:** never take them from a client.
- **Types:** check them, for example with Pydantic. `None` matches records that do not have the field.

The [queries guide](queries.md#operators-in-a-dict) has examples, and the [FastAPI guide](fastapi.md#step-4-lists-and-searches) shows it in an application.

**Limits** stop one request from taking the server for itself: 30 seconds per operation, 100 MiB per sort, and more in the [`[limits]`](api.md#limits-limits) of the configuration. Lower `query_timeout` for an application with many users, and pass `timeout=` to the few queries that need longer.

## Encryption at rest

### Turning it on

```python
import senorita

cluster = senorita.open_cluster("./data", create=True, encryption=senorita.Encryption("keyring"))
print(cluster.encryption.create_recovery_key())  # once: write it down, keep it elsewhere
```

Pass the same `encryption=` every time you open the cluster. Everything the engine writes is encrypted: pages and the write-ahead log, so records, indexes, and the names of databases, collections and fields.

| Provider | What opens the cluster | Good for | Watch out for |
|---|---|---|---|
| `Encryption("keyring")` | The Windows account that runs the program, on this machine | An application on one server | Nothing else opens it: not another account, not another machine. An administrator's forced password reset can break it |
| `Encryption("env")` | The environment variable `SENORITA_MASTER_KEY`, made with `senorita.generate_key()` | Servers that get their secrets from a secret store | Whoever can read the variable can read the data |
| `Encryption("passphrase", passphrase=...)` | A text. It can also be a function that returns it, so your program need not keep it | A program that asks its user | A short passphrase can be guessed by someone who has the files. Each open takes about 0.13 s, to slow such guessing down |

With `from senorita import db`, write `key_provider = "keyring"` or `"env"` under `[security]` in `senorita.toml`, and the database is encrypted when it is made. `db.cluster.encryption` is what these examples call `cluster.encryption`.

If somebody else could exchange your files, set the provider in the environment (`SENORITA_SECURITY__KEY_PROVIDER`) or in the code instead. Whoever can write into the folder of the database, or of the program, can edit `senorita.toml`, too. With a provider set, Senorita refuses a cluster that is not encrypted.

### The recovery key

`create_recovery_key()` returns a text of 28 characters, this once. It opens the cluster when its provider cannot: on a new machine, after a password reset, or if the variable is lost.

```python
encryption = senorita.Encryption("keyring", recovery_key="...")
cluster = senorita.open_cluster("./data", encryption=encryption)
```

From then on, the provider given with it opens the cluster, and the recovery key keeps working. **Without the recovery key and the provider, the data is gone.** Keep the key away from the server. Creating a new one replaces it.

### Encrypting an existing cluster

```python
cluster = senorita.open_cluster("./data")
cluster.encryption.enable(senorita.Encryption("keyring"))
```

Reads and writes go on while it runs. If the program stops halfway, open the cluster with its key: it finishes in the background. Copies you made earlier stay readable, so delete them. An SSD may keep old blocks for a while.

### Changing keys

All of these work while the cluster is in use.

| Situation | What to call |
|---|---|
| A new passphrase, variable or account | `cluster.encryption.change_provider(Encryption(...))` |
| The recovery key may have been seen, but nobody has a copy of the folder | `cluster.encryption.create_recovery_key()`, which replaces it |
| Someone may have a copy of the folder **and** something that opens it | First `rotate_master_key(Encryption(...))` with a new passphrase, variable or account. It returns a new recovery key if there was one. Then `rotate_data_key()` |

The last row keeps them out of everything you write from then on. The copy they have stays readable to them.

`rotate_data_key()` and `enable()` write everything again, about twice the size of the data, and need free space for the log meanwhile (up to `checkpoint_wal_size`, 1 GiB). When they return, nothing on the disk needs the old key any more, or is readable without a key. So if a backup is being made, which needs the log from before, they wait until it is complete. The others take no noticeable time.

### What stays readable without a key

File sizes, the number of pages, the size of each log record, `senorita.toml`, and the process and machine name in `LOCK.owner`. NDJSON exports are plain text: protect or delete them yourself.

### What it costs

Reads from the cache cost nothing extra. Encrypting or decrypting a page of 16 KiB takes about 10 µs with AES-256-GCM on a laptop whose processor has instructions for it, and 16 µs with XChaCha20-Poly1305, which the others use. In the [benchmarks](benchmarks.md#what-encryption-costs), 1,000 records inserted in one call take 12% longer with it, and single writes 2 to 3%. To read a record whose page is not in the cache takes about 11 µs more.

## Copies and other machines

**A backup of an encrypted cluster is encrypted,** with the same keys, and so is its log archive. What opens the cluster at that moment opens the backup, so a passphrase or a variable that was changed later does not. Keep what opens your oldest backup, or make the backup with `encryption=` for a key of its own. The [operations guide](operations.md#3-backups) says how to make backups and restore them.

**On another machine,** a `keyring` cluster and its backups open only with the recovery key.

**To copy the folder itself,** close the cluster first, and copy all of it. `KEYS` and `KEYS.bak` belong to the data: without them, nobody can open it.

Try it once before you need it: restore a backup on another machine, with the recovery key.

## The folder and the account

- **A new folder** gives access to the account that creates the cluster, administrators and the system, and to nobody else. Create it with the account your service runs as.
- **A folder that exists** keeps its permissions. Check them.
- **Services:** test `keyring` with the real service account on the real machine before you store anything important. Some services run without a loaded user profile, and Windows may then have no key store for them. IIS calls the setting "Load User Profile".

## Logs and errors

Error messages name collections, fields, operators and types, never a stored or queried value, so you can log them. `DuplicateKeyError.key` holds the value for your code: do not log that.

## Before you go live

1. Encryption is on, and the provider is set in code or the environment.
2. The recovery key exists, is stored elsewhere, and has been tried on a copy.
3. The service runs with an account of its own, not as an administrator.
4. The folder's permissions admit that account only.
5. Backups are made on a schedule, copies of them go to another machine, and one has been restored there.
6. `query_timeout` fits your slowest normal request.
