# Versions and support

What a version number of Senorita promises, how long a release is looked after, and what it runs on.

## Semantic versioning

Senorita's versions are `MAJOR.MINOR.PATCH`, as [semantic versioning](https://semver.org/) defines them:

- a **patch** release fixes bugs and changes nothing that this document covers;
- a **minor** release adds, and may deprecate, but removes nothing and breaks nothing;
- a **major** release may remove what was deprecated, and change what this document covers. Its changelog says what, and [upgrading.md](upgrading.md) how to move across.

### What it covers

- **The Python API:** `senorita.open()`, every name in `senorita.__all__`, and the modules `senorita.asyncio`, `senorita.ejson` and `senorita.errors`; what their classes, functions and methods take, return and raise, as the [API reference](api.md) says. `tests/api.txt` lists all of it, and a test fails when the code differs from that list.
- **The file formats:** everything in [format.md](format.md). A newer release reads every file that 1.0 or a later release wrote, and refuses a file that a newer release wrote in a form it does not know, with `IncompatibleFormatError`.
- **Configuration:** the keys of `senorita.toml`, the matching environment variables (`SENORITA_<SECTION>__<KEY>`) and the fields of `senorita.Config`, with their meanings and defaults. A new default that changes behaviour is a change that this document covers.
- **Errors:** the exception classes, their place in the hierarchy, and their numeric `code`.
- **Observability:** the names of metrics, of loggers (`senorita`, `senorita.slow`) and of the fields of structured log records.

### What it does not cover

- **The wording of messages,** in exceptions, warnings and logs. Code should look at the exception's class and `code`, not at its text.
- **The output of `explain()`,** `stats()`, `health()` and `doctor()` beyond their documented keys: they may gain keys, and their values may describe new things.
- **Internal names:** every module other than those above (`senorita._client`, `senorita._query`, `senorita._codec` and the rest), and every name with a leading underscore. They may change in any release.
- **Speed and memory,** which every release tries to improve, and none promises.

### Provisional parts

These may change in a minor release, with a changelog entry:

- `senorita.storage`, the interface for storage engines of other projects;
- the exceptions reserved for the server mode, which 1.0 never raises: `NetworkError`, `OperationTimeout`, `CommitOutcomeUnknown`, `AuthenticationError` and `PermissionDenied`.

## Deprecation

A name, argument or behaviour that a later release removes is first **deprecated**:

1. It keeps working as before, and warns with `senorita.SenoritaDeprecationWarning` (a `DeprecationWarning`) each time it is used. The warning says since which release, until which release, and what to use instead.
2. It stays for at least **two minor releases and six months**, whichever is longer, and goes only in a **major** release.
3. The changelog lists it under "Deprecated" in the release that deprecates it, and under "Removed" in the one that removes it.

Python shows a `DeprecationWarning` when it comes from `__main__` and in test runners such as pytest. To see every one, run with `python -W default::DeprecationWarning`.

## Support

- **Fixes** go to the newest minor release of the current major version, as patch releases.
- **Long-term support:** when a new major version is released, the last minor release of the major version before it gets security fixes, and fixes for data loss or damage, for **12 more months**.
- **Security reports** are answered within 7 days. A fix for a critical or high severity problem is published within 30 days, others within 90 days. [SECURITY.md](../SECURITY.md) says how to report one, and which versions get fixes.

## What it runs on

| | Supported |
|---|---|
| Operating system | Windows 10 and later |
| Processor | x86-64 (any 64-bit Intel or AMD processor) and arm64 |
| Python | CPython 3.15 and later, with the GIL or free-threaded |
| Rust, to build from source | 1.100 and later |

A minor release may stop supporting a Python version, a Windows version or a Rust version; the changelog says so one minor release ahead. Senorita runs only on Windows ([readme](../readme.md#supported-platforms)).

Each release has wheels for both processors, for its Python version with and without the GIL ([releases.md](releases.md)). A newer Python version gets wheels in a new release; until then, pip can build one from the source distribution, which needs Rust.
