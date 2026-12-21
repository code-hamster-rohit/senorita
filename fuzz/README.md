# Fuzzing Senorita

The fuzz targets of every parser of bytes that Senorita did not just write itself: files from the disk, files given to restore and salvage, and the extension's record codec and matcher. What each one checks, and why, is in the [M7 design](../docs/design/m7-v1.md), step 6. The Python side (extended JSON, NDJSON, queries, names, settings, `$regex`, backup manifests) is fuzzed with Hypothesis in `tests/test_fuzz.py`.

This folder is a Cargo workspace of its own, built with stable Rust and [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz) (libFuzzer). It runs on Windows, like the engine: cargo-fuzz links libFuzzer for MSVC targets, and without a sanitizer it needs no nightly compiler.

## Setting up

```powershell
cargo install cargo-fuzz --version 0.13.2 --locked   # or its release's Windows binary
pip install -e .                                     # the extension, for the record target
$env:PYO3_PYTHON = (Resolve-Path .venv/Scripts/python.exe)
```

The extension's targets (`record`, `fields`, `matcher`, `keys`) compile its `codec.rs`, `keys.rs` and `matcher.rs` into this crate as they are (`src/lib.rs`), and run them in an interpreter that they start: the Python of `PYO3_PYTHON`, whose DLL must be on `PATH` when they run. The `record` target also imports `senorita` from the checkout's `python/` folder, to compare the decoder with the Python codec.

## The targets

| Target | Its input |
|---|---|
| `data_file` | a data file |
| `node` | a flag (leaf or internal), a key to search for, and a page |
| `wal_segment` | a log segment |
| `store` | steps on a store: commits, checkpoints, records of the input's making; then a crash |
| `delta` | a flag, a checksum, the runs of a delta, and a page |
| `keyfile` | flags (write the checksum again; write `KEYS.bak` too) and a key file |
| `recovery_key` | the text of a recovery key |
| `backup` | an incremental backup's pages file, or changes to the real one |
| `archive` | which archived segment, and its bytes or changes to them |
| `salvage` | a data file and two log segments |
| `mvcc_keys` | a timestamp and two keys |
| `record` | a record's bytes |
| `fields` | a flag (keep or leave out), names, and a record |
| `matcher` | a matcher's program, and a record |
| `keys` | a record |

Each harness in `src/engine.rs` and `src/extension.rs` says what it reads and what it checks. A harness panics only for a finding; every documented refusal of a bad input is a normal return.

## Running

From the checkout's root:

```powershell
cargo fuzz build -s none --fuzz-dir fuzz
cargo fuzz run -s none --fuzz-dir fuzz record fuzz/corpus/record -- -max_len=65536 -timeout=10 -rss_limit_mb=2048
```

To replay a corpus without fuzzing, as CI does on every push: `cargo fuzz run -s none --fuzz-dir fuzz <target> fuzz/corpus/<target> -- -runs=0`.

A finding leaves its input in `fuzz/artifacts/<target>/`. It gets a fix and a regression test in the code it found, and its input joins the target's corpus, so that CI keeps replaying it.

## The corpora

`fuzz/corpus/<target>/` holds each target's inputs, named by the SHA-1 of their contents. `python fuzz/seeds.py` writes the seeds, made from the 1.0.0 compatibility fixtures and from records that `senorita` encodes. After a run, `cargo fuzz cmin -s none --fuzz-dir fuzz <target> fuzz/corpus/<target>` keeps only the inputs that cover something the others do not, and what is left is committed.
