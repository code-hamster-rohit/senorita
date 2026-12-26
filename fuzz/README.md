# Fuzzing Senorita

The fuzz targets of every parser of bytes that Senorita did not just write itself: files from the disk, files given to restore and salvage, and what the extension reads in records: its codec, its matcher, its grouper, its sorter, and what makes keys and the entries of indexes. What each one checks, and why, is in the [M7 design](../docs/design/m7-v1.md), step 6. The Python side (extended JSON, NDJSON, queries, names, settings, `$regex`, backup manifests) is fuzzed with Hypothesis in `tests/test_fuzz.py`.

This folder is a Cargo workspace of its own, built with stable Rust and [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz) (libFuzzer). It runs on Windows, like the engine: cargo-fuzz links libFuzzer for MSVC targets, and without a sanitizer (`-s none`) it needs no nightly compiler. `src/windows.rs` supplies what a sanitizer's runtime would: the ends of the coverage sections, and failures that libFuzzer can see. Every target must call `senorita_fuzz::init()`, because without it a panic does not leave its input.

## Setting up

```powershell
cargo install cargo-fuzz --version 0.13.2 --locked   # or its release's Windows binary
pip install -e .                                     # the extension, for the record target
$env:PYO3_PYTHON = (Resolve-Path .venv/Scripts/python.exe)
```

The extension's targets (`record`, `fields`, `matcher`, `keys`, `group`, `entries`) compile its `codec.rs`, `keys.rs`, `matcher.rs`, `group.rs`, `entries.rs` and `sort.rs`, and what these need, into this crate as they are (`src/lib.rs`), and run them in an interpreter that they start: the Python of `PYO3_PYTHON`, whose DLL must be on `PATH` when they run. They also import `senorita` from the checkout's `python/` folder, to compare the decoder with the Python codec and with the classes of records, and the grouper, the entries of indexes and the places in a sorted result with the code in Python (`src/agree.py`).

## The targets

| Target | Its input |
|---|---|
| `data_file` | a data file |
| `node` | a flag (leaf or internal), a key to look for, to write and to delete, and a page |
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
| `group` | one to three records, and a query for the grouper |
| `entries` | a record, and the fields of an index or a sort |

Each harness in `src/engine.rs` and `src/extension.rs` says what it reads and what it checks. A harness panics only for a finding; every documented refusal of a bad input is a normal return.

## Running

### Every target, for a long time

```powershell
python fuzz/run.py                      # Ctrl+C stops it, and the same command goes on
python fuzz/run.py --status             # how far it is, from another terminal
python fuzz/run.py --again store node   # after a fix: build, and these start over
python fuzz/run.py --collect            # at the end: new inputs into fuzz/corpus
```

It builds the targets, replays the corpora, and runs the targets in turns, four at a time, until each has had 8 hours of processor time, or 16 if it goes through much code, and then an hour of it without new coverage (`--hours`, `--quiet`, `--jobs`). Every second turn also takes a new value in a comparison for progress (`-use_value_profile`), which finds the way to places that need many right bytes at once. It keeps everything in `%LOCALAPPDATA%\senorita-fuzz`, outside the checkout: the corpora as they grow, the logs, and the inputs of the findings in `artifacts\<target>\`. The targets run as copies, so work in the checkout does not disturb them. It counts slow inputs (`slow-unit-...`) apart from the findings: they took two seconds or more, and when the computer is busy, that can happen to any input. Replay one alone before you look for a cause.

### On GitHub

The workflow `fuzz.yml` does the same on GitHub's runners, with a job for each target: four processes share its corpus, for at most five hours. Start it by hand (*Actions*, *Fuzzing*, *Run workflow*; there you can also name the targets that shall run), or give a pull request the label `fuzz`. A job that finds something ends at once and fails. The others go on.

Every job leaves an artifact, `results-<target>`, with its logs, the inputs of its findings (`artifacts/`), and the new inputs for the corpus. Copy the last ones into the checkout, and the next run begins with them:

```bash
gh run download <run> --pattern 'results-*' --dir results
cp -r results/*/fuzz .
```

The repository is public, and so are the logs and the artifacts, findings included.

### One target

From the checkout's root:

```powershell
cargo fuzz build -s none --fuzz-dir fuzz
cargo fuzz run -s none --fuzz-dir fuzz record fuzz/corpus/record -- -timeout=10 -rss_limit_mb=1024
```

This adds what it finds to `fuzz/corpus/record`, and leaves the inputs of findings in `fuzz/artifacts/record/`. To replay a corpus without fuzzing, as CI does on every push: `cargo fuzz run -s none --fuzz-dir fuzz <target> fuzz/corpus/<target> -- -runs=0`.

### A finding

It gets a fix and a regression test in the code it found, and its input joins the target's corpus, so that CI keeps replaying it. Then the target runs again (`--again`).

## The corpora

`fuzz/corpus/<target>/` holds each target's inputs, named by the SHA-1 of their contents. `python fuzz/seeds.py` writes the seeds, made from the 1.0.0 compatibility fixtures and from records that `senorita` encodes. After a run, `python fuzz/run.py --collect` adds the inputs that reach code that the committed ones do not. It never removes any: the seeds and the inputs of old findings stay.
