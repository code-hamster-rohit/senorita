"""The long fuzzing run (M7 design, step 6).

Usage, in the development environment, from the checkout::

    python fuzz/run.py                     # build, replay the corpora, fuzz
    python fuzz/run.py --status            # how far it is, from another terminal
    python fuzz/run.py --again store node  # after a fix: build, and these start over
    python fuzz/run.py --collect           # at the end: into fuzz/corpus

Every target runs until it has had ``--hours`` of processor time (8) and has
found no new coverage in the last ``--quiet`` minutes of it (60). ``--jobs`` of
them run at once (4), in turns: a quarter of an hour first, so that what is
easy to find shows early, then an hour at a time. A finding (a panic, a hang,
memory without end) ends a turn and leaves its input; the target's next turn
goes on from the corpus it has. A target whose turns keep ending within a
minute stops, because it cannot get past its findings before they are fixed.

Ctrl+C stops the run, and so may a restart of the machine: the same command
goes on where it was. While it runs, it keeps Windows from sleeping.

Everything is kept outside the checkout, in ``%LOCALAPPDATA%/senorita-fuzz``
(``--data``): the build, copies of the targets and of the Python package (so
that work in the checkout does not change what runs), the corpora as they grow,
``artifacts/<target>/`` with the inputs of the findings, the logs, and the
state of the run.
"""

from __future__ import annotations

import argparse
import ctypes
import json
import msvcrt
import os
import queue
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import tomllib
from collections import deque
from collections.abc import Callable, Iterable
from ctypes import wintypes
from dataclasses import asdict, dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FUZZ = ROOT / "fuzz"
TRIPLE = "x86_64-pc-windows-msvc"
CARGO_BIN = Path.home() / ".cargo" / "bin"

#: Seconds of processor time in a target's first turn, and in the later ones.
FIRST_TURN = 15 * 60
TURN = 60 * 60
#: A turn that a failure ends sooner than this is a short one, and so many
#: short ones in a row stop the target.
SHORT = 60
MAX_SHORT = 20

#: How long an input may be, where the longest seed (libFuzzer's default) is
#: shorter than what the harness reads (``fuzz/src``).
MAX_LEN = {
    "node": 4200,
    "store": 32 * 1024,
    "delta": 12_300,
    "recovery_key": 256,
    "salvage": 200_000,
    "record": 16 * 1024,
}
#: A unit that takes 10 s has hung, and one that takes 2 s is worth a look
#: (``slow-unit-``). Nothing here needs a gigabyte.
OPTIONS = [
    "-timeout=10",
    "-report_slow_units=2",
    "-rss_limit_mb=1024",
    "-print_final_stats=1",
    "-reload=0",
]

STATUS = re.compile(rb"#(\d+)\t\S+ +cov: (\d+) ")
WRITTEN = re.compile(rb"Test unit written to (.+)")

kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
kernel32.GetProcessTimes.argtypes = [wintypes.HANDLE, *[ctypes.POINTER(wintypes.FILETIME)] * 4]
kernel32.SetThreadExecutionState.argtypes = [wintypes.DWORD]
#: ES_CONTINUOUS | ES_SYSTEM_REQUIRED: no sleep while the calling thread lives.
STAY_AWAKE = 0x80000001


@dataclass
class Progress:
    """How far a target is."""

    #: Seconds of processor time so far, and when the coverage last grew.
    cpu: float = 0.0
    grown: float = 0.0
    coverage: int = 0
    runs: int = 0
    #: Turns in a row that a failure ended early.
    short: int = 0
    #: The inputs of its findings, and what each one did.
    findings: list[list[str]] = field(default_factory=list)


class Turn:
    """One process of a target: its output, read as it comes."""

    def __init__(self, process: subprocess.Popen[bytes], log: Path) -> None:
        self.process = process
        self.log = log
        self.coverage = 0
        self.runs = 0
        #: The processor time at which the coverage last grew.
        self.grown = 0.0
        self.message = ""
        self.written: list[str] = []
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self) -> None:
        assert self.process.stdout is not None
        panicked = False
        with self.log.open("ab") as log:
            for line in self.process.stdout:
                log.write(time.strftime("%m-%d %H:%M:%S ").encode() + line)
                if status := STATUS.match(line):
                    self.runs = int(status[1])
                    if int(status[2]) > self.coverage:
                        self.coverage = int(status[2])
                        self.grown = self.cpu()
                    continue
                log.flush()
                text = line.decode(errors="replace").strip()
                if panicked:
                    self.message += " " + text
                    panicked = False
                elif text.startswith("panicked at "):
                    self.message = text
                    panicked = True
                elif "ERROR: libFuzzer:" in text and not self.message:
                    self.message = text.partition("ERROR: ")[2]
                elif written := WRITTEN.search(line):
                    self.written.append(written[1].decode(errors="replace").strip())

    def cpu(self) -> float:
        """The processor time that the process has had, in seconds."""
        times = [wintypes.FILETIME() for _ in range(4)]
        handle = int(self.process._handle)  # type: ignore[attr-defined]
        if not kernel32.GetProcessTimes(handle, *(ctypes.byref(t) for t in times)):
            raise ctypes.WinError(ctypes.get_last_error())
        return sum((t.dwHighDateTime << 32) + t.dwLowDateTime for t in times[2:]) / 1e7

    def stop(self) -> None:
        """End the process; libFuzzer says on Ctrl+Break what it did."""
        try:
            self.process.send_signal(signal.CTRL_BREAK_EVENT)
            self.process.wait(timeout=10)
        except OSError, subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()


class Run:
    def __init__(self, data: Path, hours: float, quiet: float) -> None:
        self.data = data
        self.enough = hours * 3600
        self.quiet = quiet * 60
        self.progress = {name: Progress() for name in targets()}
        self.waiting: deque[str] = deque()
        self.stopping = threading.Event()
        self.lock = threading.Lock()
        #: What the main thread prints: a terminal that is held up, by text
        #: selected in it, holds up nothing else.
        self.messages: queue.SimpleQueue[str] = queue.SimpleQueue()
        self.saved = 0.0
        for folder in ("logs", "bin"):
            (data / folder).mkdir(parents=True, exist_ok=True)
        for name in self.progress:
            for folder in ("corpus", "artifacts"):
                (data / folder / name).mkdir(parents=True, exist_ok=True)

    # -- what is kept

    def load(self) -> None:
        try:
            state = json.loads((self.data / "state.json").read_text(encoding="utf-8"))
        except FileNotFoundError:
            return
        for name, progress in state.items():
            if name in self.progress:
                self.progress[name] = Progress(**progress)

    def save(self) -> None:
        with self.lock:
            state = {name: asdict(progress) for name, progress in self.progress.items()}
            new = self.data / "state.new"
            new.write_text(json.dumps(state, indent=1), encoding="utf-8")
            # `--status` may be reading the file; the next save will do.
            try:
                new.replace(self.data / "state.json")
            except PermissionError:
                return
            self.saved = time.monotonic()

    def say(self, text: str) -> None:
        line = time.strftime("%m-%d %H:%M  ") + text
        with self.lock, (self.data / "logs" / "run.log").open("a", encoding="utf-8") as log:
            log.write(line + "\n")
        self.messages.put(line)

    # -- the targets

    def build(self) -> None:
        """Build the targets, and copy them and the Python package."""
        path = f"{os.environ['PATH']};{CARGO_BIN}"
        if shutil.which("cargo-fuzz", path=path) is None:
            sys.exit("cargo-fuzz is not installed: see fuzz/README.md, Setting up")
        env = {
            "CARGO_BUILD_JOBS": "4",
            **os.environ,
            "PATH": path,
            "PYO3_PYTHON": sys.executable,
            "CARGO_TARGET_DIR": str(self.data / "target"),
        }
        log = self.data / "logs" / "build.log"
        print(f"building the targets (some minutes the first time; {log})", flush=True)
        cargo = shutil.which("cargo", path=path) or "cargo"
        with log.open("wb") as out:
            process = subprocess.Popen(
                [cargo, "fuzz", "build", "-s", "none", "--fuzz-dir", "fuzz"],
                cwd=ROOT,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
            assert process.stdout is not None
            for line in process.stdout:
                out.write(line)
                print("  " + line.decode(errors="replace").rstrip()[:160], flush=True)
        if process.wait() != 0:
            sys.exit(f"the build failed: {log}")
        self.copy(self.data / "target" / TRIPLE / "release")

    def copy(self, built: Path) -> None:
        for name in self.progress:
            for suffix in (".exe", ".pdb"):
                shutil.copy2(built / (name + suffix), self.data / "bin")
        shutil.rmtree(self.data / "python", ignore_errors=True)
        shutil.copytree(
            ROOT / "python", self.data / "python", ignore=shutil.ignore_patterns("__pycache__")
        )

    def seed(self) -> None:
        """Give each target the committed inputs that it does not have."""
        for name in self.progress:
            for path in (FUZZ / "corpus" / name).iterdir():
                to = self.data / "corpus" / name / path.name
                if not to.exists():
                    shutil.copyfile(path, to)

    def start(self, name: str, *options: str) -> Turn:
        env = {
            **os.environ,
            # The interpreter's DLL, for the extension's targets.
            "PATH": f"{sys.base_prefix};{os.environ['PATH']}",
            "SENORITA_FUZZ_PYTHON": str(self.data / "python"),
        }
        command = [
            str(self.data / "bin" / f"{name}.exe"),
            f"-artifact_prefix={self.data / 'artifacts' / name}{os.sep}",
            *([f"-max_len={MAX_LEN[name]}"] if name in MAX_LEN else []),
            *OPTIONS,
            *options,
            str(self.data / "corpus" / name),
        ]
        process = subprocess.Popen(
            command,
            env=env,
            cwd=self.data,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            # The machine stays usable, and Ctrl+C reaches this process only.
            creationflags=subprocess.BELOW_NORMAL_PRIORITY_CLASS
            | subprocess.CREATE_NEW_PROCESS_GROUP,
        )
        return Turn(process, self.data / "logs" / f"{name}.log")

    def replay(self, jobs: int) -> None:
        """Run every target over its corpus once. What fails here fails at
        the start of every turn."""

        def replay(name: str) -> None:
            turn = self.start(name, "-runs=0")
            code = turn.process.wait()
            turn.reader.join()
            if code == 0:
                self.say(f"{name}: its corpus runs, coverage {turn.coverage}")
            else:
                self.say(f"{name}: ITS CORPUS FAILS (exit code {code}): {turn.message}")

        self.each(jobs, replay)

    def each(self, jobs: int, do: Callable[[str], None]) -> None:
        """Call `do` with every target, for `jobs` of them at once."""
        names = deque(self.progress)

        def work() -> None:
            while not self.stopping.is_set():
                try:
                    name = names.popleft()
                except IndexError:
                    return
                do(name)

        workers = [threading.Thread(target=work) for _ in range(jobs)]
        for worker in workers:
            worker.start()
        self.wait(workers)

    # -- the run

    def finished(self, progress: Progress) -> bool:
        return progress.cpu >= self.enough and progress.cpu - progress.grown >= self.quiet

    def turn(self, name: str) -> None:
        progress = self.progress[name]
        before = progress.cpu
        runs = progress.runs
        length = FIRST_TURN if before < FIRST_TURN else TURN
        turn = self.start(name)
        stopped = False
        while True:
            try:
                turn.process.wait(timeout=1)
            except subprocess.TimeoutExpired:
                pass
            else:
                break
            self.note(progress, turn, before, runs)
            if self.stopping.is_set() or progress.cpu - before >= length or self.finished(progress):
                turn.stop()
                stopped = True
                break
            if time.monotonic() - self.saved > 10:
                self.save()
        turn.reader.join()
        self.note(progress, turn, before, runs)
        for path in turn.written:
            what = Path(path).name
            message = turn.message if not what.startswith("slow-unit-") else "a slow input"
            if what not in (known[0] for known in progress.findings):
                progress.findings.append([what, message])
                self.say(f"{name}: FOUND {what}: {message}")
        if not stopped and not turn.written:
            code = turn.process.returncode
            self.say(f"{name}: ended by itself, exit code {code:#x}: {turn.message}")
        early = not stopped and progress.cpu - before < SHORT
        progress.short = progress.short + 1 if early else 0
        self.save()

    def note(self, progress: Progress, turn: Turn, before: float, runs: int) -> None:
        with self.lock:
            progress.cpu = before + turn.cpu()
            progress.runs = runs + turn.runs
            if turn.coverage > progress.coverage:
                progress.coverage = turn.coverage
                progress.grown = before + turn.grown

    def work(self) -> None:
        while not self.stopping.is_set():
            try:
                name = self.waiting.popleft()
            except IndexError:
                # Each target left has a worker already.
                return
            self.turn(name)
            progress = self.progress[name]
            if self.finished(progress):
                self.say(f"{name}: done, {summary(progress)}")
            elif progress.short >= MAX_SHORT:
                self.say(f"{name}: STOPPED, its findings end every turn: fix them first")
            elif not self.stopping.is_set():
                self.waiting.append(name)

    def fuzz(self, jobs: int) -> None:
        self.waiting.extend(
            name
            for name, progress in self.progress.items()
            if not self.finished(progress) and progress.short < MAX_SHORT
        )
        self.say(f"fuzzing {len(self.waiting)} targets, {jobs} at a time; Ctrl+C stops")
        workers = [threading.Thread(target=self.work) for _ in range(jobs)]
        for worker in workers:
            worker.start()
        self.wait(workers, report=True)
        self.save()

    def wait(self, workers: Iterable[threading.Thread], report: bool = False) -> None:
        """Print what the workers say until they end; Ctrl+C ends them."""
        reported = time.monotonic()
        while True:
            try:
                busy = any(worker.is_alive() for worker in workers)
                while not self.messages.empty():
                    print(self.messages.get(), flush=True)
                if not busy:
                    return
                if report and time.monotonic() - reported > 1800:
                    reported = time.monotonic()
                    print(self.table(), flush=True)
                time.sleep(0.5)
            except KeyboardInterrupt:
                print("stopping: the same command goes on from here", flush=True)
                self.stopping.set()

    def table(self) -> str:
        total = sum(min(p.cpu, self.enough) for p in self.progress.values())
        lines = [
            f"{time.strftime('%m-%d %H:%M')}  {total / 3600:.1f} of "
            f"{self.enough * len(self.progress) / 3600:.0f} CPU-hours"
        ]
        for name, progress in self.progress.items():
            state = "done" if self.finished(progress) else ""
            if progress.short >= MAX_SHORT:
                state = "STOPPED"
            lines.append(f"  {name:<13}{summary(progress)}  {state}".rstrip())
        return "\n".join(lines)


def summary(progress: Progress) -> str:
    return (
        f"{progress.cpu / 3600:5.2f} h, {progress.runs / 1e6:8.1f} M runs, "
        f"coverage {progress.coverage:5} (last grew {(progress.cpu - progress.grown) / 60:4.0f} "
        f"min ago), findings {len(progress.findings)}"
    )


def targets() -> list[str]:
    with (FUZZ / "Cargo.toml").open("rb") as file:
        return [target["name"] for target in tomllib.load(file)["bin"]]


def collect(run: Run, jobs: int) -> None:
    """Add to ``fuzz/corpus`` the inputs that reach code the committed ones do
    not. Those stay: they are seeds, and the inputs of old findings.

    Only code that was not reached counts (``-use_counters=0``), and not how often
    it runs: that would keep seven times as much for hardly any more coverage.
    """

    def merge(name: str) -> None:
        folder = FUZZ / "corpus" / name
        before = len(list(folder.iterdir()))
        turn = run.start(name, "-merge=1", "-use_counters=0", str(folder))
        code = turn.process.wait()
        turn.reader.join()
        sizes = [path.stat().st_size for path in folder.iterdir()]
        run.messages.put(
            f"{name}: {before} inputs, now {len(sizes)}, {sum(sizes) / 1024:.0f} KiB "
            f"(exit code {code})"
        )

    run.each(jobs, merge)


def main() -> None:
    names = targets()
    parser = argparse.ArgumentParser(description=(__doc__ or "").partition("\n")[0])
    parser.add_argument("--hours", type=float, default=8, help="processor time of each target")
    parser.add_argument("--quiet", type=float, default=60, help="minutes without new coverage")
    parser.add_argument("--jobs", type=int, default=4, help="targets at once")
    parser.add_argument(
        "--data", type=Path, default=Path(os.environ["LOCALAPPDATA"]) / "senorita-fuzz"
    )
    parser.add_argument("--again", nargs="+", choices=names, default=[], metavar="TARGET")
    parser.add_argument("--build", action="store_true", help="build again; keep the progress")
    parser.add_argument("--status", action="store_true")
    parser.add_argument("--collect", action="store_true")
    args = parser.parse_args()
    data = args.data.resolve()
    run = Run(data, args.hours, args.quiet)
    run.load()
    if args.status:
        print(run.table())
        return
    with (data / "run.lock").open("wb") as lock:
        try:
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            sys.exit(f"a run is already going on in {data}")
        if args.collect:
            collect(run, args.jobs)
            return
        for name in args.again:
            run.progress[name] = Progress()
        if args.again or args.build or not (data / "python").exists():
            run.build()
        run.save()
        kernel32.SetThreadExecutionState(STAY_AWAKE)
        run.seed()
        run.replay(args.jobs)
        if not run.stopping.is_set():
            run.fuzz(args.jobs)
        print(run.table())


if __name__ == "__main__":
    main()
