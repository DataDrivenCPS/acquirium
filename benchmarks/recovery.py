"""Measure a wide deployment using the directory-store rehearsal fixtures."""
import argparse
from collections import Counter
from contextlib import closing, contextmanager
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import subprocess
import time
from unittest.mock import patch

import psutil
import pyarrow as pa

from acquirium import transforms
from acquirium.Server.manager import Manager
from acquirium.Storage import graph_store
from acquirium.transforms import Selection, Transforms, Output
from tests import transform_calculations
from tests.transform_helpers import captured, declare


def environment(args):
    """Identify the checkout, interpreter and settings behind each sample."""
    return dict(revision=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
                versions={p: version(p) for p in ("acquirium", "escapement-db", "pyoxigraph", "polars")},
                python=platform.python_version(), machine=platform.platform(), cpus=os.cpu_count(),
                ram_bytes=psutil.virtual_memory().total, parameters=vars(args), seed=0)


def main():
    """Seed once and measure subsequent recoveries in independent processes."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--streams", type=int, default=1000)
    parser.add_argument("--populated", action="store_true", help="seed two samples per stream before preview")
    parser.add_argument("--inspect", action="store_true", help="also time status, history and freshness")
    parser.add_argument("--active", action="store_true", help="measure live status during a wide build")
    parser.add_argument("--concurrent", action="store_true", help="compare builds with and without status polling")
    args = parser.parse_args()
    if args.concurrent and not args.active:
        parser.error("--concurrent requires --active")
    if args.active and (args.populated or args.inspect or args.directory.exists() or args.streams < 10):
        parser.error("--active requires a new directory, at least 10 streams and no --populated or --inspect")
    graph_store.BUNDLED_FILES = ()
    elapsed, calls = Counter(), Counter()
    samples = {}

    @contextmanager
    def phase(name):
        start = time.perf_counter()
        yield
        elapsed[name] += time.perf_counter() - start
        calls[name] += 1
        samples[name] = psutil.Process().memory_info().rss

    def measure(owner, name):
        """Report inclusive time and call counts in this single-use process."""
        original = getattr(owner, name)

        def timed(*a, **kw):
            with phase(name):
                return original(*a, **kw)
        setattr(owner, name, timed)

    for name in ("_compile", "_bindings", "_adopt", "_candidate", "recover"):
        measure(Transforms, name)
    measure(Manager, "_sync_stream_refs_from_graph")
    measure(transforms, "output_graph")
    measure(graph_store.OxigraphGraphStore, "project_transform_sources")
    values = " ".join(f"<urn:s:{i}>" for i in range(args.streams))
    selection = Selection("SELECT ?scope ?stream WHERE { VALUES ?scope { " + values +
                          " } BIND(?scope AS ?stream) }", scope="scope")
    declaration = declare("average", {"x": selection}, {"mean": Output()},
                          captured(transform_calculations.__file__, "Mean"), scope=selection)
    with patch.object(Manager, "_build_embedding_indexes", lambda self: None):
        with phase("open"):
            manager = Manager(data_dir=args.directory, exact_only=True)
        with closing(manager):
            with phase("plan"):
                before = manager.core.engine.snapshot().plan()
            if args.populated and not before["templates"]:
                with phase("seed"):
                    for lo in range(0, args.streams, 5000):
                        names = [f"urn:s:{i}" for i in range(lo, min(lo + 5000, args.streams))]
                        rows = pa.table({"stream": names * 2,
                                         "time": pa.array([1000] * len(names) + [2000] * len(names),
                                                          pa.timestamp("ns", "UTC")),
                                         "number": [1000.] * len(names) + [2000.] * len(names),
                                         "text": pa.nulls(2 * len(names), pa.string())})
                        manager.core.wait(manager.core.engine.write("bench", str(lo), rows))
            with phase("restart"):
                manager.recover_transforms()
                manager._current_refs()
            with phase("preview"):
                manager.transforms.preview([declaration])
            with phase("reconcile"):
                result = manager.apply_transforms([declaration])
                if "receipt" in result:
                    manager.core.wait_for(result["receipt"]["sequence"], built=True, timeout=7200)
                    manager.transforms.refresh()
            snapshot = manager.core.engine.snapshot()
            after = snapshot.plan()
            if args.populated:
                with phase("verify"):
                    outputs = [row["outputs"]["mean"] for row in after["instances"]]
                    failures = manager.core.failures(snapshot, outputs)
                    assert not failures, failures[:1]
                    seen = Counter()
                    with pa.RecordBatchReader.from_stream(snapshot.read(outputs)) as reader:
                        for batch in reader:
                            assert batch["number"].to_pylist() == batch["time"].cast(pa.int64()).to_pylist()
                            seen.update(batch["stream"].to_pylist())
                    assert seen == Counter({k: 2 for k in outputs})
            assert len(after["instances"]) == args.streams
            if before["templates"]:
                assert before == after
            observations = []
            if args.active:
                from benchmarks.inspection import active
                observations = active(manager, [row["outputs"]["mean"] for row in after["instances"]],
                                      concurrent=args.concurrent)
            if args.inspect:
                from benchmarks.inspection import measure
                observations = measure(manager, [row["outputs"]["mean"] for row in after["instances"]])
            import resource
            peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            if platform.system() != "Darwin":
                peak *= 1024
            print(json.dumps(dict(**environment(args), seconds=elapsed, calls=calls, observations=observations,
                                  rss_bytes=samples, peak_rss_bytes=peak,
                                  restart=bool(before["templates"]), correct=True), default=str))


if __name__ == "__main__":
    main()
