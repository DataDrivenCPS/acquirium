"""Measure observation overhead beside historical repair and live ingestion."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from statistics import median
from threading import Event
from time import monotonic
import argparse
import gc
import json
import os
import socket
import subprocess
import sys
import time

import psutil
import pyarrow as pa
import requests

from acquirium.Client.client import AcquiriumClient
from acquirium.Client.observations import Deployment
from acquirium.Client.streams import freshness
from acquirium.internals.models import MAX_REQUEST_ROWS
from acquirium.operations import Status, render, status
from acquirium.transforms import output_reference


@contextmanager
def server(directory, workers, memory_limit):
    """Start a foreground server in a fresh directory with no inherited storage."""
    directory.mkdir()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    config = directory / "acquirium.toml"
    config.write_text(f"""[server]
host = "127.0.0.1"
port = {port}
exact_only = true
data_dir = "data"
live_workers = {workers}
build_workers = {workers}
duckdb_memory_limit = {json.dumps(memory_limit)}
""")
    client = AcquiriumClient(server_port=port)
    env = {k: v for k, v in os.environ.items() if not k.startswith("ACQUIRIUM_")}
    with (directory / "server.log").open("w") as log, subprocess.Popen(
        [str(Path(sys.executable).with_name("acquirium")), "server", "-c", str(config)],
        stdout=log, stderr=log, env=env,
    ) as process:
        try:
            until = time.monotonic() + 180
            while process.poll() is None and time.monotonic() < until:
                try:
                    ready = client.startup_status()["installed"]
                except requests.ConnectionError:
                    ready = False
                if ready:
                    yield client, psutil.Process(process.pid)
                    return
                time.sleep(.2)
            raise RuntimeError(f"Startup failed, see {log.name}")
        finally:
            client._http.close()
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=60)


def seed(client, source, streams, rows):
    """Generate the same ramp in bounded Arrow requests for any archive depth."""
    client.register_streams([dict(source_id=source, stream_name=str(i), value_kind="numeric")
                             for i in range(streams)])
    for i in range(streams):
        for lo in range(0, rows, MAX_REQUEST_ROWS):
            values = range(lo, min(rows, lo + MAX_REQUEST_ROWS))
            times = range(lo * 10_000_000, values.stop * 10_000_000, 10_000_000) if source == "work" else values
            table = pa.table({"ts": pa.array(times, pa.timestamp("ns", "UTC")),
                              "stream_name": pa.repeat(str(i), len(values)),
                              "value": pa.array(values, pa.float64())})
            client.insert_timeseries_arrow(source, table)


def check_means(target, rows):
    """Check every recomputed bucket, including a partial final second."""
    seen = 0
    for batch in target.timeseries_batches(output_reference("average", "average", "mean")):
        for stamp, value in zip(batch["ts"].dt.epoch("ns"), batch["value"]):
            assert stamp == seen * 1_000_000_000
            lo = seen * 100
            assert value == (lo + min(rows, lo + 100) - 1) / 2
            seen += 1
    assert seen == (rows + 99) // 100


def watch(target, stop):
    """Use an independent session, just as a second viewer would."""
    client = target._new_connection()
    samples = []
    try:
        while True:
            start = monotonic()
            response = client._http.get(client.base_url + "/status", timeout=30)
            response.raise_for_status()
            received = monotonic()
            body = Status(response.json())
            assert not body.unavailable
            render(body)
            samples.append((received-start, monotonic()-received, len(response.content)))
            if stop.wait(.1):
                return samples
    finally:
        client._http.close()


def write(target, stop, phase):
    """Check an independent derived value after every live receipt."""
    client = target._new_connection()
    samples = []
    try:
        while True:
            key = phase * 1000000 + len(samples)
            start = monotonic()
            receipt, = client.insert_timeseries(source_id="live", stream_name="0",
                                                 rows=[(key * 1000, float(key))], wait=0)["receipts"]
            ack = monotonic()
            client.wait(receipt)
            frame = client.timeseries_df(output_reference("live", "live", "copy"), order="desc", limit=1)
            assert frame["value"][0] == key
            samples.append((ack-start, monotonic()-start))
            if stop.wait(.1):
                return samples
    finally:
        client._http.close()


def distribution(values):
    """Report counts and tails even for short phases."""
    return dict(n=len(values), median=median(values), maximum=max(values))


def resources(process):
    """Server CPU excludes workers. Sample the client after collecting cycles."""
    gc.collect()
    client = psutil.Process()
    times = process.cpu_times()
    return dict(cpu=times.user+times.system, rss=process.memory_info().rss,
                threads=process.num_threads(), fds=process.num_fds(),
                client_rss=client.memory_info().rss, client_objects=len(gc.get_objects()),
                client_arrow=pa.total_allocated_bytes(), client_threads=client.num_threads(),
                client_fds=client.num_fds())


def experiment(target, process, deployment, rows, cycles):
    """Alternate monitoring order to make warm-up visible."""
    for phase, monitor in enumerate((False, True, True, False)):
        stop = Event()
        before = resources(process)
        with ThreadPoolExecutor(2) as pool:
            writer = pool.submit(write, target, stop, phase)
            if monitor:
                viewer = pool.submit(watch, target, stop)
            start = monotonic()
            try:
                outcome = target.recompute("average").wait(timeout=600)
                elapsed = monotonic() - start
            finally:
                stop.set()
            ack, fresh = zip(*writer.result())
            report = dict(phase=phase, rows=rows, seconds=elapsed, before=before, after=resources(process),
                          ack=distribution(ack), fresh=distribution(fresh), outcome=dict(outcome))
            if monitor:
                http, decode, size = zip(*viewer.result())
                report.update(http=distribution(http), decode_render=distribution(decode), bytes=distribution(size))
        check_means(target, rows)
        print(json.dumps(report), flush=True)

    handle = deployment.transforms["average"]
    instance = handle.instance("average")
    output = instance.outputs["mean"]
    streams = [output, deployment.transforms["live"].instance("live").outputs["copy"]]
    calls = dict(list=target.list_transforms, detail=handle.instances, failed=lambda: handle.instances(status="failed"),
                 scope=instance.status, deployment=deployment.status, history=handle.history,
                 activity=handle.activity, versions=lambda: output.history(start=0, end=10000000000),
                 freshness=lambda: freshness(target, streams, "raw"), status=lambda: status(target))
    costs = {name: [] for name in calls}
    requests = []
    target._http.hooks["response"].append(lambda response, **kw: requests.append(response.status_code))
    for step in range(cycles + 1):
        for name, call in calls.items():
            start = monotonic()
            call()
            costs[name].append(monotonic()-start)
        if step % 5 == 0 or step == cycles:
            print(json.dumps(dict(cycle=step, requests=len(requests), **resources(process))), flush=True)
    assert all(code == 200 for code in requests)
    print(json.dumps(dict(costs={name: distribution(values) for name, values in costs.items()})))


def main():
    """Require a fresh directory so no existing data can enter the experiment."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--rows", type=int, default=500001)
    parser.add_argument("--cycles", type=int, default=40)
    args = parser.parse_args()
    root = args.directory.resolve()
    with server(root, 1, "2GB") as (target, process):
        seed(target, "work", 1, args.rows)
        target.register_streams([dict(source_id="live", stream_name="0", value_kind="numeric")])
        module = root / "definitions.py"
        module.write_text(Path(__file__).with_name("history_transform.py").read_text() + """

class Live(aq.Transform):
    inputs = ("reading",)
    outputs = {"copy": aq.Output()}
    window = aq.Pointwise()

    def calculate(self, inputs, context):
        return {"copy": inputs["reading"]["value"].first()}

live = Live(name="live", inputs={"reading": aq.Stream.from_source("live", "0")})
""")
        with (root / "acquirium.toml").open("a") as config:
            for name in ("average", "live"):
                print(f'[[transforms]]\nspec = "{module}:{name}"', file=config)
        deployment = Deployment(target, target.reload())
        assert deployment.wait(timeout=600, interval=.2)["state"] == "caught_up"
        check_means(target, args.rows)
        experiment(target, process, deployment, args.rows, args.cycles)


if __name__ == "__main__":
    main()
