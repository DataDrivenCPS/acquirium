"""Measure summary and detail costs on idle and busy deployments."""
import json
import time

import psutil

from acquirium.Server.app import operational_status
from acquirium.Server.observations import records
from acquirium.views import summary_table


def measure(manager, outputs):
    """Measure JSON boundaries separately. Each sample models one request."""
    _application(manager)
    transforms = manager.transforms
    samples = []
    process = psutil.Process()

    def sample(name, read, render=lambda data: None):
        start = time.perf_counter()
        result = read()
        end = time.perf_counter()
        wire = json.dumps(result, separators=(",", ":"), default=str).encode()
        encoded = time.perf_counter()
        render(json.loads(wire))
        done = time.perf_counter()
        samples.append(dict(operation=name, server_s=end-start, encode_s=encoded-end,
                            bytes=len(wire), client_s=done-encoded, rss_bytes=process.memory_info().rss))
        return result

    engine = manager.core.engine
    for _ in range(3):
        summary = sample("list", transforms.list, summary_table)
        assert summary[0]["instances"] == len(outputs)
        status = sample("status", operational_status)
        assert not status["unavailable"], status["unavailable"]
    sample("all_scopes", lambda: transforms.inspect("average"))
    assert not sample("failed", lambda: transforms.inspect("average", status="failed", definition=False))["instances"]
    sample("scope", lambda: transforms.inspect("average", scope="urn:s:1", definition=False))
    sample("activity", lambda: records(engine, "average", "activity", None, 32, None))
    sample("history", lambda: records(engine, "average", "history", None, 32, None))
    sample("freshness", lambda: manager.timeseries_info_batch(outputs))
    return samples


def active(manager, outputs, *, concurrent=False):
    """Create real maintenance records in a fresh recovery fixture.

    Separate the cost of the engine query, the server list and an HTTP
    status check. Uvicorn shares this process so CPU and RSS include the
    client and any concurrent engine work, excluding worker subprocesses.
    """
    import socket
    import threading
    from uuid import uuid4

    import pyarrow as pa
    import requests
    import uvicorn

    from acquirium.operations import Status, render

    engine = manager.core.engine
    process = psutil.Process()
    keys = list(manager.transforms.state["instances"])
    assert len(keys) == len(outputs)
    samples = []

    def sample(label):
        """Observe four consecutive frames. Counts can advance after resume."""
        for _ in range(4):
            start = time.perf_counter()
            cpu = time.process_time()
            behind = len(engine.snapshot().behind())
            listed = time.perf_counter()
            summary, = manager.transforms.list()
            sent = time.perf_counter()
            response = client.get(url + "/status", timeout=60)
            response.raise_for_status()
            received = time.perf_counter()
            body = Status(response.json())
            assert not body.unavailable, body.unavailable
            render(body)
            samples.append(dict(label=label, n=behind, counts=summary["instance_statuses"],
                                behind=listed-start, listing=sent-listed, http=received-sent,
                                decode_render=time.perf_counter()-received, size=len(response.content),
                                rss=process.memory_info().rss, cpu=time.process_time()-cpu))

    with socket.socket() as sock, requests.Session() as client:
        sock.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{sock.getsockname()[1]}"
        server = uvicorn.Server(uvicorn.Config(_application(manager), lifespan="off", log_level="error"))
        thread = threading.Thread(target=server.run, kwargs=dict(sockets=[sock]))
        thread.start()
        try:
            while not server.started:
                if not thread.is_alive():
                    raise RuntimeError("loopback server did not start")
                time.sleep(.01)
            if concurrent:
                return _concurrent(manager, keys, client, url)
            sample("idle")
            engine.snapshot(after=engine.pause(str(uuid4()), "average"))
            split = len(keys) // 10
            for phase, part in (("partial", keys[:split]), ("broad", keys[split:])):
                for offset in range(0, len(part), 3000):
                    names = [key for _, key in part[offset:offset+3000]]
                    table = pa.table({"stream": names, "time": pa.array([1000]*len(names), pa.timestamp("ns", "UTC")),
                                      "number": [12.]*len(names), "text": pa.nulls(len(names), pa.string())})
                    engine.snapshot(after=engine.write("test", str(uuid4()), table), timeout=120)
                assert len(engine.snapshot().behind()) == (split if phase == "partial" else len(keys))
                sample(phase)
            engine.snapshot(after=engine.resume(str(uuid4()), "average"), timeout=60)
            sample("resume")
            manager.core.wait_for(engine.status()["accepted"], built=True, timeout=900)
        finally:
            client.close()
            server.should_exit = True
            thread.join()
    return samples


def _application(manager):
    """Bind the disposable manager to the process-local benchmark application."""
    from acquirium.Server.actors import ActorSupervisor
    from acquirium.Server.children import ChildSupervisor
    from acquirium.Server.app import app

    app.state.manager = manager
    app.state.drivers = ChildSupervisor("localhost", 8000)
    app.state.actors = ActorSupervisor(manager.core, app.state.drivers, directory=manager.data_dir)
    app.state.started = time.monotonic()
    app.state.startup = {"installed": True}
    return app


def _concurrent(manager, keys, client, url):
    """Keep one scope current while the others build, then repeat with a viewer."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from uuid import uuid4

    import pyarrow as pa

    from acquirium.operations import Status, render
    from tests.epoch_helpers import value

    engine = manager.core.engine
    process = psutil.Process()
    output = manager.transforms.state["instances"][keys[0]]["outputs"]["mean"]

    def submit(part, stamp):
        """Use the same Arrow admission path as the initial wide load."""
        names = [key for _, key in part]
        table = pa.table({"stream": names, "time": pa.array([stamp]*len(names), pa.timestamp("ns", "UTC")),
                          "number": [float(stamp)]*len(names), "text": pa.nulls(len(names), pa.string())})
        return engine.write("test", str(uuid4()), table)

    def live(stop, stamp):
        """Verify derived visibility separately from engine admission."""
        writes = []
        while True:
            stamp += 1000
            start = time.monotonic()
            receipt = submit(keys[:1], stamp)
            ack = time.monotonic()
            snap = manager.core.wait(receipt, timeout=120)
            assert value(snap, output, stamp) == stamp
            del snap
            writes.append([ack-start, time.monotonic()-start])
            if stop.wait(.2):
                return writes

    def watch(stop):
        """Use one serial HTTP request per frame with a delay after rendering."""
        frames = []
        while True:
            start = time.monotonic()
            response = client.get(url + "/status", timeout=60)
            response.raise_for_status()
            received = time.monotonic()
            report = Status(response.json())
            assert not report.unavailable
            render(report)
            frames.append([received-start, time.monotonic()-received, len(response.content),
                           report.transforms[0]["instance_statuses"], process.memory_info().rss])
            if stop.wait(.5):
                return frames

    results = []
    for phase in range(2):
        engine.snapshot(after=engine.pause(str(uuid4()), "average"), timeout=120)
        for offset in range(1, len(keys), 3000):
            engine.snapshot(after=submit(keys[offset:offset+3000], 1000*(phase+1)), timeout=120)
        assert len(engine.snapshot().behind()) == len(keys)-1
        stop = Event()
        with ThreadPoolExecutor(2) as pool:
            resume = engine.resume(str(uuid4()), "average")
            engine.snapshot(after=resume, timeout=120)
            start = time.monotonic()
            cpu = time.process_time()
            writer = pool.submit(live, stop, (phase+1)*1000000000)
            if phase:
                viewer = pool.submit(watch, stop)
            try:
                engine.snapshot(after=resume, built=True, timeout=900)
                elapsed = time.monotonic()-start
            finally:
                stop.set()
            result = dict(phase=phase, seconds=elapsed, writes=writer.result(),
                          frames=viewer.result() if phase else [], cpu=time.process_time()-cpu,
                          rss=process.memory_info().rss)
            assert not engine.snapshot().behind()
            results.append(result)
    return results
