"""Version reporting, the version mismatch warning, and `acquirium doctor`
against servers that differ, lack diagnostics or are not there.

A small HTTP server stands in for Acquirium so a test controls the version
header and counts the requests the client makes.
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import socket
import threading
import warnings

import pytest
from typer.testing import CliRunner

from acquirium import diagnostics
from acquirium.operations import observe
from acquirium.Client.client import AcquiriumClient, VersionMismatchWarning
from acquirium.cli import app
from acquirium.internals.versions import VERSION_HEADER, acquirium_version


class Fake:
    """An HTTP server answering a few Acquirium routes with fixed documents."""

    def __init__(self, version, routes=None):
        self.version, self.requests = version, []
        self.routes = {"/health": {"status": "ok"}, **(routes or {})}
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                fake.requests.append(self.path)
                path = self.path.split("?")[0]
                body = fake.routes.get(path)
                self.send_response(200 if body is not None else 404)
                self.send_header("Content-Type", "application/json")
                if fake.version is not None:
                    self.send_header(VERSION_HEADER, fake.version)
                self.end_headers()
                self.wfile.write(json.dumps(body if body is not None else {"detail": "Not Found"}).encode())

            def log_message(self, *args):
                pass

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.port = self.http.server_address[1]

    def client(self):
        return AcquiriumClient(server_url="127.0.0.1", server_port=self.port)


@pytest.fixture
def fake(request):
    def start(version, routes=None):
        server = Fake(version, routes)
        request.addfinalizer(server.http.server_close)
        request.addfinalizer(server.http.shutdown)
        return server

    return start


def reports(document):
    """Exercise both exports, including fields outside the embedded Markdown."""
    return diagnostics.report(document), json.dumps(diagnostics.report_document(document))


def mismatches(caught):
    return [w for w in caught if issubclass(w.category, VersionMismatchWarning)]


def test_a_different_server_version_warns_once_per_client_session(fake):
    server = fake("0.0.1-other")
    client = server.client()
    with warnings.catch_warnings(record=True) as caught:
        for _ in range(3):
            client.health()
        # Connections a session opens share its check.
        client._new_connection().health()
    found = mismatches(caught)
    assert len(found) == 1
    message = str(found[0].message)
    assert acquirium_version() in message and "0.0.1-other" in message
    # The check reads the responses already made: no extra request.
    assert server.requests == ["/health"] * 4
    assert client.server_version == "0.0.1-other"

    # A fresh session warns again, once.
    with warnings.catch_warnings(record=True) as caught:
        fresh = server.client()
        fresh.health()
        fresh.health()
    assert len(mismatches(caught)) == 1


def test_matching_and_unreported_versions_do_not_warn(fake):
    same, absent = fake(acquirium_version()), fake(None)
    with warnings.catch_warnings(record=True) as caught:
        same.client().health()
        quiet = absent.client()
        quiet.health()
    assert mismatches(caught) == []
    # A server that does not say its version is unknown, not a match.
    assert quiet.server_version is None


def test_skipping_the_health_check_moves_the_check_to_the_first_request(fake):
    from acquirium import Acquirium

    server = fake("0.0.1-other", {"/startup": {"installed": True}})
    with warnings.catch_warnings(record=True) as caught:
        plant = Acquirium(server_url="127.0.0.1", server_port=server.port, health_timeout=None)
        assert server.requests == []
        assert mismatches(caught) == []
        plant.client.startup_status()
    assert len(mismatches(caught)) == 1
    assert server.requests == ["/startup"]


@pytest.fixture
def offline_port():
    # Keep the port reserved without listening so another test cannot claim it.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        yield str(sock.getsockname()[1])


def test_version_option_reads_local_metadata_without_a_server(offline_port):
    result = CliRunner().invoke(app, ["--version", "--help"], env={"ACQUIRIUM_SERVER_PORT": offline_port})
    assert result.exit_code == 0
    assert result.output.startswith(f"acquirium {acquirium_version()} (escapement-db ")
    assert "Python" in result.output


def test_doctor_reports_an_unreachable_server_and_exits_nonzero(offline_port):
    def doctor(*options):
        return CliRunner().invoke(app, ["doctor", "--server-url", "127.0.0.1", "--server-port", offline_port, *options])

    text = doctor()
    assert text.exit_code == 1
    assert "unreachable: could not connect" in text.output
    assert f"Acquirium              {acquirium_version()}" in text.output
    document = doctor("--json")
    assert document.exit_code == 1
    parsed = json.loads(document.output)
    assert parsed["server"]["reachable"] is False
    assert parsed["client"]["acquirium"] == acquirium_version()
    report = doctor("--report")
    assert report.exit_code == 0
    assert "could not be reached" in report.output and "### Reproduction steps" in report.output


def test_doctor_shows_unknown_for_a_server_without_diagnostics(fake):
    server = fake("0.0.1-other")
    with warnings.catch_warnings(record=True):
        document = diagnostics.collect(server.client())
    assert server.requests == ["/diagnostics"]
    found = document["server"]
    assert found["reachable"] and found["unavailable"] == "not reported by this server version"
    # The version still comes from the response header; nothing is inferred.
    assert found["versions"] == {"acquirium": "0.0.1-other", "escapement": None}
    assert found["storage"] == {"layout": None}
    lines = "\n".join(diagnostics.doctor(document))
    assert "Storage layout         not reported by this server" in lines
    assert "Escapement             unknown" in lines
    assert "differs from server Acquirium 0.0.1-other" in lines


def test_doctor_names_a_missing_target(fake):
    server = fake(acquirium_version(), {"/diagnostics": DIAGNOSTICS})
    client = server.client()
    transform = diagnostics.collect(client, transform="absent")
    assert server.requests == ["/diagnostics", "/transforms/absent?definition=False"]
    assert diagnostics.report_document(transform)["health"] == "incomplete"
    assert transform["target"] == {"kind": "transform", "name": "absent",
                                   "error": "no transform of this name is installed"}
    driver = diagnostics.collect(client, driver="absent")
    assert driver["target"]["error"] == "no driver of this name is running"
    assert "Not available          no driver of this name is running" in "\n".join(diagnostics.doctor(driver))
    result = CliRunner().invoke(app, ["doctor", "--transform", "a", "--driver", "b", "--server-port", str(server.port)])
    assert result.exit_code == 2 and "Name one target" in result.output


DIAGNOSTICS = {
    "versions": {"acquirium": acquirium_version(), "escapement": "9.9.9"},
    "environment": {"python": "3.12.0", "implementation": "CPython", "os": "Linux 6", "machine": "x86_64"},
    "storage": {"layout": 11},
    "resources": {"live_workers": {"value": 2, "default": True},
                  "build_workers": {"value": 2, "default": True},
                  "duckdb_memory_limit": {"value": "4GB", "default": False}},
}

SECRET = "postgresql://ops:hunter2@db.internal:5432/plant"


def test_a_report_keeps_credentials_connection_strings_and_readings_out(fake):
    sample = observe(dict(
        startup=lambda: dict(installed=True),
        actors=lambda: dict(running=[], stopped=["trainer"], failed=[]),
        transforms=lambda: [dict(name="clean", status="failed", instances=1, instance_statuses={"failed": 1},
            error=f"could not open {SECRET}: password=hunter2 rejected; reading 73.25 above 70.5\n"
                  "Traceback (most recent call last):\n  frame holding 99.125")],
        drivers=lambda: [dict(name="boiler", spec=f"drivers.py:Boiler?url={SECRET}",
                              status="failed (exit 17)", unit_warnings=1)],
        engine=lambda: dict(fault="disk offline", pending=0, evaluated=1, eligible=1),
    ))
    server = fake(acquirium_version(), {
        "/diagnostics": dict(DIAGNOSTICS, observation=sample),
        "/transforms/clean": {"ok": True, "transform": {
            "name": "clean", "status": "failed", "paused": None, "paused_upstream": [],
            "error": "token=abc123 value -4.5e3 at 2026-12-01T00:00:00Z", "warnings": [],
            "instances": [{"scope": "urn:tank:3", "status": "failed",
                           "inputs": {"reading": {"status": "bound", "matches": [{"stream": "urn:s:1"}]}},
                           "failure": {"reason": "failed", "frontier": None,
                                       "message": "Bearer eyJhbGciOi 12.5 degC"}}]}},
    })
    document = diagnostics.collect(server.client(), transform="clean")
    text, as_json = reports(document)
    assert json.loads(as_json)["markdown"] == text
    for output in ("\n".join(diagnostics.doctor(document)), text):
        for reason in ("disk offline", "failed (exit", "could not open", "keep a corrected unit"):
            assert output.count(reason) == 1
    for leaked in ("hunter2", "db.internal", "abc123", "eyJhbGciOi", "73.25", "70.5", "99.125", "-4.5e3",
                   "12.5", "Traceback", "drivers.py:Boiler"):
        assert leaked not in text, leaked
        assert leaked not in as_json, leaked
    # What a reader needs stays.
    for kept in ("| Storage layout | | 11 |", "`duckdb_memory_limit`: 4GB", "ERROR  transform clean",
                 "<connection string>", "password=<redacted>", "urn:tank:3", "2026-12-01T00:00:00Z",
                 "input reading: bound, 1 stream(s) matched", "stopped  trainer",
                 "stream(s) keep a corrected unit; collection continues", "### Expected behavior"):
        assert kept in text, kept
    # The CLI prints the same document; JSON parses on its own.
    result = CliRunner().invoke(app, ["doctor", "--report", "--json", "--transform", "clean",
                                      "--server-url", "127.0.0.1", "--server-port", str(server.port)])
    assert result.exit_code == 0
    parsed = json.loads(result.output)
    assert parsed["target"]["name"] == "clean" and "hunter2" not in result.output


@pytest.mark.parametrize("text, expected", [
    ("mqtt://user:pw@broker:1883/topic down", "<connection string> down"),
    ("https://user:pw@example.com/x failed", "https://<credentials>@example.com/x failed"),
    ("api_key='k-1' user=ops", "api_key=<redacted> user=<redacted>"),
    ("probe_2 read 41 at urn:tank:3", "probe_2 read <n> at urn:tank:3"),
    ('client_secret="not public"', "client_secret=<redacted>"),
    ("APP_CLIENT_SECRET=private", "APP_CLIENT_SECRET=<redacted>"),
    ("clientSecret: private", "clientSecret=<redacted>"),
    ("first line\nsecond 42", "first line"),
])
def test_scrub(text, expected):
    assert diagnostics.scrub(text) == expected


def test_a_running_server_reports_its_versions_layout_and_resources(ac):
    from acquirium.internals.versions import package_version

    client = ac.client
    response = client._http.get(f"{client.base_url}/health", timeout=10)
    assert response.headers[VERSION_HEADER] == acquirium_version()
    document = diagnostics.collect(client)
    server = document["server"]
    assert server["versions"] == {"acquirium": acquirium_version(),
                                  "escapement": package_version("escapement-db")}
    # The engine's own record of the store it opened.
    assert server["storage"]["layout"] == client._http.get(
        f"{client.base_url}/diagnostics", timeout=10).json()["storage"]["layout"]
    assert isinstance(server["storage"]["layout"], int)
    assert server["resources"]["live_workers"]["value"] > 0
    assert {"evaluation_row_budget", "epoch_requests"}.isdisjoint(server["resources"])
    assert server["startup"]["installed"] is True
    assert isinstance(server["transforms"], list) and isinstance(server["drivers"], list)
    result = CliRunner().invoke(app, ["doctor", "--json", "--server-url", client.base_url])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["server"]["storage"] == server["storage"]


def test_memory_scopes_stay_separate(monkeypatch):
    import psutil
    from acquirium.Server.app import _descendant_memory, _server_memory
    from acquirium.diagnostics import _memory_lines

    server = _server_memory()
    assert server["rss_bytes"] > 0
    monkeypatch.setattr(psutil.Process, "children", lambda self, recursive: [self])
    memory = {"server": server, "descendants": _descendant_memory()}
    assert json.loads(json.dumps(memory))["descendants"][0]["rss_bytes"] > 0
    lines = list(_memory_lines(memory))
    assert "peak" in lines[0] and "current" in lines[0]
    assert "shared" in lines[1] and "peak" not in lines[2]


def test_doctor_reads_one_sample_and_only_the_requested_target(fake):
    sample = observe(dict(
        engine=lambda: dict(pending=3, evaluated=4, eligible=5),
        startup=lambda: dict(installed=True, resolved=True, error="old failure"),
        actors=lambda: dict(running=["reader"], stopped=["pump"], failed=["pump"],
                            failures={"pump": "failed to start: bad configuration"}),
        memory=lambda: dict(server=dict(pid=7, rss_bytes=45, peak_rss_bytes=90), descendants=[]),
        transforms=list, drivers=list, uptime=lambda: 3,
    ))
    sample["observed_at"] = "2026-12-01T00:00:00Z"
    server = fake(acquirium_version(), {
        "/diagnostics": dict(DIAGNOSTICS, observation=sample),
        "/transforms/clean": {"transform": dict(status="failed", instances=[],
            error="open /private/config.py on http://example.org:8765 token=private_key")},
    })
    client = server.client()
    general = diagnostics.collect(client)
    assert server.requests == ["/diagnostics"]
    facts = general["server"]
    assert facts["engine"]["pending"] == 3
    assert facts["observed_at"] == sample["observed_at"] != general["generated_at"]
    assert [(issue["code"], issue["name"]) for issue in facts["issues"]] == [("setup", "pump")]
    for output in ("\n".join(diagnostics.doctor(general)), *reports(general)):
        assert "actor pump" in output and "failed to start: bad configuration" in output
        assert "Health: ok" not in output
    assert diagnostics.report_document(general)["health"] == "errors"
    server.requests.clear()
    sample["actors"]["failed"] = [None]
    target = diagnostics.collect(client, transform="clean")
    assert server.requests == ["/diagnostics", "/transforms/clean?definition=False"]
    assert "actors" in target["server"]["unavailable"]
    assert diagnostics.report_document(target)["health"] == "incomplete"
    assert "3 request(s) pending" in "\n".join(diagnostics.doctor(target))
    for output in reports(target):
        assert "clean" in output
        assert all(secret not in output for secret in ("config.py", "example.org", "private_key"))


def test_report_scrubs_quoted_credentials_and_unavailable_components_in_both_formats():
    reason = 'reading 123.45 failed\nsecond line with private data'
    document = {
        "generated_at": "now",
        "client": dict.fromkeys(("acquirium", "escapement", "python", "implementation", "os", "machine"), "test"),
        "server": {"reachable": True, "startup": None,
                   "issues": [{"severity": "error", "component": "actor", "name": "meter",
                               "message": "failed to start client_secret=private_value reading 123.45"}],
                   "drivers": None, "transforms": None,
                   "unavailable": {"drivers": reason, "transforms": reason, "startup": reason}},
        "target": {"kind": "driver", "name": "demo", "error": (
            r"""{"client_secret": "private value", "token": "private token", "api_key": "escaped \"private value"} """
            """{'password': 'private password'} access_token=private_token"""
        )},
    }
    for report in reports(document):
        assert "private" not in report
        assert "123.45" not in report and "second line" not in report
        assert "drivers: reading <n> failed" in report
        assert "token=<redacted>" in report and "password=<redacted>" in report
        assert "actor meter" in report and "client_secret=<redacted>" in report
