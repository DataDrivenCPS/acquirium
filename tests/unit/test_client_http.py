"""AcquiriumClient against a local server started with aq.init().

Calls that must not reach a server use a client pointed at a port nobody
listens on, so any request fails the test.
"""
import socket
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from uuid import uuid4

import pytest
import requests
from rdflib import Dataset, Graph
from requests import HTTPError

from acquirium import Acquirium
from acquirium.Client.client import AcquiriumClient
from acquirium.internals.models import compute_stream_uri


@pytest.fixture
def client(ac):
    return ac.client


@pytest.fixture
def offline():
    """A client whose server is not there."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return AcquiriumClient(server_url="127.0.0.1", server_port=port)


@pytest.fixture
def ns():
    """A namespace no other test writes to."""
    return f"urn:client-test:{uuid4().hex}/"


def _objects(client, subject, predicate):
    query = f"SELECT ?o WHERE {{ <{subject}> <{predicate}> ?o }}"
    return [row[0] for row in client.sparql_query(query, wait_for_fresh=True)["rows"]]


# ── Without a server ───────────────────────────────────────


class TestClientInit:
    def test_http_url(self):
        c = AcquiriumClient(server_url="localhost", server_port=8000, use_ssl=False)
        assert c.base_url == "http://localhost:8000"
        assert c.address == "http://localhost:8000"

    def test_https_url(self):
        assert AcquiriumClient(server_url="example.com", server_port=443, use_ssl=True).base_url == "https://example.com:443"

    def test_custom_port(self):
        assert AcquiriumClient(server_url="myhost", server_port=9999).base_url == "http://myhost:9999"

    def test_full_address_keeps_its_path(self):
        c = AcquiriumClient(server_url="https://example.com/api/", server_port=8000)
        assert c.base_url == "https://example.com/api"

    def test_full_address_keeps_its_port(self):
        assert AcquiriumClient(server_url="http://127.0.0.1:9000").base_url == "http://127.0.0.1:9000"

    @pytest.mark.parametrize("address", [
        "ftp://example.com", "https://user:pw@example.com", "https://example.com/api?x=1",
    ])
    def test_full_address_rejects_what_it_cannot_use(self, address):
        with pytest.raises(ValueError, match="server_url"):
            AcquiriumClient(server_url=address)

    def test_no_token_sends_no_authorization(self):
        assert "Authorization" not in AcquiriumClient()._http.headers

    def test_token_is_sent_as_bearer(self):
        c = AcquiriumClient(server_url="https://example.com/api", token="s3cret")
        assert c._http.headers["Authorization"] == "Bearer s3cret"

    def test_token_reaches_the_request(self):
        c = AcquiriumClient(server_url="https://example.com/api", token="s3cret")
        with patch.object(requests.Session, "send") as send:
            send.return_value.status_code = 200
            c.health()
        sent = send.call_args.args[0]
        assert sent.url == "https://example.com/api/health"
        assert sent.headers["Authorization"] == "Bearer s3cret"

    def test_token_over_plain_http_warns(self):
        with pytest.warns(UserWarning, match="unencrypted"):
            AcquiriumClient(server_url="example.com", server_port=80, token="s3cret")

    def test_token_over_plain_http_to_loopback_is_quiet(self):
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            AcquiriumClient(token="s3cret")

    def test_acquirium_passes_the_token_on(self):
        aq = Acquirium(server_url="https://example.com/api", token="s3cret", health_timeout=None)
        assert aq.address == "https://example.com/api"
        assert aq.client._http.headers["Authorization"] == "Bearer s3cret"


def test_missing_graph_file_raises(offline):
    with pytest.raises(FileNotFoundError):
        offline.insert_graph_file("no/such/file.ttl", source_id="plant")


def test_insert_graph_file_unknown_suffix_requires_format(offline, tmp_path):
    path = tmp_path / "model.unknown"
    path.write_text("@prefix ex: <urn:ex#> .")
    with pytest.raises(ValueError, match="cannot infer RDF format"):
        offline.insert_graph_file(path, source_id="s")


def test_insert_graph_rejects_path_objects(offline, tmp_path):
    path = tmp_path / "model.ttl"
    path.write_text("@prefix ex: <urn:ex#> .")
    with pytest.raises(TypeError, match="insert_graph_file"):
        offline.insert_graph(path, source_id="s")


def test_unreachable_server_errors_propagate(offline):
    with pytest.raises(requests.ConnectionError):
        offline.sparql_query("SELECT * WHERE { ?s ?p ?o }")


class TestConstructorHealthGate:
    def test_healthy_server_constructs_immediately(self, client):
        host, port = client.base_url.removeprefix("http://").split(":")
        aq = Acquirium(server_url=host, server_port=int(port))
        assert aq.address == client.base_url

    def test_unreachable_server_raises_connectionerror(self, offline):
        port = int(offline.base_url.rsplit(":", 1)[1])
        with pytest.raises(ConnectionError, match=r"did not answer /health.*Is the server"):
            Acquirium(server_url="127.0.0.1", server_port=port, health_timeout=0.3)

    def test_health_timeout_none_skips_check(self, offline):
        port = int(offline.base_url.rsplit(":", 1)[1])
        assert Acquirium(server_url="127.0.0.1", server_port=port, health_timeout=None).address == offline.base_url


class TestResolveWithoutServer:
    def test_uri_passthrough_skips_server(self, offline):
        assert offline.resolve("urn:a", "class") == "urn:a"
        assert offline.resolve("urn:a", top_k=3)[0]["match_stage"] == "passthrough"

    def test_pinned_and_empty_fields_never_reach_the_server(self, offline):
        assert offline.resolve({"pinned": ("urn:x", "unit"), "empty": (None, "unit")}) == {"pinned": "urn:x", "empty": None}


# ── Experiments ────────────────────────────────────────────


def test_experiment_http_wrappers_reuse_session_and_report_server_detail(monkeypatch):
    from unittest.mock import Mock

    client = AcquiriumClient()
    monkeypatch.setattr(client._http, "post", Mock(side_effect=[
        _response(200, b'[{"sequence": 1}]'),
        _response(200, b'[{"value": 12.5}]'),
        _response(400, b'{"detail": "variable belongs to a different study"}'),
    ]))
    with patch("requests.post", side_effect=AssertionError("use the client session")), \
            patch("requests.get", side_effect=AssertionError("use the client session")):
        entries = [dict(form="value", variable_id="urn:var", value=12.5)]
        assert client.record_experiment_batch("run", entries) == [{"sequence": 1}]
        assert client.list_experiment_observations("study") == [{"value": 12.5}]
        with pytest.raises(HTTPError, match="variable belongs to a different study"):
            client.attach_experiment_bytes("run", "urn:foreign", b"file", filename="file.txt")

    assert client._http.post.call_count == 3
    selection = client._http.post.call_args_list[1]
    assert selection.args[0].endswith("/observations/query")
    assert selection.kwargs["json"] == {}


# ── Graph ──────────────────────────────────────────────────


class TestInsertGraph:
    def test_text_content_defaults_to_turtle(self, client, ns):
        # Regression: multiline text without prefix markers raised NameError.
        client.insert_graph(f"PREFIX ex: <{ns}>\nex:s ex:p ex:o .", replace=False, source_id="plant")
        assert _objects(client, f"{ns}s", f"{ns}p") == [f"{ns}o"]

    def test_source_id_owns_what_replace_replaces(self, client, ns):
        client.insert_graph(f"<{ns}a> <{ns}p> <{ns}one> .", source_id="driver/a")
        client.insert_graph(f"<{ns}b> <{ns}p> <{ns}one> .", source_id="driver/b")
        client.insert_graph(f"<{ns}a> <{ns}p> <{ns}two> .", replace=True, source_id="driver/a")
        assert _objects(client, f"{ns}a", f"{ns}p") == [f"{ns}two"]
        assert _objects(client, f"{ns}b", f"{ns}p") == [f"{ns}one"]

    @pytest.mark.parametrize("suffix,format", [
        (".ttl", "turtle"), (".n3", "n3"), (".xml", "xml"), (".rdf", "xml"), (".trix", "trix")])
    def test_insert_graph_infers_format_from_a_path(self, client, ns, tmp_path, suffix, format):
        path = tmp_path / f"model{suffix}"
        # TriX serializes named graphs, so rdflib needs a dataset for it.
        graph = Dataset() if format == "trix" else Graph()
        path.write_text(graph.parse(data=f"<{ns}a> <{ns}p> <{ns}b> .", format="turtle").serialize(format=format))
        client.insert_graph_file(path, source_id="s")
        assert _objects(client, f"{ns}a", f"{ns}p") == [f"{ns}b"]

    def test_insert_graph_explicit_format_is_not_overridden(self, client, ns, tmp_path):
        path = tmp_path / "model.xml"
        path.write_text(f"<{ns}a> <{ns}p> <{ns}b> .")
        client.insert_graph_file(path, format="turtle", source_id="s")
        assert _objects(client, f"{ns}a", f"{ns}p") == [f"{ns}b"]

    def test_validate_graph_without_ontology_shapes(self, client):
        # A server with no plant model loads no shapes; there is nothing to violate.
        assert client.validate_graph()["conforms"] is True


class TestSparql:
    def test_query_returns_columns_and_rows(self, client, ns):
        client.insert_graph(f"<{ns}s> <{ns}p> <{ns}o> .", source_id="plant")
        result = client.sparql_query(f"SELECT ?o WHERE {{ <{ns}s> <{ns}p> ?o }}", wait_for_fresh=True)
        assert (result["columns"], result["rows"]) == (["o"], [[f"{ns}o"]])

    def test_long_queries_fit_in_the_request(self, client):
        # Queries go in a POST body: VALUES-heavy queries exceed URL length limits.
        values = " ".join(f"<urn:client-test:x{i}>" for i in range(3000))
        assert len(client.sparql_query(f"SELECT ?x WHERE {{ VALUES ?x {{ {values} }} }}")["rows"]) == 3000

    def test_update_source_id_targets_an_owned_graph(self, client, ns):
        triple = f"<{ns}a> <{ns}p> <{ns}b>"
        client.sparql_update(f"INSERT DATA {{ {triple} }}", source_id="app:demo")
        client.sparql_update(f"INSERT DATA {{ {triple} }}", source_id="app:other")
        client.sparql_update(f"DELETE WHERE {{ <{ns}a> ?p ?o }}", source_id="app:demo")
        assert _objects(client, f"{ns}a", f"{ns}p") == [f"{ns}b"]  # still in app:other
        client.sparql_update(f"DELETE WHERE {{ <{ns}a> ?p ?o }}", source_id="app:other")
        assert _objects(client, f"{ns}a", f"{ns}p") == []

    def test_graph_status_and_compatibility_version(self, client, ns):
        before = client.graph_status()
        assert {"source_version", "published_version", "is_current", "rebuild_in_progress"} <= before.keys()
        client.insert_graph(f"<{ns}s> <{ns}p> <{ns}o> .", source_id="plant")
        assert client.graph_version() == client.graph_status()["source_version"] > before["source_version"]


# ── Resolve ────────────────────────────────────────────────


class TestResolve:
    def test_single_text_returns_best_uri(self, client):
        assert client.resolve("pump", "class") == "https://watermetadata.org/ontology/watr#Pump"

    def test_single_text_no_match_is_none(self, client):
        assert client.resolve("zzzznonexistent") is None

    def test_top_k_returns_candidates(self, client):
        matches = client.resolve("pump", "class", top_k=3)
        assert 1 < len(matches) <= 3
        assert matches[0]["uri"] == "https://watermetadata.org/ontology/watr#Pump"

    def test_record_form_joint_resolution(self, client):
        assert client.resolve({"eu": ("gal/min", "unit"), "qty": ("zzzznonexistent", "quantity_kind"),
                               "pinned": ("urn:x", "unit"), "empty": (None, "unit")}) == {
            "eu": "http://qudt.org/vocab/unit/GAL_US-PER-MIN", "qty": None, "pinned": "urn:x", "empty": None}

    def test_bound_curies_expand(self, client):
        assert client.resolve("watr:UltrafiltrationUnit", "class") == "https://watermetadata.org/ontology/watr#UltrafiltrationUnit"
        assert client.resolve("quantitykind:Pressure", "quantity_kind", top_k=2) == [{
            "uri": "http://qudt.org/vocab/quantitykind/Pressure",
            "kind": "quantity_kind", "score": 1.0, "match_stage": "passthrough",
        }]
        assert client.resolve({"qk": ("quantitykind:Pressure", "quantity_kind"), "u": ("mg/l", "unit")}) == {
            "qk": "http://qudt.org/vocab/quantitykind/Pressure", "u": "http://qudt.org/vocab/unit/MilliGM-PER-L"}

    @pytest.mark.parametrize("text", ["nope:Pump", "flow: water", "a:b:c"])
    def test_other_text_is_matched_not_passed_through(self, client, text):
        assert client.resolve(text, "class") != text


class TestResolveConversion:
    def test_success(self, client):
        out = client.resolve_conversion("mg/l", "g/l")
        assert (out["from"]["uri"], out["to"]["uri"]) == (
            "http://qudt.org/vocab/unit/MilliGM-PER-L", "http://qudt.org/vocab/unit/GM-PER-L")
        assert out["factors"]["compatible"] is True

    def test_error_becomes_valueerror(self, client):
        with pytest.raises(ValueError, match="no convertible pair"):
            client.resolve_conversion("mg/l", "psi")




def _response(status, body):
    reply = requests.Response()
    reply.status_code, reply._content = status, body
    reply.headers["Retry-After"] = "0"
    return reply


def test_recording_is_resent_while_the_server_is_at_capacity(offline):
    with patch.object(offline._http, "post", side_effect=[_response(503, b'{"detail": "full"}'),
                                                          _response(200, b'[{"sequence": 1}]')]) as post:
        assert offline.record_experiment_batch("run", [{"form": "value"}]) == [{"sequence": 1}]
    assert post.call_count == 2


def test_arrow_insert_is_resent_whole_with_its_request_id(offline):
    import pyarrow as pa
    table = pa.table({"ts": pa.array([datetime(2026, 1, 1, tzinfo=timezone.utc)], pa.timestamp("us", tz="UTC")),
                      "stream_name": ["temp"], "value": [1.0]})
    with patch.object(offline._http, "post", side_effect=[_response(503, b'{"detail": "full"}'),
                                                          _response(200, b'{"rows_inserted": 1, "receipts": []}')]) as post:
        assert offline.insert_timeseries_arrow("src", table, request_id="r1")["rows_inserted"] == 1
    first, second = post.call_args_list
    assert first.kwargs["data"] == second.kwargs["data"] and len(first.kwargs["data"]) > 0
    assert first.kwargs["headers"]["X-Acquirium-Request-Id"] == "r1"
    assert second.kwargs["headers"]["X-Acquirium-Request-Id"] == "r1"


def test_writes_raise_other_errors_and_a_refusal_past_the_budget(offline):
    with patch.object(offline._http, "post", return_value=_response(400, b'{"detail": "bad"}')) as post:
        with pytest.raises(HTTPError, match="bad"):
            offline.insert_timeseries(source_id="src", stream_name="temp", rows=[])
    assert post.call_count == 1
    with patch.object(offline._http, "post", return_value=_response(503, b'{"detail": "full"}')) as post:
        with pytest.raises(HTTPError, match="full"):
            offline.delete_timeseries("src", "temp", [1], retry_for=0)
    assert post.call_count == 1


def test_large_inserts_are_split_in_order_and_only_the_last_waits(offline):
    from acquirium.internals.models import MAX_REQUEST_ROWS
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    rows = [(start + timedelta(seconds=i), float(i)) for i in range(MAX_REQUEST_ROWS + 5)]
    reply = b'{"ok": true, "rows_inserted": 0, "receipts": [{"sequence": 1}]}'
    with patch.object(offline._http, "post", return_value=_response(200, reply)) as post:
        result = offline.insert_timeseries_batch("src", {"a": rows, "b": rows[:3]}, request_id="r")
    bodies = [call.kwargs["json"] for call in post.call_args_list]
    assert [sum(len(item["values"]) for item in body) for body in bodies] == [MAX_REQUEST_ROWS, 8]
    assert [(item["stream_name"], item["replace"]) for body in bodies for item in body] == [
        ("a", False), ("a", False), ("b", False)]
    assert {item["request_id"] for item in bodies[0]} == {"r:0"} and {item["request_id"] for item in bodies[1]} == {"r:1"}
    assert [call.kwargs["params"]["wait"] for call in post.call_args_list] == [0, 30]
    assert len(result["receipts"]) == 2


def test_large_tables_are_split_into_equal_requests_that_fill_a_row_group(monkeypatch):
    import pyarrow as pa
    from acquirium.Client.client import _table_chunks
    from acquirium.internals.models import MAX_TABLE_ROWS, TABLE_REQUEST_ROWS

    # DuckDB writes a row group of this many rows without its write-ahead log.
    assert TABLE_REQUEST_ROWS > 122_880
    for rows, parts in [(0, 0), (1, 1), (TABLE_REQUEST_ROWS - 1, 1), (MAX_TABLE_ROWS - 1, 1),
                        (MAX_TABLE_ROWS, 2), (763_215, 5)]:
        table = pa.table({"value": pa.array(range(rows), pa.int64())})
        chunks = _table_chunks(table)
        sizes = [len(chunk) for chunk in chunks]
        assert len(sizes) == parts and sum(sizes) == rows
        if parts > 1:
            assert min(sizes) >= TABLE_REQUEST_ROWS
        assert all(size <= MAX_TABLE_ROWS for size in sizes)
        if chunks:
            assert pa.concat_tables(chunks).equals(table)

    # Long text is split by size, however few the rows.
    monkeypatch.setattr("acquirium.Client.client.TABLE_REQUEST_BYTES", 1000)
    notes = pa.table({"value": ["x" * 400] * 10})
    chunks = _table_chunks(notes)
    assert pa.concat_tables(chunks).equals(notes)
    assert all(chunk.nbytes <= 1000 for chunk in chunks)
    # The limit holds for each request, however unevenly the text is spread.
    uneven = pa.table({"value": ["x"] * 90 + ["x" * 400] * 10})
    chunks = _table_chunks(uneven)
    assert all(chunk.nbytes <= 1000 for chunk in chunks) and pa.concat_tables(chunks).equals(uneven)
    assert len(chunks[0]) >= 25
    # A table never splits into more requests than it has rows.
    assert [len(chunk) for chunk in _table_chunks(pa.table({"value": ["x" * 5000]}))] == [1]


def test_replace_fits_one_request_or_is_refused_before_writing(offline, monkeypatch):
    monkeypatch.setattr("acquirium.Client.client.MAX_REQUEST_ROWS", 3)
    rows = [(1, 1.0), (2, 2.0), (3, 3.0)]
    reply = b'{"ok": true, "rows_inserted": 0, "receipts": []}'
    with patch.object(offline._http, "post", return_value=_response(200, reply)) as post:
        with pytest.raises(ValueError, match="replacement.*at most 2 rows"):
            offline.insert_timeseries_batch("src", {"a": rows[:1], "b": rows},
                                            replace=["b"])
        post.assert_not_called()
        offline.insert_timeseries_batch("src", {"a": rows[:1], "b": rows[:2]},
                                        replace=["b"])
    first, second = [call.kwargs["json"] for call in post.call_args_list]
    assert [(item["stream_name"], item["replace"]) for item in first + second] == [("a", False), ("b", True)]
    assert second[0]["values"] == [[1, 1.0], [2, 2.0]]


def test_replace_keeps_exactly_the_supplied_rows(client):
    source, start = f"replace-{uuid4().hex[:8]}", datetime(2026, 1, 1, tzinfo=timezone.utc)
    client.register_streams([{"source_id": source, "stream_name": "s", "value_kind": "numeric"}])
    at = [start + timedelta(minutes=i) for i in range(3)]
    client.insert_timeseries(source_id=source, stream_name="s", rows=list(zip(at, [1.0, 2.0, 3.0])))
    client.insert_timeseries(source_id=source, stream_name="s", rows=[(at[1], 20.0)], replace=True)
    ref = str(compute_stream_uri(source, "s"))
    assert client.timeseries_df(ref)["value"].to_list() == [20.0]
    client.insert_timeseries(source_id=source, stream_name="s", rows=[], replace=True)
    assert client.timeseries_df(ref).is_empty()


def test_one_request_reads_several_streams_as_their_own_reads(client):
    source, start = f"many-{uuid4().hex[:8]}", datetime(2026, 1, 1, tzinfo=timezone.utc)
    client.register_streams([
        {"source_id": source, "stream_name": "flow", "value_kind": "numeric"},
        {"source_id": source, "stream_name": "mode", "value_kind": "text"},
    ])
    at = [start + timedelta(minutes=i) for i in range(3)]
    client.insert_timeseries(source_id=source, stream_name="flow", rows=list(zip(at, [1.0, 2.0, 3.0])))
    client.insert_timeseries(source_id=source, stream_name="mode", rows=list(zip(at[:2], ["AUTO", "HAND"])))
    flow, mode = (str(compute_stream_uri(source, name)) for name in ("flow", "mode"))
    missing = f"urn:client-test:{uuid4().hex}"
    epoch = client.engine_snapshot()["epoch"]

    acq = Acquirium(health_timeout=None)
    acq.client = client
    streams = [acq.stream(source, "flow"), acq.stream(source, "mode")]
    with patch.object(client._http, "post", wraps=client._http.post) as post:
        wide = acq.read(streams, shape="wide", epoch=epoch)
        post.assert_called_once()
    assert wide.rows() == list(zip(at, [1., 2., 3.], ["AUTO", "HAND", None]))
    other = acq.stream(source + "-other", "flow")
    duplicate = acq.read([streams[0], other], shape="wide")
    assert duplicate.columns == ["time", flow, str(other)]
    assert duplicate[str(other)].null_count() == 3
    with pytest.raises(ValueError, match="shape"):
        acq.read(streams, shape="unsupported")

    options = dict(start=at[1].isoformat(), limit=1, order="desc", epoch=epoch)
    frame = client.timeseries_df_many([flow, mode, missing, flow], **options)
    assert frame.columns == ["ts", "uri", "number", "text"]
    by_uri = {uri: rows for (uri,), rows in frame.partition_by("uri", as_dict=True).items()}
    # Each stream reads in its own kind, with the limit and order applied to it alone.
    assert set(by_uri) == {flow, mode}
    for uri, column in ((flow, "number"), (mode, "text")):
        alone = client.timeseries_df(uri, **options)
        assert by_uri[uri]["ts"].to_list() == alone["ts"].to_list()
        assert by_uri[uri][column].to_list() == alone["value"].to_list()
    assert by_uri[flow]["number"].to_list() == [3.0]
    assert by_uri[mode]["text"].to_list() == ["HAND"]
    assert client.timeseries_df_many([flow], value_mode="coalesce")["text"].to_list() == ["1.0", "2.0", "3.0"]
    assert client.timeseries_df_many([missing]).is_empty()

    url = f"{client.base_url}/timeseries"
    assert requests.post(url, json={"uris": [flow], "order": "up"}).status_code == 400
    assert requests.post(url, json={"uris": []}).status_code == 422


def test_exact_bounds_and_typed_pages_share_one_half_open_selection(client):
    import polars as pl
    import pyarrow as pa

    source = f"precision-{uuid4().hex[:8]}"
    client.register_streams([
        {"source_id": source, "stream_name": "state", "value_kind": "text"},
        {"source_id": source, "stream_name": "empty", "value_kind": "numeric"},
    ])
    uri, empty = (str(compute_stream_uri(source, name)) for name in ("state", "empty"))
    # Use timestamps beyond Float64's exact integer range.
    origin = 1_700_000_000_000_000_000
    client.insert_timeseries(source_id=source, stream_name="state",
                             rows=[(origin + i, str(i).zfill(3)) for i in range(4)])
    options = dict(start_ns=origin + 1, end_ns=origin + 3, epoch=client.engine_snapshot()["epoch"],
                   view="stored", value_mode="typed")
    frame = client.timeseries_df_many([empty, uri, uri], **options)
    assert frame.with_columns(pl.col("ts").cast(pl.Int64)).rows() == [
        (origin + 1, uri, None, "001"), (origin + 2, uri, None, "002"),
    ]
    assert client.timeseries_df(uri, **options).equals(frame)
    assert pl.concat(list(client.timeseries_batches(uri, **options))).equals(frame)
    assert client.timeseries_df_many([uri], start="2099-01-01", end="2000-01-01", **options).equals(frame)
    assert client.timeseries_df(uri, value_mode="typed", start="2023-11-14T23:13:20.000000001+01:00",
                                end="2023-11-14T22:13:20.000000003Z").equals(frame)

    # Empty responses carry the same schema and an explicit IPC end marker.
    response = requests.post(f"{client.base_url}/timeseries", json=dict(uris=[uri], limit=0, **options))
    response.raise_for_status()
    assert response.content.endswith(bytes.fromhex("ffffffff 00000000"))
    with pa.ipc.open_stream(response.content) as reader:
        assert reader.schema == pa.schema([("ts", pa.timestamp("ns", "UTC")), ("uri", pa.string()),
                                           ("number", pa.float64()), ("text", pa.string())])
        assert reader.read_all().num_rows == 0
    assert client.timeseries_df(empty, **options).equals(frame.head(0))
    with pytest.raises(HTTPError, match="start must not exceed end"):
        client.timeseries_df_many([uri], start_ns=2, end_ns=1)


def test_wait_uses_one_snapshot_for_results_receipts_and_saved_replies(offline, monkeypatch):
    import json
    from acquirium import Receipt, WriteResult

    monkeypatch.setattr("acquirium.Client.client.MAX_REQUEST_ROWS", 1)
    acq = Acquirium(health_timeout=None)
    acq.client = offline
    replies = [
        _response(200, b'{"rows_inserted":1,"receipts":[{"sequence":4,"published":false,"error":null}]}'),
        _response(200, b'{"rows_inserted":1,"receipts":[{"sequence":9,"published":true,"error":null}]}'),
        _response(200, b'{"sequence":12,"published":false,"error":null}'),
    ]
    with patch.object(offline._http, "post", side_effect=replies):
        result = acq.insert_timeseries_batch("meter", {"flow": [(1, 2.), (2, 3.)]})
        deletion = acq.delete_timeseries("meter", "flow", [1], wait=0)
    assert isinstance(result, WriteResult) and isinstance(deletion, Receipt)
    assert result.rows_inserted == result["batches"] == 2
    first, last = result.receipts
    assert first.sequence == 4 and first.error is None
    assert not first.published and last.published and result.published
    saved = json.loads(json.dumps(result))
    assert saved == result and set(saved["receipts"][0]) == {"sequence", "published", "error"}

    empty = acq.insert_timeseries_batch("meter", {})
    assert empty.published and empty.receipts == []
    for writes, sequence in [
        (first, 4), (result, 9), (result.receipts, 9), (saved, 9), (saved["receipts"][0], 4),
        ([deletion, result, first], 12), (iter([last, first]), 9), (empty, 0), ([], 0),
    ]:
        with patch.object(offline._http, "get", return_value=_response(200, b'{"epoch":17}')) as get:
            assert acq.wait(writes, timeout=7, built=True) == {"epoch": 17}
            get.assert_called_once_with(f"{offline.base_url}/engine/snapshot",
                                        params={"after": sequence, "timeout": 7, "built": True}, timeout=12)
    assert not first.published

    from dataclasses import replace
    import polars as pl
    pending = replace(acq.stream("meter", "flow"), _after=7)
    with patch.object(offline, "timeseries_df", return_value=pl.DataFrame()) as fetch:
        pending.dataframe(after=first)
        assert fetch.call_args.kwargs["after"] == 7
        pending.dataframe(after=result)
        assert fetch.call_args.kwargs["after"] == 9

    with patch.object(offline, "timeseries_df_many", return_value=pl.DataFrame(
        schema={"ts": pl.Datetime("ns", "UTC"), "uri": pl.String}
    )) as fetch:
        acq.read([pending], after=[first, result])
        assert fetch.call_args.kwargs["after"] == 9

    # Both HTTP transports take the same evaluation barrier as wait().
    with patch.object(offline._http, "get") as get, patch.object(offline._http, "post") as post:
        for after, expected in [(first, 4), (result, 9), ([deletion, result], 12), (9, 9), ([], 0)]:
            offline._timeseries(30, uri="flow", after=after, value_mode="typed")
            assert get.call_args.kwargs["params"]["after"] == expected
            offline._timeseries(30, uris=["flow"], after=after, value_mode="typed")
            assert post.call_args.kwargs["json"]["after"] == expected

    with patch.object(offline._http, "get") as get:
        with pytest.raises(ValueError, match="another server"):
            acq.stream("meter", "flow").dataframe(after=Receipt({"sequence": 1}, server="other"))
        with pytest.raises(ValueError, match="another server"):
            acq.wait([result, Receipt({"sequence": 1}, server="https://other.example")])
        with pytest.raises(ValueError, match="sequence"):
            acq.wait([result, {"sequence": -1}])
        get.assert_not_called()
