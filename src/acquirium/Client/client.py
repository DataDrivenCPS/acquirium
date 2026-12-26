from typing import Optional, Iterator, Iterable, Any, Mapping, TYPE_CHECKING
from datetime import datetime
import json
from collections import Counter
from contextlib import contextmanager
import time
import uuid
import warnings
import requests
from requests import HTTPError
from pathlib import Path
from urllib.parse import quote, urlsplit
import polars as pl
import pyarrow.ipc as ipc
from acquirium.internals.models import (
    MAX_REQUEST_ROWS,
    Order,
    StreamInsert,
    LogEntry,
)
from acquirium.internals.internals_namespaces import *
from acquirium.Client.explore.attributes import ATTR_NS, REGISTRY, raw_predicate
from acquirium.Client.metadata import update_text
from acquirium.Storage.graph_registry import METADATA_SOURCE_ID
from acquirium.Storage.values import normalize_value_mode
from rdflib import Graph
from rdflib.namespace import NamespaceManager
import logging
from acquirium.Client.writes import Receipt, Write, WriteResult, wait_sequence
from acquirium.internals._names import accepts_old_names, new_names
logger = logging.getLogger(__name__)

DEFAULT_HEALTH_REQUEST_TIMEOUT = 30.0
# Seconds a write the server refuses with 503 is resent for by default. A 503
# means a full inbox, or the engine or its database unavailable; nothing
# committed, so the same request can be sent again.
CAPACITY_RETRY_S = 60.0


def _insert_chunks(streams, replace, size=MAX_REQUEST_ROWS):
    """Split ``{stream_name: rows}`` into requests of at most ``size`` rows, as
    ``(stream_name, rows, replace)`` items. A replaced stream's clear counts as a
    row and is sent atomically with all of its rows. Every stream appears
    at least once, so the server checks the name of a stream with no rows too."""
    for name in replace:
        if len(streams[name]) + 1 > size:
            raise ValueError(f"replacement of {name!r} may contain at most {size - 1:,} rows")

    chunk, used = [], 0
    for name, rows in streams.items():
        start, clear = 0, name in replace
        while True:
            if chunk and (used == size or (clear and used + len(rows) + 1 > size)):
                yield chunk
                chunk, used = [], 0
            room = size - used - clear
            piece = rows[start:start + room]
            chunk.append((name, piece, clear))
            used += len(piece) + clear
            start, clear = start + room, False
            if start >= len(rows):
                break
    if chunk:
        yield chunk


def _send_in_order(chunks, request_id, wait, send, server) -> WriteResult:
    """Send each chunk as its own request with ``send(chunk, request_id, wait)``
    and combine the replies. Several chunks get ``request_id:index``, so a
    retry resends the same requests; only the last waits for publication,
    which covers the ones before it."""
    result = WriteResult(ok=True, rows_inserted=0, receipts=[])
    for index, chunk in enumerate(chunks):
        last = index == len(chunks) - 1
        reply = send(chunk, request_id if len(chunks) == 1 else f"{request_id}:{index}",
                     wait if last else 0)
        result["rows_inserted"] += reply["rows_inserted"]
        result.receipts.extend(Receipt(row, server=server) for row in reply["receipts"])
    return result

if TYPE_CHECKING:
    import pyarrow as pa

def _arrow_batches(response) -> Iterator[pl.DataFrame]:
    """Read one IPC stream incrementally and preserve the schema on empty reads."""
    _raise_for_status(response)
    try:
        with ipc.RecordBatchStreamReader(response.raw) as reader:
            empty = True
            for batch in reader:
                empty = False
                yield pl.from_arrow(batch)
            # IPC ends before the HTTP chunked terminator. Drain it so urllib3
            # can return the socket to the pool on a fully consumed read.
            response.raw.read()
            if empty:
                import pyarrow as pa
                yield pl.from_arrow(pa.Table.from_batches([], schema=reader.schema))
    except Exception as e:
        raise RuntimeError("could not read timeseries Arrow response") from e


class RecomputePreviewStale(HTTPError):
    """The graph or the transform plan changed since the preview a
    recomputation was confirmed from: its scopes might now resolve to other
    instances. ``preview`` is a fresh one to confirm instead."""

    code = "recompute_preview_stale"

    def __init__(self, *args, detail: dict, **kwargs):
        super().__init__(*args, **kwargs)
        self.preview = detail.get("preview")


class RecomputeSelectionMismatch(HTTPError):
    """A recomputation was confirmed with a preview of another selection:
    another transform, other scopes or other ranges. Nothing was admitted;
    preview the selection you mean to submit and confirm that."""

    code = "recompute_selection_mismatch"


class RecomputeTargetChanged(HTTPError):
    """An instance the preview named was removed, or replaced under the same
    name, before the recomputation was confirmed. Nothing was admitted;
    preview again to see what is installed now."""

    code = "recompute_target_changed"


class RecomputationFailed(RuntimeError):
    """A recomputation stopped with work a failure holds back: an instance
    it names failed, or one upstream of it. Retry the failed instance once
    its cause is fixed (``retry_engine``); the work then resumes on its own.
    ``request_id`` and ``status`` say which and how far it got."""

    def __init__(self, request_id: str, status: dict):
        held = [f"{i['transform']}/{i['scope']}" for i in status["instances"] if i["state"] == "failed"]
        super().__init__(
            f"recomputation {request_id} is held by failures at {', '.join(held)}: "
            f"{_progress(status)}; retry the failed instances to resume it")
        self.request_id = request_id
        self.status = status


class RecomputationTimeout(TimeoutError):
    """A wait for a recomputation ran out. The work goes on: wait again, or
    look it up later with ``recomputation(request_id)``."""

    def __init__(self, request_id: str, status: dict | None):
        detail = _progress(status) if status is not None else "no observation received"
        super().__init__(f"wait for recomputation {request_id} timed out: {detail}; "
                         "server processing continues")
        self.request_id = request_id
        self.status = status


def _progress(status: dict) -> str:
    """How many windows a recomputation has evaluated, and at most how many
    are left."""
    counts = [i.get("windows") or {} for i in status["instances"]]
    done = sum(c.get("evaluated", 0) for c in counts)
    left = [c.get("remaining") for c in counts]
    states = Counter(i["state"] for i in status["instances"])
    parts = " ".join(f"{state}={n}" for state, n in sorted(states.items()))
    rest = "more" if None in left else f"at most {sum(left)}"
    return f"{done} windows evaluated, {rest} left ({parts})"


class ProgressReport(dict):
    """A single observation. Full instance details remain available by key."""

    def __repr__(self):
        if not self["instances"] and self["state"] == "admitted":
            return f"Recomputation {self['request_id']} admitted, sequence {self['sequence']}"
        held = sum(bool(row.get("held_by")) for row in self["instances"])
        return (f"Recomputation {self['request_id']} at epoch {self['epoch']} — {self['state']} "
                f"{_progress(self)}, {held} held")


class Recomputation:
    """A recomputation the server admitted, by its request ID. Its progress
    is kept on the server, so a new handle (``recomputation(request_id)``)
    picks it up again from anywhere, after a restart included."""

    def __init__(self, client: "AcquiriumClient", request_id: str, observation=None):
        self.client = client
        self.request_id = request_id
        # Keep the initial text only. A wide response can describe thousands
        # of instances and should be released when this call returns.
        self._summary = repr(ProgressReport(observation)) if observation else None

    def __repr__(self):
        return self._summary or f"Recomputation({self.request_id!r})"

    def status(self) -> dict:
        """Its progress now: ``state`` is ``admitted``, ``pending``,
        ``complete`` or ``failed``, and each of ``instances`` has its
        ``transform``, ``scope``, ``state`` (``pending``, ``complete``,
        ``paused``, ``superseded``, ``skipped`` or ``failed``), the anchor ranges
        ``requested``, ``completed``, ``remaining`` and ``superseded``,
        ``windows`` (``evaluated``, the windows that ran for the request,
        exact and fixed once it is finished, and ``remaining``, at most how
        many are left), and a ``reason`` for a skip or supersession."""
        return self.client._recompute_status(self.request_id)

    def wait(self, timeout: float | None = None) -> dict:
        """Wait until every requested window is evaluated and published (or
        superseded, or skipped), and return the final status.

        Raises ``RecomputationFailed`` when only work a failure holds is
        left, and ``RecomputationTimeout`` once ``timeout`` seconds pass; the
        work goes on either way. ``None`` waits as long as it takes.
        """
        from .observations import deadline_for

        deadline = deadline_for(timeout)
        status = None
        while True:
            options = {}
            wait = 0 if timeout == 0 else 30
            if deadline is not None:
                left = deadline - time.monotonic()
                if left <= 0:
                    break
                # Leave room to deliver the long-poll response.
                wait = min(wait, left / 2)
                options["timeout"] = left
            try:
                status = self.client._recompute_status(self.request_id, wait=wait, **options)
            except requests.Timeout as exc:
                if deadline is None:
                    raise
                raise RecomputationTimeout(self.request_id, status) from exc
            if deadline is not None and time.monotonic() > deadline:
                break
            if status["state"] == "complete":
                return status
            if status["state"] == "failed":
                raise RecomputationFailed(self.request_id, status)
            if timeout == 0:
                break
        raise RecomputationTimeout(self.request_id, status)


def _recompute_body(name, scopes, ranges):
    """Validate selections before serializing one-shot iterables."""
    from acquirium.internals.ranges import ranges_ns

    if isinstance(scopes, (str, bytes)):
        raise ValueError("scopes must be a collection of scope names")
    return {"name": name, "scopes": None if scopes is None else list(scopes), "ranges": ranges_ns(ranges)}


class UnitRelabelRequired(HTTPError):
    """A unit correction of streams with stored readings, without
    ``relabel=True``. Nothing was changed."""

    code = "unit_relabel_required"


class ReloadError(HTTPError):
    """A reload that did not install the configuration.

    ``report`` is the server's structured document: ``stage`` is
    ``rejected`` when nothing changed and ``failed`` when changes had
    begun; ``conflicts`` lists declaration conflicts, each with ``kind``,
    ``name``, ``installed`` and ``proposed`` locations; ``declaration``
    names the entry at fault with its line and remedy; ``deployment``
    lists what is installed and running now. The message is the text
    ``acquirium reload`` prints.
    """

    codes = ("declaration_conflict", "duplicate_declaration", "invalid_declaration", "deployment_failed")

    def __init__(self, *, detail: dict, **kwargs):
        from acquirium.views import deployment_error

        super().__init__("\n".join(deployment_error(detail)), **kwargs)
        self.report = detail
        self.stage = detail.get("stage")
        self.conflicts = list(detail.get("conflicts") or ())


class StreamUnavailableError(HTTPError):
    """The server refused a write or registration because a deletion holds
    some of its streams (HTTP 409). ``streams`` lists them, each with
    ``source_id``, ``stream_name``, ``stream_uri``, ``status`` and the
    deletion's ``request_id``; ``revision`` is the lifecycle revision the
    refusal was made at. Nothing in the request was accepted."""

    code = "stream_unavailable"

    def __init__(self, *args, detail: dict, **kwargs):
        super().__init__(*args, **kwargs)
        self.streams = list(detail.get("streams", ()))
        self.revision = int(detail.get("revision", 0))


class StreamDeletedError(StreamUnavailableError):
    """Definitive: these streams were deleted and stay suspended until
    undelete. A driver drops their rows and resends the rest."""

    code = "stream_deleted"


class StreamDeletingError(StreamUnavailableError):
    """Temporary: a deletion of these streams is under way or failed and
    awaits a retry. Resend the same request later and discard nothing."""

    code = "stream_deleting"


class DeletionPreviewStale(HTTPError):
    """The graph or the transform plan changed since the preview a deletion
    was confirmed from. ``preview`` is a fresh one to confirm instead."""

    code = "deletion_preview_stale"

    def __init__(self, *args, detail: dict, **kwargs):
        super().__init__(*args, **kwargs)
        self.preview = detail.get("preview")


class StreamIdentityChanged(HTTPError):
    """The stream is no longer the one the request saw; nothing changed."""

    code = "stream_identity_changed"


class StaleLifecycleRequest(HTTPError):
    """An undelete named a deletion that is not the stream's current one."""

    code = "stale_lifecycle_request"


_LIFECYCLE_ERRORS = {cls.code: cls for cls in (
    StreamDeletedError, StreamDeletingError, DeletionPreviewStale, StreamIdentityChanged,
    StaleLifecycleRequest, UnitRelabelRequired, RecomputePreviewStale, RecomputeTargetChanged,
    RecomputeSelectionMismatch)}


def _raise_for_status(response: requests.Response) -> None:
    """Like response.raise_for_status(), but enriches the HTTPError message with the
    response body. For FastAPI servers this extracts the 'detail' field so the caller
    sees the server-side error message rather than just the status code.
    Tests drive the client through an httpx transport, so the status is read
    directly rather than through one library's exception type."""
    if response.status_code < 400:
        return
    detail = response.text
    structured = None
    try:
        parsed = response.json()
        structured = parsed.get("detail") if isinstance(parsed, dict) else None
        if isinstance(structured, dict) and structured.get("error") in ReloadError.codes:
            raise ReloadError(detail=structured, response=response, request=response.request)
        if isinstance(structured, dict) and "message" in structured:
            detail = structured["message"]
        else:
            detail = str(parsed.get("detail", parsed))
    except ValueError:
        pass
    message = f"{response.status_code} error for {response.url}; response body: {detail}"
    cls = _LIFECYCLE_ERRORS.get(structured.get("error")) if isinstance(structured, dict) else None
    if cls is None:
        error = HTTPError(message, response=response, request=response.request)
    elif cls in (StreamIdentityChanged, StaleLifecycleRequest, UnitRelabelRequired,
                 RecomputeSelectionMismatch, RecomputeTargetChanged):
        error = cls(message, response=response, request=response.request)
    else:
        error = cls(message, response=response, request=response.request, detail=structured)
    # The server's message alone, for callers such as the CLI that print it.
    error.detail = detail
    raise error


def _error_code(response: requests.Response) -> str | None:
    """The ``error`` code of a structured error body, if any."""
    try:
        detail = response.json().get("detail")
    except (ValueError, AttributeError):
        return None
    return detail.get("error") if isinstance(detail, dict) else None


#: RDF serialisations Acquirium accepts, keyed by file suffix.
RDF_FORMATS = {
    ".ttl": "turtle",
    ".n3": "n3",
    ".xml": "xml",
    ".rdf": "xml",
    ".trix": "trix",
}

from acquirium.StreamMetadata import POINT_FIELD_KINDS
from acquirium.graph_reads import GraphReads, builtin_removal



# Built-in keys of a property that hold one value: see ``_settle_builtins``.
SETTLED_KEYS = ("unit", "quantity_kind", "medium", "substance", "label")


_LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}


def _base_url(server_url: str, server_port: int, use_ssl: bool) -> str:
    """The address every request path is appended to, without a trailing slash."""
    if "://" not in server_url:
        return f"{'https' if use_ssl else 'http'}://{server_url}:{server_port}"
    url = urlsplit(server_url)
    if (
        url.scheme not in {"http", "https"}
        or not url.hostname
        or url.username
        or url.password
        or url.query
        or url.fragment
    ):
        raise ValueError(
            "server_url must be a host name or an http(s) address without "
            f"credentials, query or fragment, got {server_url!r}"
        )
    return server_url.rstrip("/")


def get_json(client, path, **options):
    """Read a server document and preserve HTTP and transport failures."""
    response = client._http.get(client.base_url + path, timeout=30, **options)
    _raise_for_status(response)
    return response.json()


class VersionMismatchWarning(UserWarning):
    """The client and the server run different Acquirium package versions."""


# Each client session decides when to warn (once), so show every warning it emits.
warnings.filterwarnings("always", category=VersionMismatchWarning)


class _ServerVersion:
    """The server's Acquirium version, as its responses name it, compared with
    this client's once per client session; see `docs/reference/client/starting.md`,
    "Version checks".

    ``observe`` is a response hook: it reads the ``X-Acquirium-Version``
    header of responses the client receives anyway, so the check adds no
    request, and a skipped health check only moves it to the first request.
    A response without the header leaves the version unknown and warns
    about nothing. The first version seen is kept; a difference warns once,
    on stderr through ``warnings``, so JSON on stdout stays clean.
    """

    def __init__(self, base_url: str):
        from acquirium.internals.versions import acquirium_version

        self.base_url = base_url
        self.client = acquirium_version()
        self.server: str | None = None

    def observe(self, response, *args, **kwargs):
        from acquirium.internals.versions import VERSION_HEADER

        if self.server is None:
            version = response.headers.get(VERSION_HEADER)
            if version:
                self.server = version
                if self.client is not None and version != self.client:
                    warnings.warn(
                        f"Acquirium {self.client} here differs from Acquirium {version} on the server "
                        f"at {self.base_url}. Operations continue; install matching versions on both "
                        "ends to rely on behavior tested together.",
                        VersionMismatchWarning, stacklevel=2,
                    )
        return response


@accepts_old_names
class AcquiriumClient(GraphReads):
    # 127.0.0.1 rather than "localhost": the server listens on IPv4 only, and
    # "localhost" resolves to ::1 first on most systems. The failed IPv6
    # attempt costs about 2 s per TCP connection on Windows (issue #85).
    def __init__(self,
                 server_url: str = "127.0.0.1",
                 server_port: int = 8000,
                 use_ssl: bool = False,
                 token: str | None = None):
        """``server_url`` is a host name, or a full address such as
        ``https://example.org/api`` for a server behind a reverse proxy. A full
        address carries its own scheme, port and path, so ``server_port`` and
        ``use_ssl`` are ignored. ``token`` is sent with every request as
        ``Authorization: Bearer <token>``.
        """
        self.base_url = _base_url(server_url, server_port, use_ssl)
        # One Session per client so HTTP keep-alive reuses the TCP connection.
        # Bare requests.get/post open a new connection per call, which paid the
        # connect cost (and the ::1 miss above) on every request.
        self._http = requests.Session()
        self._server_version = _ServerVersion(self.base_url)
        self._http.hooks["response"].append(self._server_version.observe)
        if token:
            host = urlsplit(self.base_url).hostname or ""
            if self.base_url.startswith("http://") and host not in _LOOPBACK_HOSTS:
                warnings.warn(
                    f"The token is sent unencrypted to {self.base_url}. "
                    "Use an https address.",
                    stacklevel=3,
                )
            self._http.headers["Authorization"] = f"Bearer {token}"
        self._namespaces_cache: dict[str, str] | None = None

    @property
    def server_version(self) -> str | None:
        """The server's Acquirium version from the responses seen so far, or
        None while unknown: before the first response, or from a server
        that does not report it."""
        return self._server_version.server

    @property
    def address(self) -> str:
        """The HTTP(S) address of the server this client uses."""
        return self.base_url

    def _new_connection(self) -> "AcquiriumClient":
        """Open a separate HTTP session for a worker using the same request headers."""
        client = AcquiriumClient(self.address)
        client._http.headers.update(self._http.headers)
        client._server_version = self._server_version
        client._http.hooks["response"] = [self._server_version.observe]
        return client

    # These intentionally thin methods are transport only. The public client
    # turns them into Study/Experiment/Variable objects in Experiments.py.
    def define_experiment(self, name: str) -> dict: return self._experiment_post("/experiments/templates", {"name": name})
    def sync_experiment_metadata(self) -> dict:
        """Ask the server to publish pending experiment metadata and reconcile transforms."""
        try:
            return self._experiment_post("/experiments/metadata/sync", {})
        except HTTPError as error:
            if error.response is not None and error.response.status_code == 404:
                raise RuntimeError(
                    f"The server at {self.base_url} does not support experiment metadata. "
                    "Restart the Acquirium server with the current checkout. "
                    "Then restart the notebook kernel and rerun its cells."
                ) from error
            raise
    def declare_experiment_variable(self, template_id: str, **body: Any) -> dict: return self._experiment_post(f"/experiments/templates/{template_id}/variables", body)
    def declare_experiment_variables(self, template_id: str, declarations: list[dict]) -> list[dict]:
        return self._experiment_post(f"/experiments/templates/{template_id}/variables/batch", declarations)
    def list_experiment_studies(self, name: str | None = None) -> list[dict]:
        return self._experiment_get("/experiments/templates", {"name": name})
    def get_experiment_study(self, identifier: str) -> dict:
        return self._experiment_get("/experiments/templates/lookup", {"identifier": identifier})
    def list_experiment_variables(self, template_id: str) -> list[dict]:
        return self._experiment_get(f"/experiments/templates/{template_id}/variables")
    def start_experiment(self, template_id: str, metadata: dict | None = None) -> dict: return self._experiment_post(f"/experiments/templates/{template_id}/runs", {"metadata": metadata or {}})
    def list_experiments(self, template_id: str, **filters: Any) -> list[dict]:
        if "run_ids" in filters:
            return self._experiment_post(f"/experiments/templates/{template_id}/runs/query", self._experiment_params(filters))
        return self._experiment_get(f"/experiments/templates/{template_id}/runs", self._experiment_params(filters))
    def get_experiment(self, run_id: str) -> dict:
        return self._experiment_get(f"/experiments/runs/{run_id}")
    def record_experiment_batch(self, run_id: str, entries: list[dict], *,
                                timeout: float = CAPACITY_RETRY_S, recording_id: str | None = None) -> list[dict]:
        """Record a batch, resending it for up to ``timeout`` seconds while the
        server answers 503."""
        recording_id = uuid.uuid4().hex if recording_id is None else recording_id
        return self._post_admitted(
            f"/experiments/runs/{run_id}/record", retry_for=timeout, json=entries,
            headers={"X-Acquirium-Recording-Id": recording_id},
        ).json()

    def observe_experiment(self, run_id: str, variable_id: str, **body: Any) -> dict: return self._experiment_post(f"/experiments/runs/{run_id}/variables/{quote(variable_id, safe='')}/observations", body)
    def observe_experiment_batch(self, run_id: str, observations: list[dict]) -> list[dict]:
        return self._experiment_post(f"/experiments/runs/{run_id}/observations/batch", observations)
    def annotate_experiment_stream(self, run_id: str, stream_uri: str, *, start: str, end: str | None = None, metadata: dict | None = None) -> dict:
        return self._experiment_post(f"/experiments/runs/{run_id}/stream-annotations", {"stream_uri": stream_uri, "start": start, "end": end, "metadata": {} if metadata is None else metadata})
    def close_experiment_stream_annotation(self, annotation_id: str, *, end: str) -> dict:
        return self._experiment_post(f"/experiments/stream-annotations/{annotation_id}/close", {"end": end})
    def list_experiment_stream_annotations(self, **filters: Any) -> list[dict]:
        return self._experiment_get("/experiments/stream-annotations", self._experiment_params(filters))
    def list_experiment_observations(self, template_id: str, **filters: Any) -> list[dict]:
        if "run_ids" in filters:
            return self._experiment_post(f"/experiments/templates/{template_id}/observations/query", self._experiment_params(filters))
        return self._experiment_get(f"/experiments/templates/{template_id}/observations", self._experiment_params(filters))
    def finish_experiment(self, run_id: str, failed: bool = False, error: Any = None) -> dict: return self._experiment_post(f"/experiments/runs/{run_id}/{'fail' if failed else 'finish'}", {"error": error})
    def delete_experiments(self, run_ids: list[str]) -> dict: return self._experiment_post("/experiments/runs/delete", {"run_ids": list(run_ids)})
    def delete_experiment_study(self, template_id: str) -> dict: return self._experiment_post(f"/experiments/templates/{template_id}/delete", {})
    def clear_experiments(self, *, confirm: bool = False) -> dict: return self._experiment_post("/experiments/clear", {"confirm": confirm})
    def experiment_usage(self, *, template_id: str | None = None, run_ids: list[str] | None = None) -> dict:
        return self._experiment_post("/experiments/usage", {"template_id": template_id, "run_ids": run_ids})
    def attach_experiment_file(self, run_id: str, variable_id: str, path: str | Path, media_type: str | None = None) -> dict:
        # Send bytes, not a client-local filename. The server owns the durable
        # artifact copy so experiments survive the originating machine.
        source = Path(path)
        return self.attach_experiment_bytes(run_id, variable_id, source.read_bytes(), filename=source.name, media_type=media_type)
    def attach_experiment_bytes(self, run_id: str, variable_id: str, data: bytes, *, filename: str, media_type: str | None = None) -> dict:
        from acquirium.ExperimentValues import artifact_entry
        from hashlib import sha256
        self.record_experiment_batch(run_id, [artifact_entry(variable_id, data, filename=filename, media_type=media_type)])
        return {"digest": sha256(data).hexdigest(), "filename": filename, "byte_length": len(data)}
    def experiment_artifact(self, digest: str) -> bytes:
        response = self._http.get(f"{self.base_url}/experiments/artifacts/{digest}"); _raise_for_status(response); return response.content
    def _experiment_post(self, path: str, body: dict | list) -> Any:
        response = self._http.post(f"{self.base_url}{path}", json=body); _raise_for_status(response); return response.json()
    def _experiment_get(self, path: str, params: dict[str, Any] | None = None):
        response = self._http.get(
            f"{self.base_url}{path}",
            params={key: value for key, value in (params or {}).items() if value is not None},
        )
        _raise_for_status(response)
        return response.json()
    @staticmethod
    def _experiment_params(filters: dict[str, Any]) -> dict[str, Any]:
        params = dict(filters)
        if params.get("metadata") is not None:
            params["metadata"] = json.dumps(params["metadata"], sort_keys=True)
        for key in ("started_after", "started_before"):
            value = params.get(key)
            if isinstance(value, datetime):
                params[key] = value.isoformat()
        return params

    def insert_graph(
        self,
        rdf_graph: str,
        format: str = "turtle",
        replace: bool = True,
        *,
        source_id: str,
    ) -> dict[str, Any]:
        """
        Insert RDF graph into an explicitly owned deployment data graph.

        The response confirms the RDF write and includes
        ``transform_reconciliation_error`` if rebuilding the transform plan failed.

        Args:
            rdf_graph: RDF graph content as text.
            format: Format of the RDF data [turtle | n3 | xml | trix].
            replace: If True, replaces the selected graph. If False, appends to it.
            source_id: Data-graph owner. Use ``"plant"`` for the shared plant
                model, or a component's stable source ID.
        """
        if not isinstance(rdf_graph, str):
            raise TypeError(
                "rdf_graph must be RDF content as a string; "
                "use insert_graph_file() for paths"
            )
        url = f"{self.base_url}/insert_graph"
        data = {
            "rdf_graph": rdf_graph,
            "format": format,
            "replace": replace,
        }
        data["source_id"] = source_id
        response = self._http.post(url, json=data)
        _raise_for_status(response)
        # the graph may bind new prefixes: read the list again when next needed
        self._namespaces_cache = None
        return response.json()

    def insert_graph_file(
        self,
        path: str | Path,
        format: str | None = None,
        replace: bool = True,
        *,
        source_id: str,
    ) -> dict[str, Any]:
        """Read RDF from *path* and insert it into an explicitly owned graph."""
        source_path = Path(path)
        if not source_path.is_file():
            raise FileNotFoundError(f"Graph file not found: {source_path}")
        resolved_format = format or RDF_FORMATS.get(source_path.suffix.lower())
        if resolved_format is None:
            raise ValueError(
                f"cannot infer RDF format from {source_path.suffix!r}; pass format explicitly"
            )
        return self.insert_graph(
            source_path.read_text(),
            format=resolved_format,
            replace=replace,
            source_id=source_id,
        )

    def _timeseries(self, timeout, *, value_mode, **selection):
        """Send the same selection as GET parameters or a grouped POST body."""
        selection["value_mode"] = normalize_value_mode(value_mode)
        url = f"{self.base_url}/timeseries"
        options = dict(headers={"Accept": "application/vnd.apache.arrow.stream"},
                       stream=True, timeout=timeout)
        if "uris" in selection:
            return self._http.post(url, json=selection, **options)
        return self._http.get(url, params=selection, **options)

    def timeseries_df(
        self,
        uri: str,
        start: Optional[str] = None,
        end: Optional[str] = None,
        limit: Optional[int] = None,
        order: Order = "asc",
        timeout: float = 60.0,
        *,
        value_mode: str = "default",
        epoch: int | None = None,
        start_ns: int | None = None,
        end_ns: int | None = None,
        after: int | None = None,
        view: str = "canonical",
    ) -> pl.DataFrame:
        """
        Fetch the full timeseries payload and return a single Polars DataFrame.
        Best for small to medium responses. Bounds are half-open.
        Integer UTC ``start_ns`` and ``end_ns`` override their respective string
        bounds. Typed reads return ``ts, uri, number, text`` with the requested
        URI. Other modes return ``ts, value, uri`` with the resolved URI.
        ``after`` waits for live evaluation through that sequence.
        ``view`` selects the final replacement ("canonical") or original
        input ("raw") at the read's epoch. The internal "stored" view reads one
        physical stream exactly, the stage a ``view("exact")`` query selects.
        """
        with self._timeseries(
            timeout, uri=uri, start=start, end=end, start_ns=start_ns, end_ns=end_ns,
            limit=limit, order=order, value_mode=value_mode, epoch=epoch, after=after, view=view,
        ) as response:
            return pl.concat(list(_arrow_batches(response)))

    def timeseries_df_many(
        self,
        uris: list[str],
        start: Optional[str] = None,
        end: Optional[str] = None,
        limit: Optional[int] = None,
        order: Order = "asc",
        timeout: float = 60.0,
        *,
        value_mode: str = "default",
        epoch: int | None = None,
        start_ns: int | None = None,
        end_ns: int | None = None,
        after: int | None = None,
        view: str = "canonical",
    ) -> pl.DataFrame:
        """Read several streams at one epoch in one request.

        Returns a frame of ``ts``, ``uri``, ``number`` and ``text``, where
        ``uri`` is the requested URI a row belongs to and each row sets
        ``number`` or ``text`` as its stream's value mode selects. The other
        arguments mean what they mean for :meth:`timeseries_df`, and
        ``limit`` and ``order`` apply to each URI, so a URI's rows are the
        ones ``timeseries_df`` returns for it at the same epoch. Pass
        ``epoch`` to read where an earlier call read; without it the server
        reads its latest epoch.
        """
        with self._timeseries(
            timeout, uris=list(uris), start=start, end=end, start_ns=start_ns, end_ns=end_ns,
            limit=limit, order=order, value_mode=value_mode, epoch=epoch, after=after, view=view,
        ) as response:
            return pl.concat(list(_arrow_batches(response)))

    def timeseries_batches(
        self,
        uri: str,
        start: Optional[str] = None,
        end: Optional[str] = None,
        limit: Optional[int] = None,
        order: Order = "asc",
        *,
        value_mode: str = "default",
        epoch: int | None = None,
        start_ns: int | None = None,
        end_ns: int | None = None,
        timeout: float = 60.0,
        after: int | None = None,
        view: str = "canonical",
    ) -> Iterator[pl.DataFrame]:
        """
        Stream an Arrow IPC response and yield Polars DataFrames per RecordBatch.

        Selections and projections match ``timeseries_df``. Close the iterator
        when stopping early to release the response.
        """
        with self._timeseries(
            timeout, uri=uri, start=start, end=end, start_ns=start_ns, end_ns=end_ns,
            limit=limit, order=order, value_mode=value_mode, epoch=epoch, after=after, view=view,
        ) as response:
            yield from _arrow_batches(response)

    def timeseries_info_batch(self, uris: list[str], *, view="canonical", epoch: int | None = None,
                              after: int | None = None) -> dict:
        """Fetch counts and bounds at one epoch, optionally after a receipt."""
        from acquirium.internals.models import TimeseriesInfo
        url = f"{self.base_url}/timeseries_info"
        body = {"uris": uris, "view": view}
        if after is not None:
            body["after"] = after
        if epoch is not None:
            body["epoch"] = epoch
        response = self._http.post(url, json=body)
        _raise_for_status(response)
        data = response.json()
        return {uri: TimeseriesInfo.model_validate(info) for uri, info in data.items()}

    def timeseries_exists_batch(self, uris: list[str], *, view="canonical", epoch: int | None = None) -> set[str]:
        """The URIs among ``uris`` that have at least one row, in one request.

        Cheaper than ``timeseries_info_batch``, which counts every row.
        """
        body = {"uris": uris, "view": view}
        if epoch is not None:
            body["epoch"] = epoch
        response = self._http.post(f"{self.base_url}/timeseries_exists", json=body)
        _raise_for_status(response)
        return set(response.json()["uris"])

    def health(self, timeout: float = DEFAULT_HEALTH_REQUEST_TIMEOUT) -> dict:
        """GET /health; raises on connection failure or non-200."""
        response = self._http.get(f"{self.base_url}/health", timeout=timeout)
        _raise_for_status(response)
        return response.json()

    def sparql_query(
        self,
        sparql: str,
        include_dependencies: bool = True,
        *,
        wait_for_fresh: bool = False,
    ) -> dict:
        """
        Execute a SPARQL query against the graph store.

        Args:
            sparql: The SPARQL query string.
            include_dependencies: Whether to include ontology/shape triples.
            wait_for_fresh: Wait for pending inference instead of using the
                last complete published graph.

        Returns:
            The SPARQL query result as a dictionary.
        """
        # POST, not GET: resolved traversal edges inject potentially large
        # VALUES blocks, and long query strings blow the server's URL limit
        # ("Invalid HTTP request received").
        url = f"{self.base_url}/sparql_json"
        response = self._http.post(
            url,
            json={
                "query": sparql,
                "include_dependencies": include_dependencies,
                "wait_for_fresh": wait_for_fresh,
            },
        )
        _raise_for_status(response)
        payload = response.json()
        if "boolean" in payload:
            return {"columns": [], "rows": [[bool(payload["boolean"])]]}
        if "head" not in payload or "results" not in payload:
            return payload
        columns = payload["head"].get("vars", [])
        rows = [
            [binding.get(column, {}).get("value") for column in columns]
            for binding in payload["results"].get("bindings", [])
        ]
        return {"columns": columns, "rows": rows}

    def sparql_snapshot(self, query: str, *, include_dependencies: bool, stream_columns: list[str]):
        """Resolve query rows and stream views at one epoch."""
        response = self._http.post(f"{self.base_url}/sparql_snapshot", json={
            "query": query, "include_dependencies": include_dependencies,
            "stream_columns": stream_columns,
        })
        _raise_for_status(response)
        return response.json()

    def sparql_update(self, update: str, *, source_id: str) -> dict:
        """Execute a SPARQL UPDATE against one explicitly owned data graph."""
        url = f"{self.base_url}/sparql_update"
        data = {"update": update}
        data["source_id"] = source_id
        response = self._http.post(url, json=data)
        _raise_for_status(response)
        return response.json()

    def validate_graph(self) -> dict[str, str | bool]:
        """Validate all registered deployment data against ontology shapes."""
        response = self._http.post(f"{self.base_url}/validate_graph")
        _raise_for_status(response)
        return response.json()

    def namespace_manager(self) -> NamespaceManager:
        """Return the Graph that has the ``prefix -> namespace URI`` map from the server.

        Stores (caches) in a rdf Graph object for use by other methods.
        """
        if self._namespaces_cache is None:
            url = f"{self.base_url}/namespace/list"
            response = self._http.get(url)
            _raise_for_status(response)
            self._namespaces_cache = Graph()
            for prefix, ns_uri in response.json().items():
                self._namespaces_cache.bind(prefix, ns_uri)
        return self._namespaces_cache.namespace_manager

    def _resolve_text(self, text: str, kind: Optional[str], top_k: int, min_score: float,
                      context: Optional[list[str]]) -> list[dict]:
        """Ranked matches for one text, from the server; see ``GraphReads.resolve``."""
        params: dict[str, Any] = {"text": text, "top_k": top_k, "min_score": min_score}
        if kind:
            params["kind"] = kind
        if context:
            params["context"] = context
        response = self._http.get(f"{self.base_url}/resolve_text", params=params)
        _raise_for_status(response)
        return response.json().get("matches", [])

    def resolve_point_metadata(self, *args, **kwargs):
        """Alias of :meth:`resolve_property_metadata`."""
        return self.resolve_property_metadata(*args, **kwargs)


    def _resolve_texts(self, texts: dict[str, tuple[str, Optional[str]]], min_score: float) -> dict[str, Optional[str]]:
        """Resolve ``{label: (text, kind)}`` jointly on the server; see ``GraphReads.resolve_fields``."""
        body = {
            "fields": [{"name": n, "text": t, "kind": k} for n, (t, k) in texts.items()],
            "top_k": 1,
            "min_score": min_score,
        }
        response = self._http.post(f"{self.base_url}/resolve_record", json=body)
        _raise_for_status(response)
        matches = response.json().get("matches", {})
        return {name: (matches.get(name) or [{}])[0].get("uri") for name in texts}

    def resolve_conversion(
        self,
        from_unit: str,
        to_unit: str,
        *,
        top_k: int = 5,
        min_score: float = 0.5,
    ) -> dict:
        """Resolve a from/to unit pair to a *convertible* match plus factors.

        Each side may be a URI (pinned) or free text; the server picks the
        best-ranked candidate pair that is actually compatible for
        conversion, so a non-convertible near-match never shadows a
        convertible one. Raises ``ValueError`` (with the candidate lists)
        when no compatible pair exists.

        Example::

            resolve_conversion("mg/l", "grams per liter")
            # -> {"from": {"uri": ".../MilliGM-PER-L", "multiplier": ...},
            #     "to":   {"uri": ".../GM-PER-L", ...},
            #     "factors": {"from_multiplier": ..., "to_uri": ..., ...}}
        """
        url = f"{self.base_url}/resolve_conversion"
        response = self._http.post(url, json={
            "from_unit": str(from_unit), "to_unit": str(to_unit),
            "top_k": top_k, "min_score": min_score,
        })
        if not response.ok:
            detail = (response.json().get("detail", response.text)
                      if response.headers.get("content-type", "").startswith("application/json")
                      else response.text)
            raise ValueError(f"resolve_conversion failed: {detail}")
        return response.json()

    def embedding_status(self) -> dict:
        """
        Get the current status of embedding index builds.

        Returns:
            A dictionary with per-index status (graph, qudt).
        """
        url = f"{self.base_url}/embedding_status"
        response = self._http.get(url)
        _raise_for_status(response)
        return response.json()

    def graph_version(self) -> int:
        """Return the server's current source-data generation.

        Use :meth:`graph_status` when a caller also needs to know whether the
        derived query cache has caught up.
        """
        return int(self.graph_status()["source_version"])

    def graph_status(self, *, fresh: bool = False) -> dict[str, int | bool]:
        """Return source and derived-query cache generations from the server.

        With ``fresh``, the server first waits for its query view to include
        every earlier graph write.
        """
        url = f"{self.base_url}/graph_version"
        response = self._http.get(url, params={"fresh": "true"} if fresh else None)
        _raise_for_status(response)
        return response.json()

    # -------------------- Unit conversion --------------------

    def resolve_unit(self, identifier: str) -> dict:
        """Resolve a unit identifier to its QUDT metadata via the server.

        Example::

            resolve_unit("gal/min")   # off a flow-meter tag
            # -> {"uri": "http://qudt.org/vocab/unit/GAL_US-PER-MIN",
            #     "label": "US Gallon per Minute", "symbol": "gal/min",
            #     "quantity_kind": ".../quantitykind/VolumeFlowRate",
            #     "multiplier": 6.30901964e-05, "offset": 0.0}
        """
        url = f"{self.base_url}/resolve_unit"
        response = self._http.post(url, json={"identifier": identifier})
        if not response.ok:
            detail = response.json().get("detail", response.text) if response.headers.get("content-type", "").startswith("application/json") else response.text
            raise ValueError(f"resolve_unit failed: {detail}")
        return response.json()

    def get_conversion_factors(self, from_unit: str, to_unit: str) -> dict:
        """Get pre-computed conversion factors between two units.

        Returns dict with from_multiplier, from_offset, to_multiplier, to_offset, compatible.
        """
        url = f"{self.base_url}/conversion_factors"
        response = self._http.post(url, json={"from_unit": from_unit, "to_unit": to_unit})
        if not response.ok:
            detail = response.json().get("detail", response.text) if response.headers.get("content-type", "").startswith("application/json") else response.text
            raise ValueError(f"conversion_factors failed: {detail}")
        return response.json()

    def insert_log(
        self,
        property_uri: Optional[str] = None,
        log_time: Optional[str] = None,
        observation_start: Optional[str] = None,
        observation_end: Optional[str] = None,
        log_message: str = "",
    ) -> dict:
        """
        Insert a log entry for a given property URI.

        Args:
            property_uri: The URI of the time series point. If None, defaults to the
                generic plant URI on the server.
            log_time: The timestamp of the log entry in ISO 8601 format.
                If None, uses the current time.
            log_message: The log message.
        Returns:
            A dictionary with the result of the insertion.
        """
        if log_time is None:
            log_time = datetime.now(timezone.utc).isoformat()
        url = f"{self.base_url}/insert_log"
        data = {
            "log_timestamp": log_time,
            "observation_start": observation_start,
            "observation_end": observation_end,
            "message": log_message,
        }
        if property_uri is not None:
            data["property_uri"] = property_uri
        response = self._http.post(url, params=data)
        response.raise_for_status()
        return response.json()

    def observation(self, path, **params):
        """Read an explicit observation, preserving transport errors as such."""
        response = self._http.get(f"{self.base_url}/observations/{path}", timeout=30,
                                  params={k: v for k, v in params.items() if v is not None})
        _raise_for_status(response)
        return response.json()


    def pause(self, name: str, *, wait: bool | float = False) -> dict:
        """Pause transform ``name`` and return its pause status; see
        ``Acquirium.pause``."""
        from math import isfinite
        path = f"{self.base_url}/transforms/{quote(name, safe='')}/pause"
        if not isinstance(wait, bool) and (not isfinite(wait) or wait < 0):
            raise ValueError("wait must be finite and nonnegative")
        deadline = None if isinstance(wait, bool) else time.monotonic() + float(wait)

        def left() -> float:
            # The server waits at most 30 seconds a call; a longer wait asks
            # again, reading the status, so no further request is admitted.
            if wait is False:
                return 0.0
            return 30.0 if deadline is None else max(0.0, min(30.0, deadline - time.monotonic()))

        response = self._http.post(path, params={"wait": left()}, timeout=left() + 60)
        _raise_for_status(response)
        status = response.json()
        while wait is not False and status["state"] == "pausing" and left() > 0:
            response = self._http.get(path, params={"wait": left()}, timeout=left() + 60)
            _raise_for_status(response)
            status = response.json()
        return status


    def resume(self, name: str) -> dict:
        """Resume transform ``name`` and return its pause status; see
        ``Acquirium.resume``."""
        response = self._http.post(f"{self.base_url}/transforms/{quote(name, safe='')}/resume",
                                   timeout=60)
        _raise_for_status(response)
        return response.json()


    def pause_status(self, name: str) -> dict:
        """Whether transform ``name`` is ``running``, ``pausing`` or
        ``paused``."""
        response = self._http.get(f"{self.base_url}/transforms/{quote(name, safe='')}/pause",
                                  timeout=60)
        _raise_for_status(response)
        return response.json()


    def list_transforms(self, name=None) -> dict:
        """Read summaries of every installed transform from the server."""
        response = self._http.get(f"{self.base_url}/transforms", params={"name": name} if name else {}, timeout=30)
        _raise_for_status(response)
        return response.json()

    def inspect_transform(self, name: str, *, status=None, scope=None, definition=True) -> dict:
        """Read declared schemas and the latest binding status for a transform."""
        from urllib.parse import quote
        response = self._http.get(
            f"{self.base_url}/transforms/{quote(name, safe='')}", timeout=30,
            params={k: v for k, v in dict(status=status, scope=scope, definition=definition).items() if v is not None}
        )
        _raise_for_status(response)
        return response.json()

    def transform_scopes(self, transform, ready_only):
        """Read an installed report or resolve a proposal without publishing it."""
        response = self._http.post(
            f"{self.base_url}/transforms/scopes",
            json={"transform": transform, "ready_only": ready_only}, timeout=None,
        )
        _raise_for_status(response)
        return response.json()

    @contextmanager
    def _simulation(self, transform, scope, ranges, baseline):
        """Close the HTTP stream on failure too, releasing the server's lease."""
        body = {"transform": transform, "scope": scope, "ranges": ranges, "baseline": baseline}
        with self._http.post(f"{self.base_url}/transforms/simulation", json=body,
                             stream=True, timeout=None) as response:
            _raise_for_status(response)
            with ipc.open_stream(response.raw) as reader:
                yield reader
            # As in _arrow_frame, drain the HTTP terminator for keep-alive.
            response.raw.read()


    def preview_stream_deletion(self, stream: str | None = None, *, source_id: str | None = None,
                                stream_name: str | None = None) -> dict:
        """What deleting one stream would do, changing nothing; see
        ``Acquirium.preview_stream_deletion``."""
        response = self._http.post(f"{self.base_url}/streams/delete/preview", json={
            "stream": stream, "source_id": source_id, "stream_name": stream_name}, timeout=None)
        _raise_for_status(response)
        return response.json()

    def delete_stream(self, stream: str | None = None, *, source_id: str | None = None,
                      stream_name: str | None = None, request_id: str | None = None,
                      expect: dict | None = None) -> dict:
        """Delete one source stream and return its deletion record; see
        ``Acquirium.delete_stream``."""
        response = self._http.post(f"{self.base_url}/streams/delete", json={
            "stream": stream, "source_id": source_id, "stream_name": stream_name,
            "request_id": uuid.uuid4().hex if request_id is None else request_id, "expect": expect}, timeout=None)
        _raise_for_status(response)
        return response.json()

    def undelete_stream(self, stream: str | None = None, *, source_id: str | None = None,
                        stream_name: str | None = None, deletion: str | None = None,
                        request_id: str | None = None) -> dict:
        """Lift a completed deletion's suspension; see ``Acquirium.undelete_stream``."""
        response = self._http.post(f"{self.base_url}/streams/undelete", json={
            "stream": stream, "source_id": source_id, "stream_name": stream_name,
            "deletion": deletion, "request_id": uuid.uuid4().hex if request_id is None else request_id}, timeout=60)
        _raise_for_status(response)
        return response.json()

    def deleted_streams(self, source_id: str | None = None, *, since: int | None = None) -> dict:
        """``{"revision": n, "streams": [...]}``: deletions not undeleted.
        With ``since``, also ``changed``: every record written after that
        lifecycle revision, of any status."""
        params = {"source_id": source_id} if source_id is not None else {}
        if since is not None:
            params["since"] = since
        response = self._http.get(f"{self.base_url}/streams/deleted", params=params, timeout=30)
        _raise_for_status(response)
        return response.json()

    def preview_transforms(self, definitions: list[dict]) -> dict:
        """Preview compiled declarations beside the installed transforms, changing nothing."""
        response = self._http.post(
            f"{self.base_url}/transforms/preview", json={"transforms": definitions}, timeout=None
        )
        _raise_for_status(response)
        return response.json()

    def startup_status(self) -> dict:
        """Whether the server has finished installing its configured transforms."""
        response = self._http.get(f"{self.base_url}/startup", timeout=30)
        _raise_for_status(response)
        return response.json()

    def preview_recompute(self, name: str, scopes: Iterable[str] | None = None,
                          ranges: Iterable[tuple] | None = None) -> dict:
        """What recomputing transform ``name`` would do, changing nothing;
        see ``Acquirium.preview_recompute``."""
        response = self._http.post(f"{self.base_url}/transforms/recompute/preview",
                                   json=_recompute_body(name, scopes, ranges), timeout=None)
        _raise_for_status(response)
        return response.json()

    def recompute(self, name: str, scopes: Iterable[str] | None = None,
                  ranges: Iterable[tuple] | None = None, *, request_id: str | None = None,
                  expect: dict | None = None) -> Recomputation:
        """Admit a recomputation of transform ``name`` and return its handle;
        see ``Acquirium.recompute``."""
        if request_id is None:
            request_id = uuid.uuid4().hex
        elif not request_id:
            raise ValueError("request_id must not be empty")
        body = {**_recompute_body(name, scopes, ranges), "request_id": request_id, "expect": expect}
        response = self._http.post(f"{self.base_url}/transforms/recompute", json=body, timeout=60)
        _raise_for_status(response)
        return Recomputation(self, request_id, response.json())

    def recomputation(self, request_id: str) -> Recomputation:
        """The handle of a recomputation admitted earlier, by its request ID."""
        return Recomputation(self, request_id, self._recompute_status(request_id))

    def _recompute_status(self, request_id: str, wait: float = 0, *, timeout=None) -> dict:
        response = self._http.get(f"{self.base_url}/transforms/recompute/{quote(request_id, safe='')}",
                                  params={"wait": wait}, timeout=wait + 60 if timeout is None else timeout)
        _raise_for_status(response)
        return ProgressReport(response.json())

    def reload(self, *, dry_run: bool = False, allow_replacement: bool = False) -> dict:
        """Reload configured transforms and actors, reporting pending plans and failed child starts."""
        response = self._http.post(f"{self.base_url}/reload", json={"dry_run": dry_run, "allow_replacement": allow_replacement}, timeout=None)
        _raise_for_status(response)
        return response.json()

    def stream_views(self, uris: list[str], *, epoch: int | None = None) -> dict[str, Any]:
        """The pinned epoch and each reference's canonical and raw views."""
        response = self._http.post(f"{self.base_url}/stream_views", json={"uris": uris, "epoch": epoch})
        _raise_for_status(response)
        return response.json()

    def resolve_storage_keys(self, uris: list[str], *, view="canonical", epoch=None) -> dict[str, str]:
        """Resolve points and streams to the requested replacement view.

        ``canonical`` selects the chain head and ``raw`` the base; the
        internal ``stored`` keeps the requested stage. ``epoch`` selects a
        historical plan.
        """
        if not uris:
            return {}
        url = f"{self.base_url}/resolve_storage_keys"
        response = self._http.post(url, json={"uris": uris, "view": view, "epoch": epoch})
        _raise_for_status(response)
        return response.json()





    def stream_property(self, stream_uri: str) -> str:
        """The property a stream is linked to: where its metadata is written."""
        properties = self._stream_properties([str(stream_uri)]).get(str(stream_uri), [])
        if not properties:
            raise ValueError(f"stream <{stream_uri}> is not registered")
        if len(properties) > 1:
            raise ValueError(
                f"stream <{stream_uri}> is connected to several properties "
                f"({', '.join(properties)}); pass the URI of one of them"
            )
        return properties[0]


    def register_streams(
        self,
        streams: Iterable[dict[str, Any]],
    ) -> dict[str, Any]:
        """Declare one or more streams' semantic metadata in one server request.

        Each stream item is a dictionary with these commonly used keys:

        - ``property_uri``: optional semantic URI, or a CURIE with a prefix
          the server binds (``"wbs:P1-out-pressure"``). When provided, the point is
          linked to the external reference and its provided metadata is
          checked against what the graph already has (see below). When
          omitted, a dummy point (``<stream_uri>__point``) is minted, linked
          to the external reference and marked ``acq:isDisconnected``
          (``where(is_disconnected=True)`` lists such streams).
        - ``source_id`` and ``stream_name``: source-local stream identity. When
          both are present, Acquirium mints the canonical reference URI and
          writes ``acq:sourceId``, ``acq:refName``, and ``ref:storedAt`` on it.
        - ``label``: optional ``rdfs:label`` written on the point. A dummy
          point without one gets its ``stream_name`` (e.g. the CSV column name).
          Registering again with a ``label`` replaces the label this source
          wrote; registering again without one keeps it.
        - ``data_source``: optional datasource marker written on the point.
        - ``properties``: optional mapping of predicate URIRefs to values,
          written on the reference node (or the point when no ref node exists).

        Plain strings for ``unit``/``quantity_kind``/``medium``/``substance``
        are resolved jointly per stream via :meth:`resolve_property_metadata`;
        URI / URIRef / None values pass through.

        For a ``property_uri`` the graph already knows, a provided field the
        point lacks is added to it; a value that conflicts with the point's
        raises ``ValueError`` before anything is inserted. Units are the
        one exception: a provided unit that differs from the point's is
        accepted when the two are convertible, and is written on the
        external reference as the unit the raw rows are stored in — data
        access defaults to the point's unit and converts automatically.
        A non-convertible unit raises ``ValueError``.

        A stream registered without a ``property_uri`` can be connected
        later: register it again with one. The dummy point is then replaced
        by ``property_uri``, and what was attached to it moves along: its
        unit, quantity kind and medium go through the checks above, so a
        mismatch raises ``ValueError`` and nothing is written. Its substance,
        data source and the keys of its own are written on ``property_uri``
        where it has none; where it has a different value, it keeps its own
        and a warning says so (use ``insert_metadata`` to change it). A value
        given in the call wins over both. The dummy point's label moves only
        when ``property_uri`` has none. Once connected, registering the
        stream again without a ``property_uri`` describes that property.

        Drivers should still insert rows with ``insert_timeseries_arrow`` using
        the same ``source_id`` and source-local ``stream_name``. Acquirium resolves
        those inserts to the same canonical reference URI internally.

        The server plans the whole call before writing anything, so a
        conflict raises ``ValueError`` and changes nothing; see
        :mod:`acquirium.registration`. Warnings it reports, such as a value
        that was not moved, are re-raised here as ``UserWarning``.
        """
        from acquirium.registration import encode_streams

        # ``point_uri`` and the deprecated ``ref_name`` are still accepted
        streams = [new_names(stream) for stream in streams]
        response = self._http.post(f"{self.base_url}/streams/register", json=encode_streams(streams))
        try:
            _raise_for_status(response)
        except HTTPError as error:
            if response.status_code == 400:
                raise ValueError(error.detail) from None
            raise
        result = response.json()
        for message in result.get("warnings", []):
            warnings.warn(message, stacklevel=2)
        return result



    def node_roles(self, uris: Iterable[str], *, wait_for_fresh: bool = False) -> dict[str, str]:
        """``{uri: "data" | "entity"}`` for the nodes the data graphs know.

        A node is a data node when it carries an external reference, the
        same rule the explore layer's measurement nodes follow. A URI the
        graphs do not mention (as subject or object) is left out, and so is
        one only user attributes mention.

        The server brings its query view up to date in the background after
        a write, so a node written a moment ago can be absent. Pass
        ``wait_for_fresh=True`` to wait for the view to include every write.
        """
        uris = list(dict.fromkeys(str(u) for u in uris))
        roles: dict[str, str] = {}
        for i in range(0, len(uris), 500):
            chunk = " ".join(f"<{u}>" for u in uris[i:i + 500])
            # a URI that only user attributes mention (a link saved as a
            # value) is not a node: metadata on it would be pruned at once
            sparql = (
                "SELECT DISTINCT ?s ?ref\nWHERE {\n"
                f"  VALUES ?s {{ {chunk} }}\n"
                f'  {{ ?s ?p ?o . FILTER(!STRSTARTS(STR(?p), "{ATTR_NS}")) }}\n'
                f'  UNION {{ ?x ?q ?s . FILTER(!STRSTARTS(STR(?q), "{ATTR_NS}")) }}\n'
                f"  OPTIONAL {{ ?s <{HAS_EXTERNAL_REFERENCE}> ?ref . }}\n}}"
            )
            res = self.sparql_query(sparql, include_dependencies=False, wait_for_fresh=wait_for_fresh)
            cols = res.get("columns", [])
            si = cols.index("s") if "s" in cols else 0
            ri = cols.index("ref") if "ref" in cols else 1
            for row in res.get("rows", []):
                s = str(row[si])
                if row[ri] is not None or s not in roles:
                    roles[s] = "data" if row[ri] is not None else "entity"
        return roles


    def correct_unit(self, node: str, unit: str | None, *, relabel: bool = False) -> dict[str, Any]:
        """Correct the unit of a stream (its reference URI), or of a property
        and every stream that reads its unit; ``None`` clears it.

        Stored values are never changed: the correction says how they are
        read. Streams with stored readings need ``relabel=True``, or
        ``UnitRelabelRequired`` is raised and nothing changes. Returns the
        server's result: ``changed``, ``target``, ``streams``, ``before``,
        ``after`` and ``recorded``. See ``docs/explanation/units.md``,
        "Correcting a unit".
        """
        if not isinstance(relabel, bool):
            raise TypeError("relabel must be True or False")
        response = self._http.post(f"{self.base_url}/units/correct",
                                   json={"node": self.node_uri(node), "unit": None if unit is None else str(unit),
                                         "relabel": relabel}, timeout=60)
        _raise_for_status(response)
        return response.json()

    def insert_metadata(self, records: Mapping[str, Mapping[str, Any]], *, relabel: bool = False) -> dict[str, Any]:
        """Write value maps on nodes: ``{node_uri: {key: value}}``.

        A ``unit`` on a measurement point with streams is a unit correction
        (``correct_unit``): it needs ``relabel=True`` when those streams have
        stored readings, and it is applied before the other keys.

        See :mod:`acquirium.Client.metadata` for what a value map may hold.
        Subjects may be CURIEs. Every subject must already exist in a data
        graph; text on a URI-valued built-in is resolved. A URI-looking
        string is written as a URI when it falls under a namespace the
        server binds, else as text; pass a ``URIRef`` to write a URI
        regardless. Each correction commits independently. A later failure
        leaves earlier corrections in place. Remaining metadata is written
        after corrections, including any required edits to owner graphs.
        """
        subjects = {self.node_uri(uri): values for uri, values in records.items()}
        if not subjects:
            return {"ok": True, "nodes": 0}
        roles = self.node_roles(subjects)
        missing = sorted(set(subjects) - set(roles))
        if missing:
            # a node written a moment ago is not in the query view yet
            roles.update(self.node_roles(missing, wait_for_fresh=True))
            missing = sorted(set(subjects) - set(roles))
        if missing:
            raise ValueError(f"unknown node(s), not in any data graph: {missing}")
        self._check_study_variable_terms(subjects)
        if not isinstance(relabel, bool):
            raise TypeError("relabel must be True or False")
        corrections = [uri for uri, values in subjects.items() if "unit" in values and roles.get(uri) == "data"]
        if corrections:
            # Check every other key before a correction writes anything, so
            # a bad key leaves the units as they were.
            others = {uri: {key: value for key, value in values.items() if not (key == "unit" and uri in corrections)}
                      for uri, values in subjects.items()}
            self._plan_metadata({uri: values for uri, values in others.items() if values}, roles)
            for uri in corrections:
                try:
                    self.correct_unit(uri, subjects[uri]["unit"], relabel=relabel)
                except HTTPError as error:
                    # A point without streams keeps the ordinary metadata rules.
                    if error.response is None or _error_code(error.response) != "unit_target_without_streams":
                        raise
                    others[uri] = subjects[uri]
            subjects = {uri: values for uri, values in others.items() if values}
            if not subjects:
                return {"ok": True, "nodes": 0}
        writes = self._plan_metadata(subjects, roles)
        for owner, nodes in self._settle_builtins(subjects, roles, writes).items():
            self.sparql_update(builtin_removal(nodes), source_id=owner)
        update = update_text(writes)
        result = self.sparql_update(update, source_id=METADATA_SOURCE_ID) if update else {"ok": True}
        return {**result, "nodes": len(writes)}

    def _check_study_variable_terms(self, records: Mapping[str, Mapping[str, Any]]) -> None:
        """Raise if a write sets a ``POINT_FIELD_KINDS`` field on a Study
        variable. Run streams copy these fields at creation, so they are fixed.

        The nodes setting one are looked up with::

            SELECT ?s WHERE {
              VALUES ?s { <node-1> <node-2> }
              ?s a <urn:acquirium:experiment:Variable>
            }
        """
        from acquirium.ExperimentMetadata import EXPERIMENT
        nodes = [uri for uri, values in records.items()
                 if any(term in values for term in POINT_FIELD_KINDS)]
        if not nodes:
            return
        listed = " ".join(f"<{uri}>" for uri in nodes)
        sparql = f"""SELECT ?s WHERE {{
  VALUES ?s {{ {listed} }}
  ?s a <{EXPERIMENT.Variable}>
}}"""
        rows = self.sparql_query(sparql, include_dependencies=False)["rows"]
        if rows:
            variables = sorted(str(row[0]) for row in rows)
            raise ValueError(f"cannot change the unit, quantity kind, medium or substance of Study "
                             f"variable(s) {variables} here. Correct a unit by declaring the variable again, "
                             "for example study.output('flow').timeseries(unit='GAL-PER-MIN', relabel=True); "
                             "declare a new variable for the other fields")

    def asserted_values(self, subjects: Iterable[str]) -> dict[str, list[list[str]]]:
        """``{node: [[predicate, value, source_id], ...]}``: what the plant
        model and the stream registrations wrote on nodes, without what
        ``insert_metadata`` wrote."""
        response = self._http.post(f"{self.base_url}/metadata/asserted", json=list(subjects))
        _raise_for_status(response)
        return response.json()

    def _settle_builtins(self, subjects: Mapping[str, Mapping[str, Any]],
                         roles: Mapping[str, str], writes: list) -> dict[str, dict[str, list[str]]]:
        """Apply the rule of ``register_streams`` to the built-in keys of a
        property: unit, quantity kind, medium, substance and label.

        - A property Acquirium generated for a stream holds one value: the
          value another source wrote is removed. Returned as
          ``{source_id: {node: [key, ...]}}`` for the caller to delete.
        - On any other property the value of the plant model, or of the
          stream registration that wrote it, stays. A different value
          raises ``ValueError``. The label is left out of this check: a
          property has one label per source.
        """
        wanted = {
            uri: [key for key in SETTLED_KEYS if key in values]
            for uri, values in subjects.items() if roles.get(uri) == "data"
        }
        wanted = {uri: keys for uri, keys in wanted.items() if keys}
        if not wanted:
            return {}
        asserted = self.asserted_values(wanted)
        planned = {str(w.subject): w for w in writes}
        removals: dict[str, dict[str, list[str]]] = {}
        for uri, keys in wanted.items():
            rows = asserted.get(uri, [])
            generated = any(pred == str(IS_DISCONNECTED) for pred, _, _ in rows)
            for key in keys:
                predicates = set(REGISTRY[key].predicates)
                if generated:
                    for pred, _, owner in rows:
                        if pred in predicates or pred == raw_predicate(key):
                            kept = removals.setdefault(owner, {}).setdefault(uri, [])
                            if key not in kept:
                                kept.append(key)
                    continue
                if key == "label" or subjects[uri][key] is None:
                    continue
                held = {value: owner for pred, value, owner in rows if pred in predicates}
                given = [str(o) for s, p, o in planned[uri].triples if str(p) in predicates]
                different = [value for value in given if value not in held]
                if held and different:
                    value, owner = next(iter(held.items()))
                    raise ValueError(
                        f"{key} mismatch for <{uri}>: it has <{value}>, written by "
                        f"source {owner!r}, and insert_metadata gave <{different[0]}>. "
                        "Change it where it was written"
                    )
        return removals



    def metadata_documents(self, subjects: Iterable[str]) -> dict[str, dict]:
        """Read complete typed metadata from the authoritative source graph."""
        from acquirium.Metadata import loads

        response = self._http.post(f"{self.base_url}/metadata/documents", json=list(subjects))
        _raise_for_status(response)
        return {subject: loads(document) for subject, document in response.json().items()}

    def _post_admitted(self, path: str, *, retry_for: float, **kwargs: Any) -> requests.Response:
        """POST ``path``, resending it after ``Retry-After`` while the server
        answers 503, for up to ``retry_for`` seconds. Raises for any other
        error, or for the last 503."""
        deadline = time.monotonic() + retry_for
        while True:
            response = self._http.post(f"{self.base_url}{path}", **kwargs)
            # A stream being deleted is refused only until the deletion
            # finishes, so it is resent like a full inbox.
            retry = response.status_code == 503 or (
                response.status_code == 409 and _error_code(response) == StreamDeletingError.code)
            if not retry or time.monotonic() >= deadline:
                _raise_for_status(response)
                return response
            delay = float(response.headers.get("Retry-After", 1))
            logger.debug("%s refused (%s), resending in %.1f s", path, response.text[:200], delay)
            time.sleep(delay)

    def insert_timeseries(self, *, source_id, stream_name, rows, request_id=None, replace=False,
                          wait=30, timeout=60, retry_for=CAPACITY_RETRY_S) -> WriteResult:
        return self.insert_timeseries_batch(source_id, {stream_name: rows}, request_id=request_id,
                                            replace=[stream_name] if replace else (),
                                            wait=wait, timeout=timeout, retry_for=retry_for)

    def insert_timeseries_batch(self, source_id, streams, *, request_id=None, replace=(), wait=30,
                                timeout=60, retry_for=CAPACITY_RETRY_S, batch_rows=MAX_REQUEST_ROWS) -> WriteResult:
        """Upsert ``{stream_name: rows}``. Each stream named in ``replace`` holds
        exactly its supplied rows afterwards.

        Up to ``MAX_REQUEST_ROWS`` rows go in one atomic request. Larger inputs
        are split into several, sent in order; only the last waits for
        publication, and the result lists every request's receipt. Large
        replacements that cannot fit in one request are rejected. Retrying
        with the same ``request_id`` and streams resends the same requests.
        """
        replace = set(replace)
        if replace - streams.keys():
            raise ValueError(f"replace names streams not in the insert: {sorted(replace - streams.keys())}")
        if not 0 < batch_rows <= MAX_REQUEST_ROWS:
            raise ValueError(f"batch_rows must be between 1 and {MAX_REQUEST_ROWS}")
        from acquirium.internals.timestamps import times_ns
        # Convert every timestamp to UTC nanoseconds before splitting, so an
        # invalid one fails the call before any request is sent, and naive
        # and aware datetimes never reach the server as differing text.
        streams = {name: list(zip(times_ns(timestamp for timestamp, _ in rows), (value for _, value in rows)))
                   for name, rows in streams.items()}
        chunks = list(_insert_chunks(streams, replace, size=batch_rows))

        def send(chunk, request_id, wait):
            payload = [StreamInsert(source_id=source_id, stream_name=name, values=rows, replace=clear,
                                    request_id=request_id).model_dump(mode="json")
                       for name, rows, clear in chunk]
            return self._post_admitted("/insert_timeseries", retry_for=retry_for, json=payload,
                                       params={"wait": wait}, timeout=timeout).json()
        return _send_in_order(chunks, request_id or str(uuid.uuid4()), wait, send, self.base_url)

    def wait(self, receipt: Write | Iterable[Write], *, timeout=30, built=False) -> dict[str, Any]:
        """Wait for live evaluation, optionally including builds, then read the latest snapshot."""
        import math
        if not math.isfinite(timeout) or timeout < 0:
            raise ValueError("timeout must be finite and nonnegative")
        sequence = wait_sequence(receipt, self.base_url)
        response = self._http.get(
            f"{self.base_url}/engine/snapshot",
            params={"after": sequence, "timeout": timeout, "built": built},
            timeout=timeout + 5,
        )
        if response.status_code == 408:
            raise TimeoutError(f"accepted request {sequence} remains pending")
        if response.status_code == 503:
            raise RuntimeError(f"accepted request {sequence} is blocked: {response.json()['detail']}")
        _raise_for_status(response)
        return response.json()

    def build_progress(self, epoch, generations, *, single=False, timeout=30):
        """Read the fixed scope and epoch issued with the installation."""
        response = self._http.post(f"{self.base_url}/observations/build", timeout=timeout,
                                   json=dict(epoch=epoch, generations=generations, single=single))
        _raise_for_status(response)
        return response.json()

    def engine_status(self, *, timeout=30):
        """Read the accepted and applied sequence counters and any engine fault."""
        response = self._http.get(f"{self.base_url}/engine/status", timeout=timeout)
        _raise_for_status(response)
        return response.json()

    def begin_migration_import(self):
        """Keep unsealed source spans native until the migration is verified."""
        response = self._http.put(f"{self.base_url}/engine/migration", timeout=60)
        _raise_for_status(response)

    def finish_migration_import(self):
        """Release the source deferral after all migration readings are verified."""
        response = self._http.delete(f"{self.base_url}/engine/migration", timeout=60)
        _raise_for_status(response)

    def engine_snapshot(self):
        """Read the latest published epoch, its plan, and which outputs are behind.

        ``evaluated`` names the source epoch whose readings the derived values
        at ``epoch`` reflect. Later sources are readable but not yet evaluated.
        """
        response = self._http.get(f"{self.base_url}/engine/snapshot")
        _raise_for_status(response)
        return response.json()

    # -------------------- Actor processes --------------------

    def list_actors(self) -> list[dict]:
        """Each configured actor's process status: ``name``, ``status`` and, once started, ``pid``."""
        response = self._http.get(f"{self.base_url}/actors")
        _raise_for_status(response)
        return response.json()["actors"]

    def child_log(self, kind: str, name: str, *, lines: int = 100, offset: int | None = None) -> dict:
        """A ``"driver"`` or ``"actor"`` process's log: ``{"text", "offset"}``.

        Returns the last ``lines`` lines, or everything after byte ``offset``;
        pass the returned offset back to follow the log.
        """
        params = {"lines": lines} if offset is None else {"offset": offset}
        response = self._http.get(f"{self.base_url}/{kind}s/{quote(name, safe='')}/logs", params=params)
        _raise_for_status(response)
        return response.json()

    # An actor's process (acquirium.actor_runner) reads and commits through these.

    def actor_checkpoint(self, name: str, *, timeout: float = 60) -> str | None:
        """The actor's last published checkpoint text, once every accepted request has published."""
        response = self._http.get(f"{self.base_url}/actors/{quote(name, safe='')}/checkpoint",
                                  params={"timeout": timeout}, timeout=timeout + 30)
        _raise_for_status(response)
        return response.json()["checkpoint"]

    def actor_commit(self, name: str, request_id: str, checkpoint: str, rows: dict, *,
                     wait: float = 5, retry_for: float = CAPACITY_RETRY_S) -> dict:
        """Submit a transition's output rows and checkpoint as one request; return its receipt."""
        return self._post_admitted(
            f"/actors/{quote(name, safe='')}/transition", retry_for=retry_for, params={"wait": wait},
            json={"request_id": request_id, "checkpoint": checkpoint, "rows": rows},
        ).json()

    def retry_engine(self):
        """Request another attempt for failed soft sensors after repairing the cause."""
        response = self._http.post(f"{self.base_url}/engine/retry")
        _raise_for_status(response)
        return response.json()

    def delete_timeseries(self, source_id, stream_name, timestamps, *, request_id=None, wait=30, timeout=60,
                          retry_for=CAPACITY_RETRY_S) -> Receipt:
        """Delete the specified timestamp keys from a stream and return the write receipt."""
        from acquirium.internals.timestamps import time_ns
        reply = self._post_admitted("/delete_timeseries", retry_for=retry_for, json={
            "source_id": source_id, "stream_name": stream_name,
            "timestamps": [time_ns(value) for value in timestamps],
            "request_id": request_id or str(uuid.uuid4())}, params={"wait": wait}, timeout=timeout).json()
        return Receipt(reply, server=self.base_url)

    def insert_timeseries_arrow(
        self, source_id: str, table: "pa.Table", *, request_id: Optional[str] = None,
        wait=30, timeout=60, retry_for=CAPACITY_RETRY_S,
    ) -> WriteResult:
        """Insert a ``(ts, stream_name, value)`` table, split into requests of at
        most ``MAX_REQUEST_ROWS`` rows as ``insert_timeseries_batch`` splits."""
        import io
        import pyarrow as pa
        chunks = [table.slice(offset, MAX_REQUEST_ROWS)
                  for offset in range(0, len(table), MAX_REQUEST_ROWS)]

        def send(chunk, request_id, wait):
            chunk = chunk.append_column("source_id", pa.repeat(source_id, len(chunk)))
            buf = io.BytesIO()
            with ipc.new_stream(buf, chunk.schema) as writer:
                writer.write_table(chunk)
            headers = {"Content-Type": "application/vnd.apache.arrow.stream",
                       "X-Acquirium-Request-Id": request_id}
            # Bytes rather than the buffer, so a resend sends the whole body again.
            return self._post_admitted("/insert_timeseries_arrow", retry_for=retry_for,
                                       data=buf.getvalue(), headers=headers,
                                       params={"wait": wait}, timeout=timeout).json()
        return _send_in_order(chunks, request_id or str(uuid.uuid4()), wait, send, self.base_url)

    def query_logs(
        self,
        property_uri: Optional[str] = None,
        log_time_start: Optional[str] = None,
        log_time_end: Optional[str] = None,
        observation_start: Optional[str] = None,
        observation_end: Optional[str] = None,
    ) -> list[LogEntry]:
        """
        Query log entries for a given property URI within optional time intervals.

        Args:
            property_uri: The URI of the time series point. If None, defaults to the
                generic plant URI (retrieves plant-level logs).
            log_time_start: Start of the log time interval in ISO 8601 format.
            log_time_end: End of the log time interval in ISO 8601 format.
            observation_start: Start of the observation time interval in ISO 8601 format.
            observation_end: End of the observation time interval in ISO 8601 format.

        Returns:
            A list of log entries matching the query.
        """
        url = f"{self.base_url}/query_logs"
        params = {
            "property_uri": property_uri,
            "log_time_start": log_time_start,
            "log_time_end": log_time_end,
            "observation_start": observation_start,
            "observation_end": observation_end,
        }
        params = {k: v for k, v in params.items() if v is not None}
        response = self._http.get(url, params=params)
        response.raise_for_status()
        data = response.json()
        return [LogEntry.model_validate(x) for x in data]

    def delete_logs(self, property_uri: Optional[str] = None) -> dict:
        """
        Delete all log entries for a given property URI.

        Args:
            property_uri: The URI of the time series point. If None, defaults to the
                generic plant URI.
        """
        url = f"{self.base_url}/delete_logs"
        params = {}
        if property_uri is not None:
            params["property_uri"] = property_uri
        response = self._http.delete(url, params=params)
        response.raise_for_status()
        return response.json()
