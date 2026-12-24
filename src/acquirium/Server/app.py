from __future__ import annotations

import asyncio
import functools
import inspect
import io
import json
import logging
import os
import sys
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Any, Iterator, Optional, Literal

import pyoxigraph as ox

from urllib.parse import quote, unquote
from fastapi import Body, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import StreamingResponse, Response
from pydantic import BaseModel, Field, StrictBool
from datetime import datetime
import time
from acquirium.internals.versions import VERSION_HEADER, acquirium_version, environment, package_version
import uuid

from acquirium import views
from acquirium.Server.recompute import RecomputePreviewStale, RecomputeSelectionMismatch, RecomputeTargetChanged
from acquirium.Server import simulation
from acquirium.Server.deletion import PreviewStale, StaleLifecycleRequest, StreamIdentityChanged
from acquirium.Storage.stream_lifecycle import StreamUnavailable
from acquirium.Server import deployment
from acquirium.Server.config import load_active_config, positive_setting
from acquirium.Server.actors import ActorSupervisor, commit_transition, load_checkpoint
from acquirium.Server.manager import Manager
from acquirium.transforms import RevisionConflict
from acquirium.Storage.graph_store import sparql_results_to_rows as _sparql_results_to_rows
from escapement import Capacity, Closed, Fault, NotFound, Refused, Timeout

from acquirium.internals.models import (
    StreamInsert,
    LogEntry, TimeIntervalModel,
)

import pyarrow.ipc as ipc
import pyarrow as pa
import polars as pl

from acquirium.internals.timestamps import to_timestamp
from acquirium.internals.internals_namespaces import PLANT_URI
from acquirium.Storage.values import normalize_value_mode
from acquirium.Server.insert_stats import insert_stats, start_insert_summary_thread
from acquirium.Server.children import ChildStartsUnavailable, ChildSupervisor



log = logging.getLogger("acquirium.api")
# A read view: the replacement chain head, its base, or the selected stage.
# "stored" reads one physical stage, the one an exact query selects.
View = Literal["canonical", "raw", "stored"]

# Migration copies one stream at a time, so no time prefix is complete
# until every stream is verified. The endpoints own this full source range.
_MIGRATION_RANGE = (-(1 << 63), (1 << 63) - 1)
_migration_import_lock = threading.Lock()


def _engine_http_error(error: Exception) -> HTTPException:
    """Bad input is the client's to fix (400); validation raises ``ValueError``,
    ``TypeError`` or ``LookupError``. A full inbox, or an engine or database
    failure, may clear, so clients retry it (503). Anything else is a server
    bug (500)."""
    if isinstance(error, (RecomputePreviewStale, RecomputeSelectionMismatch, RecomputeTargetChanged)):
        detail = {"error": error.code, "message": str(error)}
        if isinstance(error, RecomputePreviewStale):
            detail["preview"] = error.preview
        return HTTPException(status_code=409, detail=detail)
    if isinstance(error, StreamUnavailable):
        # A structured refusal: ``stream_deleted`` lets a driver drop those
        # rows, ``stream_deleting`` asks it to resend later.
        return HTTPException(status_code=409, detail=error.detail())
    if isinstance(error, PreviewStale):
        return HTTPException(status_code=409, detail={
            "error": error.code, "message": str(error), "preview": error.preview})
    if isinstance(error, (StreamIdentityChanged, StaleLifecycleRequest)):
        return HTTPException(status_code=409, detail={"error": error.code, "message": str(error)})
    if isinstance(error, RevisionConflict):
        return HTTPException(status_code=409, detail=str(error))
    if isinstance(error, (Capacity, Closed, Fault, Timeout, OSError)):
        return HTTPException(status_code=503, detail=str(error), headers={"Retry-After": "1"})
    if isinstance(error, (ValueError, TypeError, LookupError, NotFound, Refused)):
        return HTTPException(status_code=400, detail=str(error))
    log.exception("engine request failed")
    return HTTPException(status_code=500, detail=str(error))


def _engine_errors(route):
    """Map the errors a route raises with ``_engine_http_error``; an
    ``HTTPException`` the route raises itself passes through."""
    if inspect.iscoroutinefunction(route):
        @functools.wraps(route)
        async def mapped(*args, **kwargs):
            try:
                return await route(*args, **kwargs)
            except HTTPException:
                raise
            except Exception as error:
                raise _engine_http_error(error) from error
    else:
        @functools.wraps(route)
        def mapped(*args, **kwargs):
            try:
                return route(*args, **kwargs)
            except HTTPException:
                raise
            except Exception as error:
                raise _engine_http_error(error) from error
    return mapped


class ExperimentTemplateRequest(BaseModel):
    """Transport names retain template/run wording; the Python API says Study."""
    name: str
class ExperimentVariableRequest(BaseModel):
    label: str
    role: str
    kind: str
    metadata: dict[str, Any] = Field(default_factory=dict)
    # Operation control, never stored: whether a unit correction may relabel
    # recorded observations.
    relabel: StrictBool = False
class ExperimentStartRequest(BaseModel):
    metadata: dict[str, Any] = Field(default_factory=dict)
class ExperimentObservationRequest(BaseModel):
    value: Any = None
    occurred_at: datetime | None = None
    stream_uri: str | None = None
    start: datetime | None = None
    end: datetime | None = None
    key: list[Any] | None = None
class ExperimentArtifactRequest(BaseModel):
    filename: str
    media_type: str | None = None
    data: str  # base64 bytes; lets table snapshots use the observation batch
class ExperimentBatchObservationRequest(ExperimentObservationRequest):
    variable_id: str
    artifact: ExperimentArtifactRequest | None = None
    artifact_digest: str | None = None
class ExperimentRecordingEntry(BaseModel):
    model_config = {"extra": "forbid"}
    variable_id: str
    key: list[Any] | None = None

class ExperimentValueEntry(ExperimentRecordingEntry):
    form: Literal["value"]
    value: Any
    occurred_at: datetime | None = None

class ExperimentArtifactEntry(ExperimentRecordingEntry):
    form: Literal["artifact"]
    artifact: ExperimentArtifactRequest

class ExperimentArtifactReferenceEntry(ExperimentRecordingEntry):
    form: Literal["artifact_reference"]
    artifact_digest: str

class ExperimentSampleEntry(ExperimentRecordingEntry):
    form: Literal["samples"]
    samples: list[tuple[datetime, Any]]

class ExperimentReferenceEntry(ExperimentRecordingEntry):
    form: Literal["reference"]
    stream_uri: str
    interval: tuple[datetime, datetime] | None = None

ExperimentRecordEntry = Annotated[
    ExperimentValueEntry | ExperimentArtifactEntry | ExperimentArtifactReferenceEntry | ExperimentSampleEntry | ExperimentReferenceEntry,
    Field(discriminator="form"),
]

class ExperimentFinishRequest(BaseModel):
    error: Any = None
class ExperimentStreamAnnotationRequest(BaseModel):
    stream_uri: str
    start: datetime
    end: datetime | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
class ExperimentStreamAnnotationCloseRequest(BaseModel):
    end: datetime
class ExperimentSelectionRequest(BaseModel):
    run_ids: list[str]
    status: str | None = None
    started_after: datetime | None = None
    started_before: datetime | None = None
    metadata: str | None = None
class ExperimentObservationSelectionRequest(ExperimentSelectionRequest):
    run_id: str | None = None
    variable_id: str | None = None
    kind: str | None = None
class ExperimentDeleteRequest(BaseModel):
    run_ids: list[str]
class ExperimentClearRequest(BaseModel):
    confirm: bool = False
class ExperimentUsageRequest(BaseModel):
    template_id: str | None = None
    run_ids: list[str] | None = None

def define_experiment(request: ExperimentTemplateRequest):
    return app.state.manager.experiments.define(request.name)

def sync_experiment_metadata():
    return app.state.manager.experiments.sync_metadata_graph()

def declare_experiment_variable(template_id: str, request: ExperimentVariableRequest):
    return app.state.manager.experiments.declare(template_id, request.label, request.role, request.kind,
                                                 request.metadata, relabel=request.relabel)

def declare_experiment_variables(template_id: str, request: list[ExperimentVariableRequest]):
    return app.state.manager.experiments.declare_batch(template_id, [item.model_dump() for item in request])

def list_experiment_studies(name: str | None = None):
    return app.state.manager.experiments.studies(name=name)

def get_experiment_study(identifier: str):
    try: return app.state.manager.experiments.study(identifier)
    except KeyError: raise HTTPException(status_code=404, detail="unknown study")

def list_experiment_variables(template_id: str):
    try:
        ledger = app.state.manager.experiments
        return ledger.variables(template_id)
    except KeyError: raise HTTPException(status_code=404, detail="unknown study")

def _experiment_metadata_filter(value: str | None) -> dict[str, Any] | None:
    if value is None:
        return None
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError as error:
        raise HTTPException(status_code=400, detail="metadata must be a JSON object") from error
    if not isinstance(parsed, dict):
        raise HTTPException(status_code=400, detail="metadata must be a JSON object")
    return parsed

def start_experiment(template_id: str, request: ExperimentStartRequest):
    return app.state.manager.experiments.start(template_id, request.metadata)

def list_experiments(
    template_id: str,
    status: str | None = None,
    started_after: datetime | None = None,
    started_before: datetime | None = None,
    metadata: str | None = None,
):
    return app.state.manager.experiments.runs(
        template_id,
        status=status,
        started_after=started_after,
        started_before=started_before,
        metadata=_experiment_metadata_filter(metadata),
    )

def get_experiment(run_id: str):
    try:
        ledger = app.state.manager.experiments
        return ledger.run(run_id)
    except KeyError: raise HTTPException(status_code=404, detail="unknown experiment")

def query_experiments(template_id: str, request: ExperimentSelectionRequest):
    filters = request.model_dump(exclude_none=True)
    if "metadata" in filters:
        filters["metadata"] = _experiment_metadata_filter(filters["metadata"])
    return app.state.manager.experiments.runs(template_id, **filters)

def query_experiment_observations(template_id: str, request: ExperimentObservationSelectionRequest):
    filters = request.model_dump(exclude_none=True)
    if "metadata" in filters:
        filters["metadata"] = _experiment_metadata_filter(filters["metadata"])
    return app.state.manager.experiments.observations(template_id, **filters)

def list_experiment_observations(
    template_id: str,
    run_id: str | None = None,
    variable_id: str | None = None,
    status: str | None = None,
    started_after: datetime | None = None,
    started_before: datetime | None = None,
    metadata: str | None = None,
    kind: str | None = None,
):
    return app.state.manager.experiments.observations(
        template_id,
        run_id=run_id,
        variable_id=variable_id,
        kind=kind,
        status=status,
        started_after=started_after,
        started_before=started_before,
        metadata=_experiment_metadata_filter(metadata),
    )

def observe_experiment_variable(run_id: str, variable_id: str, request: ExperimentObservationRequest):
    observation = ExperimentBatchObservationRequest(variable_id=variable_id, **request.model_dump())
    return observe_experiment_batch(run_id, [observation])[0]

def observe_experiment_batch(run_id: str, request: list[ExperimentBatchObservationRequest]):
    try:
        items = []
        for observation in request:
            item = observation.model_dump()
            start, end = item.pop("start"), item.pop("end")
            if (start is None) != (end is None):
                raise ValueError("stream ranges require both start and end")
            item["interval"] = (start, end) if start is not None else None
            items.append(item)
        return app.state.manager.experiments.observe_batch(run_id, items)
    except KeyError: raise HTTPException(status_code=404, detail="unknown experiment run or variable")

# A full inbox fails before the observations commit, so a retry is safe.
def record_experiment_batch(
    run_id: str, request: list[ExperimentRecordEntry],
    recording_id: Annotated[str | None, Header(alias="X-Acquirium-Recording-Id")] = None,
):
    try:
        entries = [item.model_dump(exclude_unset=True) for item in request]
        return app.state.manager.experiments.record_batch(run_id, entries, recording_id=recording_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="unknown experiment run or variable")

def annotate_experiment_stream(run_id: str, request: ExperimentStreamAnnotationRequest):
    try:
        return app.state.manager.experiments.annotate_stream(
            run_id, request.stream_uri, request.start, request.end, request.metadata)
    except KeyError: raise HTTPException(status_code=404, detail="unknown experiment run")

def close_experiment_stream_annotation(annotation_id: str, request: ExperimentStreamAnnotationCloseRequest):
    try: return app.state.manager.experiments.close_stream_annotation(annotation_id, request.end)
    except KeyError: raise HTTPException(status_code=404, detail="unknown stream annotation")

def list_experiment_stream_annotations(
    run_id: str | None = None, template_id: str | None = None, stream_uri: str | None = None,
    start: datetime | None = None, end: datetime | None = None,
):
    return app.state.manager.experiments.stream_annotations(
        run_id=run_id, template_id=template_id, stream_uri=stream_uri, start=start, end=end)

async def attach_experiment_file(run_id: str, variable_id: str, request: Request):
    try:
        # The body is raw file bytes to avoid forcing script users through a
        # multipart/form-data API for a single artifact.
        return app.state.manager.experiments.attach_file(run_id, variable_id, unquote(request.headers.get("X-Filename", "attachment")), request.headers.get("Content-Type"), await request.body())
    except KeyError: raise HTTPException(status_code=404, detail="unknown experiment run or variable")

def get_experiment_artifact(digest: str):
    try: artifact = app.state.manager.experiments.artifact(digest)
    except (KeyError, FileNotFoundError): raise HTTPException(status_code=404, detail="unknown artifact")
    filename = quote(artifact["filename"], safe="")
    return Response(content=artifact["data"], media_type=artifact["media_type"] or "application/octet-stream",
                    headers={"Content-Disposition": f"attachment; filename*=UTF-8''{filename}"})

def finish_experiment(run_id: str, request: ExperimentFinishRequest):
    return app.state.manager.experiments.finish(run_id, "succeeded")

def fail_experiment(run_id: str, request: ExperimentFinishRequest):
    return app.state.manager.experiments.finish(run_id, "failed", request.error)

def delete_experiments(request: ExperimentDeleteRequest):
    try: return app.state.manager.experiments.delete_runs(request.run_ids)
    except KeyError as error: raise HTTPException(status_code=404, detail=f"unknown experiment {error.args[0]}")
    except ValueError as error: raise HTTPException(status_code=409, detail=str(error))

def delete_experiment_study(template_id: str):
    try: return app.state.manager.experiments.delete_study(template_id)
    except KeyError: raise HTTPException(status_code=404, detail="unknown study")
    except ValueError as error: raise HTTPException(status_code=409, detail=str(error))

def clear_experiments(request: ExperimentClearRequest):
    # The flag is checked here too, so no client can clear by omission.
    if not request.confirm:
        raise HTTPException(status_code=400, detail="clearing experiments requires confirm=true")
    try: return app.state.manager.experiments.clear()
    except ValueError as error: raise HTTPException(status_code=409, detail=str(error))

def experiment_usage(request: ExperimentUsageRequest):
    try: return app.state.manager.experiments.usage(template_id=request.template_id, run_ids=request.run_ids)
    except KeyError: raise HTTPException(status_code=404, detail="unknown study")


_SPARQL_RESULT_FORMATS = {
    "application/sparql-results+json": ox.QueryResultsFormat.JSON,
    "application/sparql-results+xml": ox.QueryResultsFormat.XML,
    "text/csv": ox.QueryResultsFormat.CSV,
    "text/tab-separated-values": ox.QueryResultsFormat.TSV,
}
_SPARQL_GRAPH_FORMATS = {
    "text/turtle": ox.RdfFormat.TURTLE,
    "application/n-triples": ox.RdfFormat.N_TRIPLES,
    "application/rdf+xml": ox.RdfFormat.RDF_XML,
    "application/ld+json": ox.RdfFormat.JSON_LD,
}


def _accepted_sparql_formats(accept: str) -> tuple[ox.QueryResultsFormat, ox.RdfFormat]:
    """Choose supported protocol formats from an HTTP Accept header.

    SELECT and ASK use the first result format accepted by the client;
    CONSTRUCT and DESCRIBE use the first accepted RDF graph format. The
    defaults are SPARQL Results JSON and Turtle, respectively.
    """
    accepted: list[tuple[float, int, str]] = []
    for position, item in enumerate(accept.lower().split(",")):
        media_type, *parameters = item.strip().split(";")
        quality = 1.0
        for parameter in parameters:
            name, separator, value = parameter.strip().partition("=")
            if separator and name == "q":
                try:
                    quality = float(value)
                except ValueError:
                    quality = 0.0
        if quality:
            accepted.append((-quality, position, media_type.strip()))
    for _, _, media_type in sorted(accepted):
        if media_type in _SPARQL_RESULT_FORMATS:
            return _SPARQL_RESULT_FORMATS[media_type], _SPARQL_GRAPH_FORMATS["text/turtle"]
        if media_type in _SPARQL_GRAPH_FORMATS:
            return _SPARQL_RESULT_FORMATS["application/sparql-results+json"], _SPARQL_GRAPH_FORMATS[media_type]
        if media_type in {"*/*", "application/*", "text/*"}:
            break
    return _SPARQL_RESULT_FORMATS["application/sparql-results+json"], _SPARQL_GRAPH_FORMATS["text/turtle"]


def _self_connect_cfg(cfg: dict) -> tuple[str, int, bool]:
    """Return (host, port, use_ssl) that driver processes use to reach this server."""
    if local_host := os.environ.get("ACQUIRIUM_SELF_HOST"):
        port = int(
            os.environ.get("ACQUIRIUM_SELF_PORT")
            or cfg.get("server", {}).get("port", 8000)
        )
        return local_host, port, False

    driver_cfg = cfg.get("driver", {})
    # 127.0.0.1 rather than "localhost": see AcquiriumClient (issue #85).
    host = driver_cfg.get("server_url", "127.0.0.1")
    if host == "0.0.0.0":
        host = "127.0.0.1"
    port = int(
        driver_cfg.get("server_port")
        or os.environ.get("ACQUIRIUM_SELF_PORT")
        or cfg.get("server", {}).get("port", 8000)
    )
    use_ssl = bool(driver_cfg.get("use_ssl", False))
    return host, port, use_ssl


async def _wait_until_healthy(base_url: str) -> bool:
    """Poll /health until the server answers. The lifespan startup hook runs
    before uvicorn begins serving, so startup work whose drivers connect back
    over HTTP must wait for this first."""
    import requests

    health_url = f"{base_url}/health"
    for _ in range(300):
        try:
            r = await asyncio.to_thread(requests.get, health_url, timeout=2)
            if r.ok:
                return True
        except Exception:
            pass
        await asyncio.sleep(2)
    return False


async def _start_config_drivers(supervisor: ChildSupervisor, cfg: dict) -> list[str]:
    """Start every [[drivers]] entry from the config as a driver process.

    The caller must wait for /health first (_wait_until_healthy) — driver
    processes talk to this server over HTTP. The supervisor runs setup serially.
    """
    entries = cfg.get("drivers", [])
    failed = []
    for entry in entries:
        spec = entry.get("spec")
        if not spec:
            log.warning("[[drivers]] entry missing 'spec'; skipping")
            continue
        overrides = {k: v for k, v in entry.items() if k not in ("spec", "name")}
        merged_cfg = {**cfg, "driver": {**cfg.get("driver", {}), **overrides}}
        try:
            info = await asyncio.to_thread(
                supervisor.start_driver,
                spec=spec,
                config=merged_cfg,
                name=entry.get("name"),
            )
            log.info("Started config driver '%s' (%s)", info["name"], spec)
        except Exception:
            failed.append(entry.get("name") or spec.rsplit(":", 1)[-1])
            log.exception("Config driver %s failed to start", spec)
    return failed


def _reload_config(cfg: dict, actors: ActorSupervisor, *, dry_run: bool = False,
                   allow_replacement: bool = False, config_file: Path | None = None) -> dict:
    """Install the configured transforms and actors; see ``acquirium.Server.deployment``."""
    return deployment.reload(app.state.manager, actors, cfg, dry_run=dry_run,
                             allow_replacement=allow_replacement, config_file=config_file)


# How each deployment error code maps to HTTP: a conflict with installed
# state is 409, a configuration that cannot be installed 400, and a
# reload that stopped after changing something 500.
_DEPLOYMENT_STATUS = {"declaration_conflict": 409, "duplicate_declaration": 400,
                      "invalid_declaration": 400, "deployment_failed": 500}


def _deployment_http_error(error: deployment.DeploymentError) -> HTTPException:
    status = 500 if error.stage == "failed" else _DEPLOYMENT_STATUS.get(error.code, 400)
    return HTTPException(status_code=status, detail=error.report())


class Health(BaseModel):
    ok: bool


class EmbeddingIndexStatus(BaseModel):
    state: str          # "idle" | "building" | "ready" | "error"
    concepts: int
    surfaces: int
    error: str | None
    last_built: str | None
    duration_s: float | None

class EmbeddingStatus(BaseModel):
    # False in exact-only mode: the indexes are built and ready, but hold no
    # embeddings, so they answer exact matches only.
    semantic: bool = True
    graph: EmbeddingIndexStatus
    qudt: EmbeddingIndexStatus

class InsertGraphRequest(BaseModel):
    rdf_graph: str = Field(..., description="File path or RDF text")
    format: str = "turtle"
    replace: bool = True
    source_id: str = Field(
        min_length=1,
        description="Deployment data-graph owner; use 'plant' for the shared plant model",
    )


class TimeseriesInfoRequest(BaseModel):
    uris: list[str]
    view: View = "canonical"
    epoch: int | None = Field(default=None, ge=0)


class BoundsRequest(TimeseriesInfoRequest):
    """A stream handle can carry a write that must be visible on read."""
    after: int | None = Field(default=None, ge=0)


class RecordFieldSpec(BaseModel):
    name: str
    text: str
    kind: Optional[str] = None


class ResolveRecordRequest(BaseModel):
    fields: list[RecordFieldSpec]
    top_k: int = 5
    min_score: float = 0.5


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Recover server state before serving requests and close owned resources on exit."""
    from acquirium.internals._log import StartupProgress, configure_logging
    configure_logging()  # honors ACQUIRIUM_VERBOSE env var set by `acquirium server -v`

    loaded_config = load_active_config()
    _cfg = loaded_config.data
    deployment.validate_structure(_cfg, loaded_config.path)
    config_dir = str(loaded_config.directory)
    if config_dir not in sys.path:
        # Appended, so a config-directory file never shadows an installed module.
        sys.path.append(config_dir)
    server_cfg = _cfg.get("server", {})
    state_limit = positive_setting("actor_state_max_bytes", os.getenv("ACQUIRIUM_ACTOR_STATE_MAX_BYTES"))
    # Use the same formatter as Uvicorn's readiness messages.
    startup = StartupProgress(logging.getLogger("uvicorn.error"), total=6)
    m = Manager.from_env(startup=startup)
    app.state.manager = m
    app.state.read_batch_size = int(server_cfg.get("read_batch_size", 50_000))

    try:
        # Interrupted projection can leave malformed generated references.
        # Repair first. Pending admission can defer compilation and indexing.
        with startup.phase("Recovering installed transforms"):
            m.recover_transforms()
        with startup.phase("Checking the query graph and stream references"):
            m._current_refs()
    except Exception as e:
        log.exception("Startup failed: %s", e)
        try:
            m.close()
        finally:
            raise

    # Shutdown signal for the insert summary logger thread.
    summary_stop = threading.Event()
    start_insert_summary_thread(summary_stop, interval=10.0)

    # Drivers run as child processes that connect back over HTTP.
    _host, _port, _use_ssl = _self_connect_cfg(_cfg)
    reload_mode = os.environ.get("ACQUIRIUM_SERVER_RELOAD") == "1"
    supervisor = ChildSupervisor(
        server_url=_host, server_port=_port, use_ssl=_use_ssl,
        start_disabled="Managed drivers and actors are unavailable with --reload" if reload_mode else None,
        log_directory=Path(m.data_dir) / "logs",
    )
    app.state.drivers = supervisor
    # Actors run as child processes too. Encoded actor states live beside
    # the engine's data; an actor's directory there also records that it
    # has run (see reconcile).
    actors = ActorSupervisor(m.core, supervisor, directory=m.data_dir, max_state_bytes=state_limit)
    m.deletions.drivers = supervisor.drivers_for
    recovery = m.deletions.recover_in_background()
    app.state.actors = actors

    # Once the server answers /health, start configured drivers, then install
    # the configured actors and transforms. Drivers load their plant models during
    # setup, so application queries resolve against the intended graph. A
    # configuration that fails to install leaves the recovered transforms running.
    app.state.started = time.monotonic()
    app.state.startup = {"installed": False, "error": None, "failure": None, "resolved": False}

    async def _startup_drivers() -> None:
        try:
            if not await _wait_until_healthy(supervisor.base_url):
                log.error("Server never became healthy at %s; skipping configured drivers", supervisor.base_url)
                app.state.startup["error"] = "the server never became healthy"
                return
            if not reload_mode:
                app.state.startup["failed_drivers"] = await _start_config_drivers(supervisor, _cfg)
            try:
                result = await asyncio.to_thread(_reload_config, _cfg, actors, config_file=loaded_config.path)
                app.state.startup["result"] = result
                failed = result["actors"].get("failed")
                if failed:
                    app.state.startup["error"] = (
                        f"Failed to start actors {', '.join(failed)}. Fix setup and retry acquirium reload."
                    )
            except deployment.DeploymentError as error:
                report = error.report()
                log.error("%s", "\n".join(views.deployment_error(report, startup=True)))
                app.state.startup.update(error=str(error), failure=report)
            except Exception as error:
                log.exception("Configuration installation failed")
                app.state.startup["error"] = str(error)
        finally:
            app.state.startup["installed"] = True

    startup_task = asyncio.create_task(_startup_drivers())
    app.state.deployment_startup_task = startup_task

    try:
        yield
    finally:
        summary_stop.set()
        startup_task.cancel()
        try:
            await startup_task
        except asyncio.CancelledError:
            pass
        except Exception:
            log.exception("Configured startup failed")
        try:
            await asyncio.to_thread(supervisor.stop_all)
        except Exception:
            log.exception("Error stopping drivers and actors during shutdown")
        # Recovery uses the ledger and engine until the last journal update.
        await asyncio.to_thread(recovery.join)
        try:
            m.close()
        except Exception:
            log.exception("Error during shutdown")


app = FastAPI(title="Acquirium API", version="0.1", lifespan=lifespan)

# The client facade owns the pleasant Study/Experiment vocabulary. These
# stable endpoint names stay deliberately storage-oriented and small.
# Each maps its errors like the engine routes: bad input is 400, a full
# inbox or a database failure 503, anything else 500.
app.post("/experiments/templates")(_engine_errors(define_experiment))
app.post("/experiments/metadata/sync")(_engine_errors(sync_experiment_metadata))
app.get("/experiments/templates")(_engine_errors(list_experiment_studies))
app.get("/experiments/templates/lookup")(_engine_errors(get_experiment_study))
app.post("/experiments/templates/{template_id}/variables")(_engine_errors(declare_experiment_variable))
app.post("/experiments/templates/{template_id}/variables/batch")(_engine_errors(declare_experiment_variables))
app.get("/experiments/templates/{template_id}/variables")(_engine_errors(list_experiment_variables))
app.post("/experiments/templates/{template_id}/runs")(_engine_errors(start_experiment))
app.get("/experiments/templates/{template_id}/runs")(_engine_errors(list_experiments))
app.post("/experiments/templates/{template_id}/runs/query")(_engine_errors(query_experiments))
app.get("/experiments/templates/{template_id}/observations")(_engine_errors(list_experiment_observations))
app.post("/experiments/templates/{template_id}/observations/query")(_engine_errors(query_experiment_observations))
app.get("/experiments/runs/{run_id}")(_engine_errors(get_experiment))
app.post("/experiments/runs/{run_id}/variables/{variable_id}/observations")(_engine_errors(observe_experiment_variable))
app.post("/experiments/runs/{run_id}/observations/batch")(_engine_errors(observe_experiment_batch))
app.post("/experiments/runs/{run_id}/record")(_engine_errors(record_experiment_batch))
app.post("/experiments/runs/{run_id}/stream-annotations")(_engine_errors(annotate_experiment_stream))
app.get("/experiments/stream-annotations")(_engine_errors(list_experiment_stream_annotations))
app.post("/experiments/stream-annotations/{annotation_id}/close")(_engine_errors(close_experiment_stream_annotation))
app.post("/experiments/runs/{run_id}/variables/{variable_id}/file")(_engine_errors(attach_experiment_file))
app.get("/experiments/artifacts/{digest}")(_engine_errors(get_experiment_artifact))
app.post("/experiments/runs/{run_id}/finish")(_engine_errors(finish_experiment))
app.post("/experiments/runs/{run_id}/fail")(_engine_errors(fail_experiment))
app.post("/experiments/runs/delete")(_engine_errors(delete_experiments))
app.post("/experiments/templates/{template_id}/delete")(_engine_errors(delete_experiment_study))
app.post("/experiments/clear")(_engine_errors(clear_experiments))
app.post("/experiments/usage")(_engine_errors(experiment_usage))


_ACQUIRIUM_VERSION = acquirium_version()


@app.middleware("http")
async def _response_metadata(request: Request, call_next):
    """Use the ordinary response for version discovery and optional request timing."""
    debug = log.isEnabledFor(logging.DEBUG)
    if debug:
        start = time.perf_counter()
        log.debug("→ %s %s", request.method, request.url.path)
    try:
        response = await call_next(request)
    except Exception:
        if debug:
            log.debug("← %s %s -> ERROR (%.1f ms)", request.method, request.url.path,
                      (time.perf_counter() - start) * 1000)
        raise
    if debug:
        log.debug("← %s %s -> %d (%.1f ms)", request.method, request.url.path,
                  response.status_code, (time.perf_counter() - start) * 1000)
    if _ACQUIRIUM_VERSION is not None:
        response.headers[VERSION_HEADER] = _ACQUIRIUM_VERSION
    return response


@app.get("/health", response_model=Health)
def health():
    # If we got here, the app is up
    return Health(ok=True)


@app.get("/startup")
def startup_status() -> dict[str, Any]:
    """Whether the configured drivers and transforms have been started and installed.

    ``installed`` turns true once the startup install has finished, whether
    or not it succeeded; ``error`` then says why it did not, and
    ``failure`` gives the structured report (``deployment.DeploymentError``).
    ``resolved`` turns true once a later reload installs the configuration.
    ``deployment`` lists what is installed and running now, including the
    actors left stopped by a failed startup install.
    """
    state = dict(getattr(app.state, "startup", None)
                 or {"installed": True, "error": None, "failure": None, "resolved": False})
    actors = getattr(app.state, "actors", None)
    manager = getattr(app.state, "manager", None)
    if actors is not None and manager is not None:
        state["deployment"] = deployment.state(manager, actors)
    return state

@app.get("/embedding_status", response_model=EmbeddingStatus)
def embedding_status():
    manager = app.state.manager
    status = manager.embedding_status()
    return EmbeddingStatus(
        semantic=status.get("semantic", True),
        graph=EmbeddingIndexStatus(**status["graph"]),
        qudt=EmbeddingIndexStatus(**status["qudt"]),
    )


@app.get("/graph_version")
def graph_version(fresh: bool = False) -> dict[str, int | bool]:
    """Return source and derived-query generations.

    ``published_version`` identifies the source generation represented by the
    last complete query cache. ``fresh`` waits for that cache to include
    every earlier graph write.
    """
    return app.state.manager.graph_status(fresh=fresh)



#### GRAPH API ENDPOINTS ####


@app.post("/insert_graph")
def insert_graph(req: InsertGraphRequest) -> dict[str, Any]:
    try:
        reconciliation = app.state.manager.insert_graph(
            rdf_graph=req.rdf_graph,
            format=req.format,
            replace=req.replace,
            source_id=req.source_id,
        )
        return {"ok": True, "embedding_ready": True, **reconciliation}
    except StreamUnavailable as e:
        raise _engine_http_error(e) from e
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/validate_graph")
def validate_graph() -> dict[str, str | bool]:
    try:
        return app.state.manager.validate_graph()
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/export_graph")
def export_graph(include_dependencies: bool = True, format: str = "turtle"):
    """Export the RDF graph in the specified format.

    Args:
        include_dependencies: If True, includes deployment data plus all imported
                      ontology/shape triples. If False, returns all registered
                      deployment/source graphs without those dependencies.
        format: Serialization format - turtle, n3, xml, trig, etc.
    """
    try:
        content = app.state.manager.graph_store.export_graph(
            include_dependencies=include_dependencies,
            format=format,
        )
        media_types = {
            "turtle": "text/turtle",
            "n3": "text/n3",
            "xml": "application/rdf+xml",
            "trig": "application/trig",
            "nquads": "application/n-quads",
        }
        media_type = media_types.get(format.lower(), "text/plain")
        return Response(content=content, media_type=media_type)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.get("/namespace/list")
def list_namespaces() -> dict[str, str]:
    """List all namespaces in the union graph as a mapping of prefix to URI."""
    try:
        manager = app.state.manager
        ns_manager = manager.namespace_manager()
        return {prefix: str(uri) for prefix, uri in ns_manager.namespaces()}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))
    
\
#### TRANSFORM API ENDPOINTS ####


@app.get("/transforms")
@_engine_errors
def list_transforms(name: str | None = None) -> dict[str, Any]:
    """List every installed transform, including waiting, ambiguous and failed ones."""
    try:
        rows = app.state.manager.transforms.list(name)
    except KeyError:
        rows = []
    return {"ok": True, "transforms": rows}


@app.get("/transforms/{name}")
@_engine_errors
def inspect_transform(name: str, status: str | None = None, scope: str | None = None,
                      definition: bool = True) -> dict[str, Any]:
    """Read one installed transform's declaration, instances, and progress."""
    try:
        return {"ok": True, "transform": app.state.manager.transforms.inspect(
            name, status=status, scope=scope, definition=definition)}
    except KeyError:
        raise HTTPException(status_code=404, detail=f"unknown transform {name!r}")


class TransformPreview(BaseModel):
    transforms: list[dict]


class Reload(BaseModel):
    dry_run: bool = False
    # Accept this reload's declaration conflicts; the next reload checks again.
    allow_replacement: bool = False


@app.post("/transforms/preview")
@_engine_errors
def preview_transforms(request: TransformPreview) -> dict[str, Any]:
    """Report what installing declarations beside the installed transforms would do."""
    return {"ok": True, "transforms": app.state.manager.transforms.preview(request.transforms)}


@app.post("/reload")
@_engine_errors
def reload_config(request: Reload, response: Response) -> dict[str, Any]:
    """Install the configuration's transforms and actors as the file now lists them.

    Invalid declarations and declaration conflicts fail before anything
    changes, with a structured ``detail`` (``deployment.DeploymentError``):
    409 for a conflict, 400 for an invalid configuration, 500 when the
    reload stopped after changes began. A publication timeout leaves
    accepted engine work pending and answers 202 with its receipt.
    """
    loaded = load_active_config()
    try:
        result = _reload_config(loaded.data, app.state.actors, dry_run=request.dry_run,
                                allow_replacement=request.allow_replacement, config_file=loaded.path)
    except deployment.DeploymentError as error:
        report = error.report()
        log.warning("%s", "\n".join(views.deployment_error(report)))
        raise _deployment_http_error(error) from error
    startup = getattr(app.state, "startup", None)
    if not request.dry_run and startup is not None:
        startup["result"] = result
        if startup.get("error"):
            startup["resolved"] = "receipt" not in result["transforms"] and not result["actors"].get("failed")
    receipt = result["transforms"].get("receipt")
    if receipt is not None:
        response.status_code = 202
        return {"ok": True, "receipt": receipt, **result}
    return {"ok": not bool(result["actors"].get("failed")), **result}


AnchorRanges = list[tuple[int | str | None, int | str | None]]


class ScopeRequest(BaseModel):
    """An installed name or just the binding fields of a local declaration."""

    model_config = {"extra": "forbid"}
    transform: str | dict
    ready_only: bool = False


class SimulationRequest(BaseModel):
    """The input read for one local trial. Parameter overrides stay local."""

    model_config = {"extra": "forbid"}
    transform: dict
    baseline: str | None = None
    scope: str | None = None
    ranges: AnchorRanges | None = None


@app.post("/transforms/scopes")
@_engine_errors
def transform_scopes(request: ScopeRequest):
    """List scopes by binding readiness, including waiting scopes by default."""
    return simulation.scopes(app.state.manager.transforms, request.transform, request.ready_only)


@app.post("/transforms/simulation")
@_engine_errors
def simulation_inputs(request: SimulationRequest):
    """Resolve one proposal and stream its physical inputs from one snapshot."""
    return _arrow_response(simulation.batches(
        app.state.manager.transforms, request.transform, request.scope, request.ranges,
        app.state.read_batch_size, request.baseline,
    ))


@app.post("/transforms/{name}/pause")
@_engine_errors
def pause_transform(name: str, wait: float = Query(0, ge=0, allow_inf_nan=False)) -> dict[str, Any]:
    """Pause every scope of a transform. Returns once the pause is applied:
    ``state`` is ``pausing`` while work that was evaluating it publishes,
    then ``paused``. ``wait`` seconds (at most 30) first wait for
    ``paused``. Writes go on being accepted. Pausing a paused transform
    changes nothing; an unknown transform is 404."""
    try:
        return app.state.manager.pauses.pause(name, wait=wait)
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


@app.get("/transforms/{name}/pause")
@_engine_errors
def pause_status(name: str, wait: float = Query(0, ge=0, allow_inf_nan=False)) -> dict[str, Any]:
    """Whether a transform is ``running``, ``pausing`` or ``paused``.
    ``wait`` seconds (at most 30) first wait while it is ``pausing``."""
    return app.state.manager.pauses.status(name, wait=wait)


@app.post("/transforms/{name}/resume")
@_engine_errors
def resume_transform(name: str) -> dict[str, Any]:
    """Resume a paused transform once the resume is applied, without
    waiting for the catch-up it starts. Resuming a running transform
    changes nothing; an unknown transform is 404."""
    try:
        return app.state.manager.pauses.resume(name)
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


@app.get("/observations/transforms/{name}")
@_engine_errors
def transform_records(name: str, kind: Literal["history", "activity"],
                      after: int | None = Query(None, ge=0), limit: int = Query(32, ge=1, le=256),
                      scope: str | None = None):
    """Read one epoch page, including for a name no longer installed."""
    from acquirium.Server.observations import records
    return records(app.state.manager.core.engine, name, kind, after, limit, scope)


@app.get("/observations/versions")
@_engine_errors
def reading_versions(stream: str, start: int | None = None, end: int | None = None,
                     after: int | None = Query(None, ge=0), limit: int = Query(1000, ge=1, le=10000),
                     epoch: int | None = Query(None, ge=0)):
    """Versions of the physical stream lifetime visible at the selected epoch."""
    import pyarrow as pa

    engine = app.state.manager.core.engine
    snapshot = engine.snapshot(epoch)
    rows = []
    batches = snapshot.versions([stream], start=start, end=end, after=after)
    with pa.RecordBatchReader.from_stream(batches) as reader:
        for batch in reader:
            page = batch.slice(0, limit + 1 - len(rows))
            page = page.set_column(1, "time_ns", page.column(1).cast(pa.int64()))
            rows.extend(page.to_pylist())
            if len(rows) > limit:
                break
    return dict(epoch=snapshot.epoch, retention=engine.status()["retention"],
                truncated=len(rows) > limit, versions=rows[:limit])


class RecomputeRequest(BaseModel):
    """A transform's instances and time ranges to recompute. ``scopes``
    left out means every instance; ``ranges`` left out means all history.
    Each range is ``[start, end)`` in nanoseconds or ISO datetimes, either
    end ``null`` for no bound."""
    name: str
    scopes: Optional[list[str]] = None
    ranges: AnchorRanges | None = None


class RecomputeConfirm(RecomputeRequest):
    request_id: Optional[str] = None
    expect: Optional[dict[str, Any]] = None


@app.post("/transforms/recompute/preview")
@_engine_errors
def preview_recompute(req: RecomputeRequest) -> dict[str, Any]:
    """What recomputing the transform would do: per scope, the windows it
    would evaluate again and those already pending, rows read and output
    owned, whether it reads its own output, and its downstream transforms.
    Read-only; the returned ``expect`` confirms it
    (``POST /transforms/recompute``)."""
    return app.state.manager.recomputations.preview(req.name, req.scopes, req.ranges)


@app.post("/transforms/recompute")
@_engine_errors
def recompute(req: RecomputeConfirm) -> dict[str, Any]:
    """Admit a recomputation and return its status. 409
    ``recompute_selection_mismatch`` when ``expect`` is a preview of
    another transform, scopes or ranges; 409 ``recompute_target_changed``
    when an instance ``expect`` named was removed or replaced under the
    same name, even by an identical one; otherwise 409
    ``recompute_preview_stale`` carries a fresh ``preview`` when the graph
    or plan changed since ``expect``. The same ``request_id`` returns the
    same request."""
    return app.state.manager.recomputations.recompute(
        req.name, req.scopes, req.ranges, request_id=req.request_id, expect=req.expect)


@app.get("/transforms/recompute/{request_id}")
@_engine_errors
def recompute_status(request_id: str, wait: float = 0) -> dict[str, Any]:
    """A recomputation's progress. ``wait`` seconds (at most 30) first
    waits for it to finish; the work goes on when the wait runs out."""
    return app.state.manager.recomputations.status(request_id, wait=wait)


class BuildTarget(BaseModel):
    epoch: int = Field(ge=0)
    generations: dict[str, str]
    single: bool = False


@app.post("/observations/build")
@_engine_errors
def build_progress(target: BuildTarget):
    """Check a fixed target without scheduling any new work."""
    return app.state.manager.transforms.progress(target.epoch, target.generations, target.single)


@app.get("/engine/status")
def engine_status():
    from importlib.metadata import version

    status = app.state.manager.core.engine.status()
    status["acquirium_version"] = version("acquirium")
    try:
        import resource
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        peak_bytes = int(peak if sys.platform == "darwin" else peak * 1024)
    except ImportError:
        peak_bytes = None
    status["process"] = {"pid": os.getpid(), "peak_rss_bytes": peak_bytes}
    return status


@app.get("/engine/snapshot")
@_engine_errors
def engine_snapshot(after: int | None = Query(None, ge=0), timeout: float = Query(30, ge=0),
                    built: bool = False):
    """Optionally wait for evaluation of a receipt before capturing the latest epoch.

    ``epoch`` is the latest published epoch and ``evaluated`` the source epoch
    its derived values reflect. Sources published after ``evaluated`` are
    readable at ``epoch`` but have no derived values there yet, so compare
    sources read at ``evaluated`` with derived streams read at ``epoch``.
    """
    if after:
        try:
            app.state.manager.core.wait_for(after, timeout=timeout, built=built)
        except Timeout as error:
            raise HTTPException(status_code=408, detail=str(error)) from error
    snapshot, current = app.state.manager.engine_snapshot(timeout=timeout)
    core = app.state.manager.core
    failures = {item["stream"]: item["behind"] for item in core.failures(snapshot)}
    return {
        "epoch": snapshot.epoch, "evaluated": snapshot.evaluated, "applied": snapshot.applied,
        "plan": snapshot.plan(), "failures": failures, "plan_current": current,
    }


@app.post("/engine/retry")
@_engine_errors
def engine_retry():
    app.state.manager.core.engine.retry(uuid.uuid4().hex)
    return engine_status()


@app.put("/engine/migration")
@_engine_errors
def begin_migration_import():
    """Defer first seals for a source migration, including after restart.

    Repeating the request resumes the same deferral. A source import
    registered for a different range must finish before migration starts.
    """
    engine = app.state.manager.core.engine
    # Serialize the check and mutation so replaying an HTTP request is safe.
    with _migration_import_lock:
        pending = engine.pending_import("source")
        if pending is None:
            engine.begin_import("source", *_MIGRATION_RANGE)
        elif pending != _MIGRATION_RANGE:
            raise HTTPException(status_code=409, detail="A different source import is already active")
    return {"ok": True}


@app.delete("/engine/migration")
@_engine_errors
def finish_migration_import():
    """Release the source range once the loader has verified every stream.

    Wait for evaluation through the last published request. A failed wait
    leaves the deferral in place. Eligible spans can seal in the background.
    """
    core = app.state.manager.core
    engine = core.engine
    with _migration_import_lock:
        pending = engine.pending_import("source")
        if pending == _MIGRATION_RANGE:
            core.wait_for(engine.status()["applied"])
            engine.advance_import("source", _MIGRATION_RANGE[1])
        elif pending is not None:
            raise HTTPException(status_code=409, detail="A different source import is already active")
    return {"ok": True}


#### ACTORS API ENDPOINTS ####
# Each configured actor runs in a child process (acquirium.actor_runner),
# which restores, reads and commits through these routes.


class ActorTransition(BaseModel):
    request_id: str
    checkpoint: str
    rows: dict[str, list]


@app.get("/actors")
def list_actors() -> dict[str, Any]:
    """Each configured actor's process and status; see ``ActorSupervisor.status``."""
    return {"ok": True, "actors": app.state.actors.status()}


@app.get("/actors/{name}/logs")
def actor_logs(name: str, lines: int = Query(100, ge=0), offset: int | None = Query(None, ge=0)) -> dict[str, Any]:
    """The actor process's log; see ``ChildSupervisor.read_log``."""
    return _child_log("actor", name, lines, offset)


def _child_log(kind: str, name: str, lines: int, offset: int | None) -> dict[str, Any]:
    try:
        return app.state.drivers.read_log(kind, name, lines=lines, offset=offset)
    except KeyError as error:
        raise HTTPException(status_code=404, detail=str(error.args[0])) from error


@app.get("/actors/{name}/checkpoint")
@_engine_errors
def actor_checkpoint(name: str, timeout: float = Query(60, gt=0, le=600)) -> dict[str, Any]:
    """The actor's last published checkpoint; 503 while earlier requests are still publishing."""
    return {"checkpoint": load_checkpoint(app.state.manager.core, name, timeout=timeout)}


@app.post("/actors/{name}/transition")
@_engine_errors
def actor_transition(name: str, request: ActorTransition, wait: float = Query(5, ge=0)) -> dict[str, Any]:
    """Submit an actor's outputs and checkpoint as one request and report its receipt."""
    receipt = commit_transition(app.state.manager, name, request.request_id, request.checkpoint, request.rows)
    return _receipt(receipt, f"actor:{name}", request.request_id, wait)


#### DRIVERS API ENDPOINTS ####


class DriverStartRequest(BaseModel):
    spec: str = Field(..., description="Driver spec: 'my.module:ClassName' or 'path/to/file.py:ClassName'")
    config: dict = Field(default_factory=dict, description="Full merged acquirium config for the driver")
    name: Optional[str] = Field(None, description="Registry name; defaults to the spec's class name")
    interval: Optional[float] = Field(None, description="Tick interval in seconds")


class DriverStopRequest(BaseModel):
    name: str


@app.post("/drivers/start")
def start_driver(req: DriverStartRequest) -> dict[str, Any]:
    """Start a driver as a child process of this server.

    The driver spec must be importable/resolvable on the server host; file
    paths are resolved against the config's __config_dir. Setup runs before
    this returns, so a slow driver setup means a slow response.
    """
    try:
        info = app.state.drivers.start_driver(
            spec=req.spec,
            config=req.config,
            interval=req.interval,
            name=req.name,
        )
        return {"ok": True, "driver": info}
    except ChildStartsUnavailable as e:
        raise HTTPException(status_code=503, detail=str(e)) from e
    except Exception as e:
        log.exception("start_driver failed")
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/drivers/stop")
def stop_driver(req: DriverStopRequest) -> dict[str, Any]:
    try:
        result = app.state.drivers.stop_driver(req.name)
        return {"ok": True, **result}
    except KeyError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        log.exception("stop_driver failed")
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/drivers/{name}/logs")
def driver_logs(name: str, lines: int = Query(100, ge=0), offset: int | None = Query(None, ge=0)) -> dict[str, Any]:
    """The driver process's log; see ``ChildSupervisor.read_log``."""
    return _child_log("driver", name, lines, offset)


@app.get("/drivers/inspect")
def inspect_driver(name: str) -> dict[str, Any]:
    """Return the latest activity and source list from this driver's child."""
    try:
        return {"ok": True, "driver": app.state.drivers.inspect_driver(name)}
    except KeyError as error:
        raise HTTPException(status_code=404, detail=error.args[0]) from error


class UnitCorrection(BaseModel):
    node: str
    unit: str | None
    # Operation control, never stored.
    relabel: StrictBool = False


@app.post("/units/correct")
def correct_unit(request: UnitCorrection) -> dict[str, Any]:
    """Correct the unit of a stream, or of a property and the streams that
    read it; ``unit: null`` clears it. 409 ``unit_relabel_required`` when
    streams whose unit changes have stored readings and ``relabel`` is
    false; 400 for a correction the graph does not allow. Nothing is
    written on either. 404 ``unit_target_without_streams`` for a node
    that is neither a stream nor a property with streams."""
    from acquirium.Server.units import NoStreams, RelabelRequired

    try:
        return {"ok": True, **app.state.manager.correct_unit(request.node, request.unit, relabel=request.relabel)}
    except RelabelRequired as error:
        raise HTTPException(status_code=409, detail={"error": "unit_relabel_required", "message": str(error)})
    except NoStreams as error:
        raise HTTPException(status_code=404, detail={"error": "unit_target_without_streams", "message": str(error)})
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error))


@app.get("/drivers/list")
def list_drivers() -> dict[str, Any]:
    try:
        return {"ok": True, "drivers": app.state.drivers.list_drivers()}
    except Exception as e:
        log.exception("list_drivers failed")
        raise HTTPException(status_code=400, detail=str(e))


##### TIMESERIES INGESTION API ENDPOINTS ####


@app.post("/metadata/documents")
def metadata_documents(subjects: Annotated[list[str], Body()]) -> dict[str, str]:
    """Read complete typed source metadata, independently of inference."""
    from acquirium.Metadata import dumps

    manager = app.state.manager
    try:
        return {uri: dumps(value) for uri, value in manager.experiments.metadata.documents(subjects).items()}
    except (TypeError, ValueError, RuntimeError) as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@app.post("/metadata/asserted")
def metadata_asserted(subjects: Annotated[list[str], Body()]) -> dict[str, list[list[str]]]:
    """What each source wrote on the given nodes, the metadata graph left out."""
    try:
        return app.state.manager.graph_store.asserted_values(subjects)
    except (TypeError, ValueError, RuntimeError) as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


class StreamViewsRequest(BaseModel):
    uris: list[str]
    epoch: int | None = Field(default=None, ge=0)


@app.post("/resolve_storage_keys")
@_engine_errors
def resolve_storage_keys(req: TimeseriesInfoRequest) -> dict[str, str]:
    """Resolve each property or stream URI in ``uris`` to its view at ``epoch``."""
    return app.state.manager.resolve_storage_keys(req.uris, view=req.view, epoch=req.epoch)


@app.post("/stream_views")
@_engine_errors
def stream_views(req: StreamViewsRequest) -> dict[str, Any]:
    """The pinned epoch, resolved views, and replacement head units."""
    return app.state.manager.stream_views(req.uris, epoch=req.epoch)


class SemanticSnapshotRequest(BaseModel):
    query: str
    include_dependencies: bool = True
    stream_columns: list[str]


@app.post("/sparql_snapshot")
@_engine_errors
def sparql_snapshot(req: SemanticSnapshotRequest):
    """Resolve stream bindings and capture the data epoch that serves them."""
    result = app.state.manager.sparql_snapshot(
        req.query, req.include_dependencies, set(req.stream_columns),
    )
    if result.get("plan_current") is False:
        raise HTTPException(status_code=409, detail="the published plan is behind the metadata graph")
    return result



def _receipt(receipt, source_id, request_id, wait):
    """Report an admitted request and whether publication has caught up.

    A timeout or engine fault during the wait is reported on the receipt.
    The admitted request remains available for later publication.
    """
    core = app.state.manager.core
    error = None
    try:
        if wait > 0:
            core.wait(receipt, timeout=wait, derived=False)
    except (Fault, Timeout) as exception:
        error = str(exception)
    status = core.engine.status()
    applied, fault = status["applied"], status["fault"]
    return {"source_id": source_id, "request_id": request_id, "sequence": receipt.sequence,
            "accepted": True, "published": applied >= receipt.sequence, "error": error or fault}


@app.post("/insert_timeseries")
@_engine_errors
def insert_timeseries(streams: Annotated[list[StreamInsert], Body()], wait: float = Query(30, ge=0)):
    receipts, total = [], 0
    groups, replaced = {}, {}
    # All streams sharing the source and request ID form one engine request.
    for stream in streams:
        key = (stream.source_id, stream.request_id)
        groups.setdefault(key, {}).setdefault(stream.stream_name, []).extend(stream.values)
        if stream.replace:
            replaced.setdefault(key, set()).add(stream.stream_name)
    for (source_id, request_id), observations in groups.items():
        result = app.state.manager.insert_timeseries_batch(
            source_id, observations, request_id=request_id,
            replace=replaced.get((source_id, request_id), ()),
        )
        total += result.rows_inserted
        receipts.append(_receipt(result.receipt, source_id, request_id, wait))
    insert_stats.record(origin="http", rows=sum(len(s.values) for s in streams),
                        streams=[s.stream_name for s in streams])
    return {"ok": True, "rows_inserted": total, "receipts": receipts}


@app.post("/insert_timeseries_arrow")
@_engine_errors
async def insert_timeseries_arrow(request: Request, wait: float = Query(30, ge=0)):
    request_id = request.headers.get("X-Acquirium-Request-Id")
    if not request_id:
        raise ValueError("X-Acquirium-Request-Id is required")
    return await asyncio.to_thread(_insert_arrow_body, await request.body(), request_id, wait)


def _insert_arrow_body(body: bytes, request_id: str, wait: float):
    """Submit the Arrow rows as one request per source under the supplied ID."""
    with ipc.open_stream(body) as reader:
        frame = pl.from_arrow(reader.read_all())
    if not {"source_id", "stream_name"}.issubset(frame.columns):
        raise ValueError("Arrow ingest requires source_id and stream_name columns")
    receipts, total = [], 0
    for (source,), source_frame in frame.partition_by("source_id", as_dict=True).items():
        source_id = str(source)
        result = app.state.manager.insert_timeseries_frame(
            source_id, source_frame, request_id=request_id,
        )
        total += result.rows_inserted
        receipts.append(_receipt(result.receipt, source_id, request_id, wait))
    insert_stats.record(origin="arrow", rows=len(frame),
                        streams=frame["stream_name"].unique().to_list())
    return {"ok": True, "rows_inserted": total, "receipts": receipts}


class DeleteObservations(BaseModel):
    source_id: str
    stream_name: str
    timestamps: list[int]
    request_id: str


@app.post("/delete_timeseries")
@_engine_errors
def delete_timeseries(request: DeleteObservations, wait: float = Query(30, ge=0)):
    result = app.state.manager.delete_timeseries(request.source_id, request.stream_name,
        request.timestamps, request_id=request.request_id)
    return _receipt(result.receipt, request.source_id, request.request_id, wait)


#### TIMESERIES API ENDPOINTS ####
class _ArrowResponse(StreamingResponse):
    """Close the pinned batch iterator when the response ends or disconnects."""

    def __init__(self, stream, close_batches):
        super().__init__(stream, media_type="application/vnd.apache.arrow.stream")
        self._close_batches = close_batches

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            self._close_batches()


def _arrow_response(batches) -> _ArrowResponse:
    """Send a pinned batch generator as one Arrow IPC stream."""
    def arrow_stream() -> Iterator[bytes]:
        # Keep the writer for the whole response so each chunk belongs to
        # the same Arrow stream. Reuse the buffer after yielding its bytes.
        buf = io.BytesIO()
        writer: ipc.RecordBatchStreamWriter | None = None
        try:
            for batch in batches:
                if writer is None:
                    writer = ipc.new_stream(buf, batch.schema)
                writer.write_batch(batch)
                data = buf.getvalue()
                if data:
                    yield data
                    buf.seek(0)
                    buf.truncate(0)
        finally:
            if writer is not None:
                writer.close()
        data = buf.getvalue()
        if data:
            yield data

    return _ArrowResponse(arrow_stream(), batches.close)


@app.get("/timeseries")
@_engine_errors
def get_timeseries(
    request: Request,
    uri: str,
    start: Optional[str] = None,
    end: Optional[str] = None,
    limit: Optional[int] = None,
    order: str = "asc",
    value_mode: str = "default",
    epoch: int | None = None,
    start_ns: int | None = None,
    end_ns: int | None = None,
    after: int | None = None,
    view: View = "canonical",
    ):
    if order not in ("asc", "desc"):
        raise ValueError("order must be 'asc' or 'desc'")

    normalize_value_mode(value_mode)
    batches = app.state.manager.timeseries_batch(
        uri=uri,
        start=start_ns if start_ns is not None else start,
        end=end_ns if end_ns is not None else end,
        epoch=epoch,
        after=after,
        view=view,
        limit=limit,
        order=order,        # type: ignore[arg-type]
        batch_size=request.app.state.read_batch_size,
        value_mode=value_mode,
    )
    return _arrow_response(batches)


class TimeseriesRead(BaseModel):
    """The body of ``POST /timeseries``: the query parameters of
    ``GET /timeseries``, with ``uris`` in place of ``uri``."""
    uris: list[str] = Field(min_length=1)
    start: str | None = None
    end: str | None = None
    start_ns: int | None = None
    end_ns: int | None = None
    limit: int | None = None
    order: str = "asc"
    value_mode: str = "default"
    epoch: int | None = None
    after: int | None = None
    view: View = "canonical"


@app.post("/timeseries")
@_engine_errors
def read_timeseries(request: Request, req: TimeseriesRead):
    """Read several streams at one epoch as one Arrow stream of ``ts``,
    ``uri``, ``number`` and ``text``.

    Each row's ``uri`` is the requested URI it belongs to, and sets
    ``number`` or ``text`` as its stream's value mode selects. ``limit`` and
    ``order`` apply to each URI, so a URI gets the rows ``GET /timeseries``
    returns for it at that epoch. The URIs travel in the body because a
    query's worth of stream URIs can exceed what a request line holds.
    """
    if req.order not in ("asc", "desc"):
        raise ValueError("order must be 'asc' or 'desc'")
    normalize_value_mode(req.value_mode)
    batches = app.state.manager.timeseries_batches_many(
        req.uris,
        start=req.start_ns if req.start_ns is not None else req.start,
        end=req.end_ns if req.end_ns is not None else req.end,
        epoch=req.epoch,
        after=req.after,
        view=req.view,
        limit=req.limit,
        order=req.order,
        batch_size=request.app.state.read_batch_size,
        value_mode=req.value_mode,
    )
    return _arrow_response(batches)



@app.post("/timeseries_info")
@_engine_errors
def timeseries_info(req: BoundsRequest) -> dict[str, Any]:
    return app.state.manager.timeseries_info_batch(req.uris, view=req.view, epoch=req.epoch, after=req.after)


@app.post("/timeseries_exists")
@_engine_errors
def timeseries_exists(req: TimeseriesInfoRequest) -> dict[str, Any]:
    return {"uris": app.state.manager.timeseries_exists_batch(req.uris, view=req.view, epoch=req.epoch)}


@app.get("/sparql_json")
def sparql_json(query: str, include_dependencies: bool = True, wait_for_fresh: bool = False):
    try:
        serialized = app.state.manager.sparql_json(
            query, include_dependencies=include_dependencies, wait_for_fresh=wait_for_fresh,
        )
        if serialized is not None:
            return _sparql_results_to_rows(serialized)
        result = app.state.manager.sparql_dict(
            query, include_dependencies=include_dependencies, wait_for_fresh=wait_for_fresh,
        )
        return result
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/sparql")
def sparql(
    request: Request,
    query: Annotated[str, Query(description="SPARQL SELECT, ASK, CONSTRUCT, or DESCRIBE query")],
    include_dependencies: bool = True,
    wait_for_fresh: bool = False,
) -> Response:
    """Read-only SPARQL 1.1 Protocol endpoint over Acquirium's derived graph.

    The default dataset is inferred deployment data plus resolved ontology and
    shape triples. ``include_dependencies=false`` omits that closure while retaining
    inferred deployment data. Dataset-selection and update protocol parameters
    are deliberately not exposed by this read-only first version.
    """
    results_format, graph_format = _accepted_sparql_formats(request.headers.get("accept", "*/*"))
    try:
        content, media_type = app.state.manager.sparql_serialized(
            query,
            include_dependencies=include_dependencies,
            wait_for_fresh=wait_for_fresh,
            results_format=results_format,
            graph_format=graph_format,
        )
        return Response(content=content, media_type=media_type)
    except Exception as exc:
        # A GET endpoint accepts only SPARQL Query forms; parser and query
        # failures are request errors under the SPARQL Protocol.
        raise HTTPException(status_code=400, detail=str(exc)) from exc


class SparqlQueryRequest(BaseModel):
    query: str = Field(..., description="SPARQL SELECT/ASK/CONSTRUCT query")
    include_dependencies: bool = Field(True, description="Include ontology/shape triples")
    wait_for_fresh: bool = Field(
        False,
        description="Wait for pending inference; default returns the last complete graph",
    )


@app.post("/sparql_json")
def sparql_json_post(req: SparqlQueryRequest):
    """POST form of /sparql_json: VALUES-heavy queries (e.g. resolved
    traversal edges) exceed URL length limits, so the client posts."""
    try:
        serialized = app.state.manager.sparql_json(
            req.query,
            include_dependencies=req.include_dependencies,
            wait_for_fresh=req.wait_for_fresh,
        )
        if serialized is not None:
            return _sparql_results_to_rows(serialized)
        return app.state.manager.sparql_dict(
            req.query,
            include_dependencies=req.include_dependencies,
            wait_for_fresh=req.wait_for_fresh,
        )
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


class SparqlUpdateRequest(BaseModel):
    update: str = Field(..., description="SPARQL UPDATE (INSERT/DELETE) statement")
    source_id: str = Field(
        min_length=1,
        description="Owner of the data graph to update; use 'plant' for the shared plant model",
    )


@app.post("/sparql_update")
def sparql_update(req: SparqlUpdateRequest) -> dict[str, Any]:
    """Run a SPARQL UPDATE against plant or source-owned data."""
    try:
        return {
            "ok": True,
            **app.state.manager.sparql_update(req.update, source_id=req.source_id),
        }
    except StreamUnavailable as e:
        raise _engine_http_error(e) from e
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.post("/streams/register")
def register_streams(body: list[Any] = Body(...)) -> dict[str, Any]:
    """Register streams as ``encode_streams`` sent them; see ``Manager.register_streams``.

    A conflict or a malformed registration is a 400 and writes nothing.
    """
    from acquirium.registration import decode_streams

    try:
        return {"ok": True, **app.state.manager.register_streams(decode_streams(body))}
    except StreamUnavailable as e:
        raise _engine_http_error(e) from e
    except (ValueError, TypeError) as e:
        raise HTTPException(status_code=400, detail=str(e))


class StreamName(BaseModel):
    """One stream, by ``source_id`` and ``stream_name``, or by ``stream``: a
    stream or point URI, or a name only one stream has."""
    source_id: Optional[str] = None
    stream_name: Optional[str] = None
    stream: Optional[str] = None

    def name(self) -> dict[str, Any]:
        return self.model_dump(include={"source_id", "stream_name", "stream"})


class StreamDeleteRequest(StreamName):
    request_id: Optional[str] = Field(default=None, min_length=1)
    expect: Optional[dict[str, Any]] = None


class StreamUndeleteRequest(StreamName):
    deletion: Optional[str] = None
    request_id: Optional[str] = Field(default=None, min_length=1)


@app.post("/streams/delete/preview")
@_engine_errors
def preview_stream_deletion(req: StreamName) -> dict[str, Any]:
    """What deleting the stream would do. Read-only; the returned
    ``expect`` confirms it (``POST /streams/delete``)."""
    return app.state.manager.preview_stream_deletion(**req.name())


@app.post("/streams/delete")
@_engine_errors
def delete_stream(req: StreamDeleteRequest) -> dict[str, Any]:
    """Delete a source stream and return its deletion record.

    409 ``deletion_preview_stale`` carries a fresh ``preview`` when the graph
    or plan changed since ``expect``; 409 ``stream_identity_changed`` means
    the stream is not the one previewed. A failed step returns the record
    with ``status`` ``failed`` and its ``error``; repeat to resume it.
    """
    return app.state.manager.delete_stream(request_id=req.request_id, expect=req.expect, **req.name())


@app.post("/streams/undelete")
@_engine_errors
def undelete_stream(req: StreamUndeleteRequest) -> dict[str, Any]:
    """Lift a completed deletion so drivers may report the stream again.
    409 ``stale_lifecycle_request`` when ``deletion`` is not the current one."""
    return app.state.manager.undelete_stream(deletion=req.deletion, request_id=req.request_id, **req.name())


@app.get("/streams/deleted")
@_engine_errors
def deleted_streams(source_id: Optional[str] = None, since: Optional[int] = None) -> dict[str, Any]:
    """Deleting, failed and deleted streams, with the lifecycle revision.

    ``since`` adds ``changed``: every deletion record written after that
    revision, undeleted ones included, so a driver can register again the
    streams a deletion and undelete it missed took out of the graph.
    """
    m = app.state.manager
    # The revision is read first, so a transition landing in between shows
    # up again at the next look rather than being skipped.
    revision = m.lifecycle.revision
    out = {"revision": revision, "streams": m.deleted_streams(source_id=source_id)}
    if since is not None:
        _, changed = m.lifecycle.changed(since, source_id=source_id)
        out["changed"] = [record.to_dict() for record in changed]
    return out


@app.get("/resolve_text")
def resolve_text(
    text: str,
    kind: Optional[str] = None,
    top_k: int = 5,
    min_score: float = 0.5,
    context: Optional[list[str]] = Query(None),
) -> dict[str, Any]:
    matches = app.state.manager.resolve_text(
        text=text, kind=kind, top_k=top_k, min_score=min_score, context=context
    )
    return {"matches": matches}


@app.post("/resolve_record")
def resolve_record(req: ResolveRecordRequest) -> dict[str, Any]:
    fields = {f.name: (f.text, f.kind) for f in req.fields}
    matches = app.state.manager.resolve_record(
        fields, top_k=req.top_k, min_score=req.min_score
    )
    return {"matches": matches}






def _parse_dt(value: str | None) -> datetime | None:
    return to_timestamp(value) if value is not None else None


@app.post("/insert_log")
def insert_log(
        property_uri: Optional[str] = None,
        log_timestamp: str = "",
        observation_start: Optional[str] = None,
        observation_end: Optional[str] = None,
        message: str = "",
    ) -> dict[str, Any]:
    try:
        uri = property_uri if property_uri else PLANT_URI
        log_time = to_timestamp(log_timestamp)
        obs_start = _parse_dt(observation_start)
        obs_end = _parse_dt(observation_end)
        log_entry = LogEntry(
            property_uri=uri,
            timestamp=log_time,
            period=TimeIntervalModel(start=obs_start, end=obs_end),
            message=message,
        )
        log.info(f"Inserting log entry: {log_entry}")
        app.state.manager.insert_log(log_entry)
        return {"ok": True}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.get("/query_logs", response_model=list[LogEntry])
def query_logs(
        property_uri: Optional[str] = None,
        log_time_start: Optional[str] = None,
        log_time_end: Optional[str] = None,
        observation_start: Optional[str] = None,
        observation_end: Optional[str] = None,
    ) -> list[LogEntry]:
    try:
        log_time_interval = None
        if log_time_start is not None or log_time_end is not None:
            log_time_interval = TimeIntervalModel(
                start=_parse_dt(log_time_start) if log_time_start is not None else None,
                end=_parse_dt(log_time_end) if log_time_end is not None else None,
            )
        obs_time_interval = None
        if observation_start is not None or observation_end is not None:
            obs_time_interval = TimeIntervalModel(
                start=_parse_dt(observation_start) if observation_start is not None else None,
                end=_parse_dt(observation_end) if observation_end is not None else None,
            )
        uri = property_uri if property_uri else PLANT_URI
        logs = app.state.manager.query_logs(
            property_uri=uri,
            log_time_interval=log_time_interval,
            obs_time_interval=obs_time_interval,
        )
        return logs
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.delete("/delete_logs")
def delete_logs(
        property_uri: Optional[str] = None,
    ) -> dict[str, Any]:
    try:
        uri = property_uri if property_uri else PLANT_URI
        if app.state.manager.delete_logs(uri):
            return {"ok": True}
        else:
            raise HTTPException(status_code=500, detail="Failed to delete logs")
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


# -------------------- Unit conversion --------------------

class ResolveUnitRequest(BaseModel):
    identifier: str = Field(..., description="Unit URI, label, symbol, or UCUM code")

class ConversionFactorsRequest(BaseModel):
    from_unit: str = Field(..., description="Source unit identifier")
    to_unit: str = Field(..., description="Target unit identifier")


class ResolveConversionRequest(BaseModel):
    from_unit: str = Field(..., description="Source unit: URI or free text")
    to_unit: str = Field(..., description="Target unit: URI or free text")
    top_k: int = Field(5, description="Candidates considered per side")
    min_score: float = Field(0.5, description="Minimum resolver score")


@app.post("/resolve_conversion")
def resolve_conversion(req: ResolveConversionRequest) -> dict[str, Any]:
    try:
        return app.state.manager.resolve_conversion_info(
            req.from_unit, req.to_unit, top_k=req.top_k, min_score=req.min_score
        )
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/resolve_unit")
def resolve_unit(req: ResolveUnitRequest) -> dict[str, Any]:
    try:
        return app.state.manager.resolve_unit_info(req.identifier)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/conversion_factors")
def conversion_factors(req: ConversionFactorsRequest) -> dict[str, Any]:
    try:
        return app.state.manager.get_conversion_factors(req.from_unit, req.to_unit)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


def _server_memory():
    """Report this process alone. getrusage reports bytes on macOS and KiB on Linux."""
    import psutil

    try:
        import resource
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        peak_bytes = int(peak if sys.platform == "darwin" else peak * 1024)
    except ImportError:
        peak_bytes = None
    try:
        current = psutil.Process().memory_info().rss
    except psutil.Error:
        current = None
    return {"pid": os.getpid(), "rss_bytes": current, "peak_rss_bytes": peak_bytes}


def _descendant_memory():
    """Sample workers and other descendants independently as they come and go."""
    import psutil

    try:
        children = psutil.Process().children(recursive=True)
    except psutil.Error:
        return None
    samples = []
    for child in children:
        try:
            samples.append({"pid": child.pid, "rss_bytes": child.memory_info().rss})
        except psutil.NoSuchProcess:
            continue
        except psutil.AccessDenied:
            samples.append({"pid": child.pid, "rss_bytes": None})
    return samples


def _actor_status():
    """Include failed setups even when no child reached the running state."""
    rows = app.state.actors.status()
    failures = {row["name"]: row["status"] for row in rows if row["status"].startswith("failed")}
    return dict(running=[row["name"] for row in rows if row["status"] == "running"],
                stopped=[row["name"] for row in rows if row["status"] != "running"],
                failed=sorted(failures), failures=failures)


def _startup_summary():
    """Keep installation results, bindings and declaration files out of status."""
    state = app.state.startup
    return {key: state[key] for key in ("installed", "resolved", "error", "failed_drivers") if key in state}


@app.get("/status")
def operational_status():
    """One round trip, with independent samples of each component."""
    from acquirium.operations import observe

    return observe(dict(
        uptime=lambda: time.monotonic() - app.state.started,
        engine=lambda: app.state.manager.core.engine.status(),
        memory=lambda: dict(server=_server_memory(), descendants=_descendant_memory()),
        transforms=lambda: app.state.manager.transforms.list(),
        drivers=lambda: [{key: value for key, value in row.items() if key != "spec"}
                         for row in app.state.drivers.list_drivers()],
        actors=_actor_status,
        startup=_startup_summary,
    ))


@app.get("/diagnostics")
def diagnostics():
    """Collect environment facts and one operational sample for doctor.

    Retain the engine and memory projections for existing diagnostic clients.
    """
    sample = operational_status()
    engine = sample["engine"] or {}
    return {
        "versions": {"acquirium": _ACQUIRIUM_VERSION, "escapement": package_version("escapement-db")},
        "environment": environment(),
        "storage": {"layout": engine.get("layout")},
        "resources": app.state.manager.resources,
        "memory": sample["memory"],
        "engine": {key: engine.get(key) for key in (
            "fault", "evaluator_fault", "upkeep_fault", "prune_fault", "pending", "backfilling")},
        "observation": sample,
    }
