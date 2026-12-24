from __future__ import annotations

"""acquirium CLI

Subcommands:

  acquirium server [--config FILE] [--host HOST] [--port PORT] [--reload]
      Start the Acquirium FastAPI server. [[drivers]] listed in the config
      are started as child processes that connect back over the API, then
      the [[transforms]] it lists are installed.

      Set ``[server] enabled = false`` in the config to submit the
      [[drivers]] to the remote Acquirium instance declared in the
      ``[driver]`` section (server_url / server_port) instead.

  acquirium driver start CONFIG    Submit the config's [[drivers]] to a server.
  acquirium driver list            List drivers running on a server.
  acquirium driver stop --name X   Stop a running driver.
  acquirium reload [--dry-run]     Install the server config's [[transforms]], or preview them.
  acquirium transform list         List installed transforms and instance status.
  acquirium transform inspect NAME Inspect instances, bindings, settings, and progress.
  acquirium config init [PATH]     Write a starter acquirium.toml.
"""

from collections import Counter
import inspect
import math
import json
import os
import signal
from contextlib import contextmanager
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Iterator, Optional

import click
from typer.core import TyperCommand
import typer

from acquirium.Server.config import (
    DEFAULT_LOCAL_CONFIG,
    load_config,
    load_local_config,
)

if TYPE_CHECKING:
    from acquirium.Drivers.Driver import Driver

app = typer.Typer(
    name="acquirium",
    help="Acquirium CLI — run the server and manage drivers and transforms.",
    add_completion=False,
)


def _print_version(value: bool) -> None:
    """``--version``: the installed package versions, read from local metadata
    only, so it works offline and never starts or contacts a server."""
    if not value:
        return
    import platform

    from acquirium.internals.versions import package_version

    escapement = package_version("escapement-db") or "not installed"
    typer.echo(f"acquirium {package_version('acquirium') or 'unknown'} "
               f"(escapement-db {escapement}, Python {platform.python_version()})")
    raise typer.Exit()


@app.callback()
def _root(
    version: Annotated[bool, typer.Option(
        "--version", is_eager=True, callback=_print_version,
        help="Print the installed Acquirium, Escapement and Python versions and exit.")] = False,
) -> None:
    """Keep Typer in multi-command mode so `acquirium server ...` works
    even when `server` is the only registered subcommand."""


# ---------------------------------------------------------------------------
# Driver import helpers
# ---------------------------------------------------------------------------

def _import_driver_class(
    driver_spec: str, *, base_dir: Path | None = None
) -> type[Driver]:
    """Resolve a ``path/to/file.py:ClassName`` or ``my.module:ClassName`` spec to a Driver subclass.

    Loads with ``load_target``: a file spec's directory is searched after
    installed modules, so the file's sibling modules resolve.

    Raises ``ValueError`` on any resolution failure so callers in background
    threads see a real exception rather than a silent ``SystemExit``.
    """
    from acquirium.Drivers.Driver import Driver as _Driver

    if ":" not in driver_spec:
        raise ValueError(
            f"driver spec must include a class name (e.g. my_driver.py:MyDriver), got {driver_spec!r}"
        )

    from acquirium.Server.config import load_target

    class_name = driver_spec.rsplit(":", 1)[1]
    cls = load_target(driver_spec, base_dir=base_dir, reload_modules=False)
    if not (inspect.isclass(cls) and issubclass(cls, _Driver) and cls is not _Driver):
        raise ValueError(f"'{class_name}' is not a Driver subclass")
    return cls


def _driver_connect_cfg(
    driver_cfg: dict,
    *,
    fallback_host: str = "127.0.0.1",
    fallback_port: int = 8000,
) -> tuple[str, int, bool, float]:
    """Return (host, port, use_ssl, interval) from a [driver] config dict."""
    host = driver_cfg.get("server_url", fallback_host)
    # 0.0.0.0 is a bind address, not a connectable host. 127.0.0.1 rather than
    # "localhost": see AcquiriumClient (issue #85).
    if host == "0.0.0.0":
        host = "127.0.0.1"
    port = int(driver_cfg.get("server_port", fallback_port))
    use_ssl = driver_cfg.get("use_ssl", False)
    interval = float(driver_cfg.get("interval", 10.0))
    return host, port, use_ssl, interval


def _sigterm_as_keyboard_interrupt(*_) -> None:
    raise KeyboardInterrupt


# ---------------------------------------------------------------------------
# Remote driver management (drivers run as processes on the server)
# ---------------------------------------------------------------------------

def _server_base_url(
    cfg: dict,
    server_url: Optional[str] = None,
    server_port: Optional[int] = None,
) -> str:
    """Build the server base URL from CLI options, falling back to the config."""
    host, port, use_ssl = _config_server_address(cfg)
    host = server_url or host
    port = server_port or port
    return f"{'https' if use_ssl else 'http'}://{host}:{port}"


def _config_server_address(cfg: dict) -> tuple[str, int, bool]:
    """Where the server of a config is reached: (host, port, use_ssl).

    ``[driver] server_url`` / ``server_port`` win. Without them the address
    the server listens on, ``[server] host`` / ``port``, is used, so a config
    that only sets ``[server] port`` reaches its own server.
    """
    server_cfg = cfg.get("server", {})
    host, port, use_ssl, _ = _driver_connect_cfg(
        cfg.get("driver", {}),
        fallback_host=server_cfg.get("host") or "127.0.0.1",
        # port 0 asks for any free port, which cannot be known from the file
        fallback_port=int(server_cfg.get("port") or 8000),
    )
    return host, port, use_ssl


def _push_drivers_to_server(
    cfg: dict,
    server_url: Optional[str] = None,
    server_port: Optional[int] = None,
) -> None:
    """Submit every [[drivers]] entry in cfg to the server's /drivers/start.

    The server runs each driver spec in its own process, so file based
    specs must resolve on the server host.
    """
    import requests

    base = _server_base_url(cfg, server_url, server_port)
    entries = cfg.get("drivers", [])
    if not entries:
        typer.echo("No [[drivers]] entries in config; nothing to start.", err=True)
        raise typer.Exit(1)

    driver_cfg = cfg.get("driver", {})
    failures = 0
    for entry in entries:
        spec = entry.get("spec")
        if not spec:
            typer.echo("Warning: [[drivers]] entry missing 'spec'; skipping", err=True)
            continue
        overrides = {k: v for k, v in entry.items() if k not in ("spec", "name")}
        merged = {**cfg, "driver": {**driver_cfg, **overrides}}
        interval = float(overrides.get("interval", driver_cfg.get("interval", 10.0)))
        payload = {
            "spec": spec,
            "name": entry.get("name"),
            "interval": interval,
            "config": merged,
        }
        try:
            # Driver setup runs inside this request (WaterTAP builds can be
            # slow), hence the long timeout. default=str keeps TOML dates
            # JSON-serializable.
            resp = requests.post(
                f"{base}/drivers/start",
                data=json.dumps(payload, default=str),
                headers={"Content-Type": "application/json"},
                timeout=600,
            )
        except requests.RequestException as exc:
            typer.echo(f"Driver {spec} failed: could not reach server at {base}: {exc}", err=True)
            failures += 1
            continue
        if resp.ok:
            info = resp.json().get("driver", {})
            typer.echo(f"Started driver '{info.get('name')}' ({spec}, interval={info.get('interval')}s)")
        else:
            detail = resp.json().get("detail", resp.text) if resp.text else resp.reason
            typer.echo(f"Driver {spec} failed to start: {detail}", err=True)
            failures += 1

    if failures:
        raise typer.Exit(1)


driver_app = typer.Typer(help="Manage drivers running on an Acquirium server.", add_completion=False)
app.add_typer(driver_app, name="driver")

_ServerUrlOpt = Annotated[Optional[str], typer.Option("--server-url", help="Server host (default: driver.server_url, else server.host, else 127.0.0.1)")]
_ServerPortOpt = Annotated[Optional[int], typer.Option("--server-port", help="Server port (default: driver.server_port, else server.port, else 8000)")]


@driver_app.command("start")
def driver_start(
    config: Annotated[Path, typer.Argument(help="Path to acquirium.toml with configured drivers")],
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Start the drivers declared in the config on the server and exit."""
    cfg = load_config(config).data
    _push_drivers_to_server(cfg, server_url, server_port)


def _driver_read(config, server_url, server_port, path, **params):
    """Read one driver document with the same client as status and doctor."""
    from acquirium.Client.client import get_json
    client = _server_client(config, server_url, server_port)
    try:
        return _stream_call(client, get_json, client, path, params=params)
    finally:
        client._http.close()


@driver_app.command("list")
def driver_list(
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """List drivers running on the server."""
    report = _driver_read(config, server_url, server_port, "/drivers/list")
    drivers = report.get("drivers", [])
    if not drivers:
        typer.echo("No drivers running.")
        return
    name_w = max(len(d["name"]) for d in drivers)
    for d in drivers:
        typer.echo(
            f"{d['name']:<{name_w}}  {d['status']:<8}  interval={d['interval']}s  "
            f"started={d['started_at']}  spec={d['spec']}"
        )


    warned = [d["name"] for d in drivers if d.get("unit_warnings")]
    if warned:
        typer.echo(f"{', '.join(warned)} keep corrected units. See acquirium driver inspect NAME.")


@driver_app.command("inspect")
def driver_inspect(
    name: str,
    as_json: Annotated[bool, typer.Option("--json", help="Show the complete driver report")] = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c")] = None,
    server_url: _ServerUrlOpt = None, server_port: _ServerPortOpt = None,
) -> None:
    """Show one driver's process, sources and latest collection and delivery activity."""
    from acquirium.views import driver_inspection

    driver = _driver_read(config, server_url, server_port, "/drivers/inspect", name=name)["driver"]
    typer.echo(json.dumps(driver, indent=2) if as_json else "\n".join(driver_inspection(driver)))


@driver_app.command("stop")
def driver_stop(
    name: Annotated[str, typer.Option("--name", help="Driver name as shown by 'acquirium driver list'")],
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Stop a running driver by name."""
    import requests

    cfg = load_config(config).data
    base = _server_base_url(cfg, server_url, server_port)
    try:
        resp = requests.post(f"{base}/drivers/stop", json={"name": name}, timeout=60)
    except requests.RequestException as exc:
        typer.echo(f"Could not reach server at {base}: {exc}", err=True)
        raise typer.Exit(1)
    if resp.ok:
        typer.echo(f"Stopped driver '{name}'")
    else:
        detail = resp.json().get("detail", resp.text) if resp.text else resp.reason
        typer.echo(f"Failed to stop driver '{name}': {detail}", err=True)
        raise typer.Exit(1)


_LinesOpt = Annotated[int, typer.Option("--lines", "-n", help="How many of the last lines to show")]
_FollowOpt = Annotated[bool, typer.Option("--follow", "-f", help="Keep printing new lines until Ctrl-C")]


def _print_log(client, kind: str, name: str, lines: int, follow: bool) -> None:
    """Print a child process's log from the server, optionally following it."""
    import time

    import requests

    offset = None
    try:
        while True:
            try:
                result = client.child_log(kind, name, lines=lines, offset=offset)
            except requests.RequestException as error:
                typer.echo(f"Could not read the log of {kind} '{name}' at {client.base_url}: "
                           f"{getattr(error, 'detail', error)}", err=True)
                raise typer.Exit(1)
            typer.echo(result["text"], nl=False)
            if not follow:
                return
            offset = result["offset"]
            time.sleep(1)
    except KeyboardInterrupt:
        pass


@driver_app.command("logs")
def driver_logs(
    name: Annotated[str, typer.Argument(help="Driver name as shown by 'acquirium driver list'")],
    lines: _LinesOpt = 100,
    follow: _FollowOpt = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Show a driver process's log, including after it stopped or crashed."""
    _print_log(_server_client(config, server_url, server_port), "driver", name, lines, follow)


# ---------------------------------------------------------------------------
# transform subcommand
# ---------------------------------------------------------------------------

transform_app = typer.Typer(help="Inspect the transforms installed on an Acquirium server.", add_completion=False)
app.add_typer(transform_app, name="transform")


def _server_client(config: Optional[Path], server_url: Optional[str], server_port: Optional[int]):
    """A client of the server the CLI options or the configuration name."""
    from acquirium.Client.client import AcquiriumClient

    host, port, use_ssl = _config_server_address(load_config(config).data)
    return AcquiriumClient(server_url or host, server_port or port, use_ssl)


def _read_transforms(client, name: str | None = None, **filters) -> dict:
    """Fetch deployment inspection data, exiting with a CLI error on failure."""
    import requests

    try:
        return client.list_transforms() if name is None else client.inspect_transform(name, **filters)
    except requests.HTTPError as error:
        if error.response.status_code == 404 and name is not None:
            typer.echo(f"Unknown transform {name!r} at {client.base_url}", err=True)
            raise typer.Exit(1)
        typer.echo(f"Could not inspect transforms at {client.base_url}: {error.detail}", err=True)
        raise typer.Exit(1)
    except (requests.RequestException, ValueError) as error:
        typer.echo(f"Could not inspect transforms at {client.base_url}: {error}", err=True)
        raise typer.Exit(1)


_WATCH_SECONDS = 2.0
_WatchOpt = Annotated[bool, typer.Option(
    "--watch", help="Refresh this view until Ctrl+C.")]
_IntervalOpt = Annotated[Optional[float], typer.Option(
    "--interval", "-n", metavar="SECONDS", help="Delay between --watch refreshes in seconds (default 2).")]


def _watch_interval(watch: bool, interval: float | None) -> float:
    """Validate the viewer delay before opening a server connection."""
    if interval is None:
        return _WATCH_SECONDS
    if not watch:
        raise typer.BadParameter("requires --watch", param_hint="--interval")
    if not math.isfinite(interval) or interval <= 0:
        raise typer.BadParameter("expected a positive finite number of seconds", param_hint="--interval")
    return interval


def _watch(read, *, interval, bounds=False, render=None):
    """Show the first frame immediately and wait after each completed refresh.

    The viewer only reads inspections, so stopping it leaves the server's
    calculations running. Progress is what this viewer has seen
    (``views.Progress``) and is forgotten when it stops.
    """
    import time

    from acquirium.views import Progress, transform_status

    progress = Progress()
    clear = "\x1b[2J\x1b[H" if os.isatty(1) else ""
    try:
        while True:
            frame = render(read()) if render else transform_status(read(), progress, time.monotonic(),
                                     interval=interval, bounds=bounds)
            typer.echo(clear + "\n".join(frame) + ("" if clear else "\n"))
            time.sleep(interval)
    except KeyboardInterrupt:
        typer.echo("")


@transform_app.command("list")
def transform_list(
    as_json: Annotated[bool, typer.Option("--json", help="Print the raw result document")] = False,
    watch: _WatchOpt = False,
    interval: _IntervalOpt = None,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """List installed transforms, including transforms with waiting instances or planning errors.

    With --watch, refresh counts by state. Use inspect for individual scopes.
    """
    interval = _watch_interval(watch, interval)
    client = _server_client(config, server_url, server_port)
    if watch:
        try:
            _watch(lambda: _read_transforms(client)["transforms"], interval=interval)
        finally:
            client._http.close()
        return
    result = _read_transforms(client)
    if as_json:
        typer.echo(json.dumps(result, indent=2))
        return
    if not result["transforms"]:
        typer.echo("No transforms installed.")
    if result["transforms"]:
        from acquirium.views import summary_table
        typer.echo("\n".join(summary_table(result["transforms"])))


@transform_app.command("inspect")
def transform_inspect(
    name: Annotated[str, typer.Argument(help="Installed transform name, as shown by 'transform list'")],
    scope: Optional[str] = None,
    status: Optional[str] = None,
    as_json: Annotated[bool, typer.Option("--json", help="Print the raw result document")] = False,
    watch: _WatchOpt = False,
    interval: _IntervalOpt = None,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Show each instance's bindings, the stage each input reads, settings, and progress.

    With --watch, show the transform's instances with their activity
    bounds, status, next unbuilt window and observed progress.
    """
    interval = _watch_interval(watch, interval)
    client = _server_client(config, server_url, server_port)
    filters = {k: v for k, v in dict(scope=scope, status=status).items() if v is not None}
    if watch:
        try:
            _watch(lambda: [_read_transforms(client, name, definition=False, **filters)["transform"]],
                   interval=interval, bounds=True)
        finally:
            client._http.close()
        return
    result = _read_transforms(client, name, **filters)
    if as_json:
        typer.echo(json.dumps(result, indent=2))
        return
    typer.echo(json.dumps(result["transform"], indent=2))


def _pause_call(client, call, name: str, **kwargs) -> dict:
    """``call(name)`` on the server, exiting with a CLI error on failure."""
    import requests

    try:
        return call(name, **kwargs)
    except requests.HTTPError as error:
        if error.response.status_code == 404:
            typer.echo(f"Unknown transform {name!r} at {client.base_url}", err=True)
        else:
            typer.echo(f"Error: {getattr(error, 'detail', error)}", err=True)
        raise typer.Exit(1)
    except requests.RequestException as error:
        typer.echo(f"Could not reach {client.base_url}: {error}", err=True)
        raise typer.Exit(1)


@transform_app.command("pause")
def transform_pause(
    name: Annotated[str, typer.Argument(help="Installed transform name, as shown by 'transform list'")],
    wait: Annotated[bool, typer.Option(
        "--wait", help="Return once work that was evaluating it has published.")] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the raw result document")] = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Stop evaluating a transform, every scope of it, until `transform resume`.

    Returns once the pause is stored, which survives restarts and reloads.
    Work already evaluating the transform finishes and publishes first
    ("pausing"); --wait waits for that ("paused"). Writes are still
    accepted: the transform and those reading it fall behind and catch up
    when it is resumed.
    """
    client = _server_client(config, server_url, server_port)
    try:
        status = _pause_call(client, client.pause, name, wait=wait)
    except KeyboardInterrupt:
        typer.echo(f"\nStopped waiting; {name} stays paused.")
        return
    if as_json:
        typer.echo(json.dumps(status, indent=2))
        return
    typer.echo(f"{name}: {status['state']} since epoch {status['since']}")
    if status["state"] == "pausing":
        typer.echo("Work in progress is finishing; `acquirium transform pause --wait` waits for it.")


@transform_app.command("resume")
def transform_resume(
    name: Annotated[str, typer.Argument(help="Installed transform name, as shown by 'transform list'")],
    as_json: Annotated[bool, typer.Option("--json", help="Print the raw result document")] = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Evaluate a paused transform again: it catches up on every write made
    while it was paused, and its readers after it. Returns at once;
    `transform list --watch` follows the catch-up."""
    client = _server_client(config, server_url, server_port)
    status = _pause_call(client, client.resume, name)
    if as_json:
        typer.echo(json.dumps(status, indent=2))
        return
    typer.echo(f"{name}: {status['state']}")


def _stream_call(client, call, *args, **kwargs):
    """Run a server request, exiting with the server's message on failure."""
    import requests

    try:
        return call(*args, **kwargs)
    except (ValueError, requests.HTTPError) as error:
        typer.echo(f"Error: {getattr(error, 'detail', error)}", err=True)
        raise typer.Exit(1)
    except requests.RequestException as error:
        typer.echo(f"Could not reach the server at {client.base_url}: {error}", err=True)
        raise typer.Exit(1)


def _recompute_status(client, status: dict, as_json: bool) -> None:
    from acquirium.views import recompute_status

    typer.echo(json.dumps(status, indent=2) if as_json else "\n".join(recompute_status(status)))
    if status["state"] == "failed":
        raise typer.Exit(1)


class _RangePairs(TyperCommand):
    """A command whose ``--range`` takes two values each time it is given:
    Typer cannot declare a repeated option of pairs, which click can."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        for param in self.params:
            if param.name == "range_":
                param.nargs = 2
                param.type = click.Tuple([str, str])


@transform_app.command("recompute", cls=_RangePairs)
def transform_recompute(
    name: Annotated[str, typer.Argument(help="Installed transform name, as shown by 'transform list'")],
    scope: Annotated[Optional[list[str]], typer.Option(
        "--scope", help="Scope to recompute; repeat for several. Default: every instance.")] = None,
    range_: Annotated[Optional[list[str]], typer.Option(
        "--range", metavar="START END",
        help="ISO datetimes or nanoseconds, start included and end excluded; '-' for no bound. "
             "Repeat for several. Default: all history.")] = None,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Show the preview only.")] = False,
    yes: Annotated[bool, typer.Option("--yes", "-y", help="Recompute without asking.")] = False,
    wait: Annotated[bool, typer.Option("--wait", help="Wait for it to finish and show the result.")] = False,
    verbose: Annotated[bool, typer.Option("--verbose", help="List every instance, its ranges and what it depends on.")] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print raw result documents")] = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Evaluate a transform's windows again over time ranges, whether or not
    their inputs changed: after its code or environment changed, say.

    Shows what would be evaluated, then asks: the windows evaluated again,
    and apart from them what the transforms downstream may evaluate where
    the results change (--verbose lists every instance and range). If the graph or the transforms
    change while you read the preview, the new preview is shown and asked
    again; if an instance it showed was removed or replaced, nothing is
    recomputed. Prints the request ID; `transform recompute-status ID` follows it,
    and --wait waits here. Downstream transforms recalculate where outputs
    change.
    """
    import uuid

    from acquirium.Client.client import RecomputePreviewStale
    from acquirium.views import recompute_preview

    if dry_run and yes:
        typer.echo("Pass --dry-run or --yes, not both.", err=True)
        raise typer.Exit(2)
    ranges = _recompute_ranges(range_)
    client = _server_client(config, server_url, server_port)
    # One ID for every confirmation of this run: a resend after a lost
    # reply returns the same request instead of starting another.
    request_id = uuid.uuid4().hex
    if not yes:
        preview = _stream_call(client, client.preview_recompute, name, scope, ranges)
        while True:
            typer.echo(json.dumps(preview, indent=2) if as_json else "\n".join(recompute_preview(preview, verbose)))
            if dry_run:
                return
            if not typer.confirm("\nRecompute these windows?", default=False):
                typer.echo("Nothing was recomputed.")
                return
            try:
                handle = client.recompute(name, scope, ranges, request_id=request_id,
                                          expect=preview["expect"])
                break
            except RecomputePreviewStale as stale:
                typer.echo("\nThe graph or the transforms changed since this preview. Review it again:\n")
                preview = stale.preview
            except Exception as error:
                typer.echo(f"Error: {getattr(error, 'detail', error)}", err=True)
                raise typer.Exit(1)
    else:
        handle = _stream_call(client, client.recompute, name, scope, ranges, request_id=request_id)
    if not wait:
        status = handle.status()
        if as_json:
            typer.echo(json.dumps(status, indent=2))
        else:
            typer.echo(f"Recomputation {request_id} admitted. Follow it with "
                       f"`acquirium transform recompute-status {request_id}`.")
        return
    _recompute_wait(client, handle, as_json)


def _recompute_ranges(pairs) -> Optional[list[tuple]]:
    """``--range`` pairs as ``(start, end)``, ``-`` for no bound and integers
    as nanoseconds."""
    if not pairs:
        return None

    def bound(text):
        if text == "-":
            return None
        return int(text) if text.lstrip("-").isdigit() else text
    return [(bound(start), bound(end)) for start, end in pairs]


def _recompute_wait(client, handle, as_json: bool) -> None:
    from acquirium.Client.client import RecomputationFailed

    try:
        status = handle.wait()
    except RecomputationFailed as failed:
        _recompute_status(client, failed.status, as_json)
        return
    except KeyboardInterrupt:
        typer.echo(f"\nStopped waiting; the recomputation goes on. "
                   f"`acquirium transform recompute-status {handle.request_id}` follows it.")
        return
    _recompute_status(client, status, as_json)


@transform_app.command("recompute-status")
def transform_recompute_status(
    request_id: Annotated[str, typer.Argument(help="The request ID `transform recompute` printed")],
    wait: Annotated[bool, typer.Option("--wait", help="Wait for it to finish.")] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the raw result document")] = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Show a recomputation's progress: per scope, the windows done, the
    ranges left, and anything superseded, skipped or held by a failure."""
    client = _server_client(config, server_url, server_port)
    handle = _stream_call(client, client.recomputation, request_id)
    if wait:
        _recompute_wait(client, handle, as_json)
        return
    _recompute_status(client, _stream_call(client, handle.status), as_json)


# ---------------------------------------------------------------------------
# actor subcommand
# ---------------------------------------------------------------------------

actor_app = typer.Typer(help="Inspect the actors running on an Acquirium server.", add_completion=False)
app.add_typer(actor_app, name="actor")


@actor_app.command("list")
def actor_list(
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """List the configured actors and their processes. 'acquirium reload' restarts any that are not running."""
    import requests

    client = _server_client(config, server_url, server_port)
    try:
        actors = client.list_actors()
    except requests.RequestException as error:
        typer.echo(f"Could not list actors at {client.base_url}: {getattr(error, 'detail', error)}", err=True)
        raise typer.Exit(1)
    if not actors:
        typer.echo("No actors configured.")
        return
    width = max(len(actor["name"]) for actor in actors)
    for actor in actors:
        process = f"  pid={actor['pid']}  started={actor['started_at']}" if "pid" in actor else ""
        typer.echo(f"{actor['name']:<{width}}  {actor['status']}{process}")


@actor_app.command("logs")
def actor_logs(
    name: Annotated[str, typer.Argument(help="Actor name as shown by 'acquirium actor list'")],
    lines: _LinesOpt = 100,
    follow: _FollowOpt = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Show an actor process's log, including after it crashed."""
    _print_log(_server_client(config, server_url, server_port), "actor", name, lines, follow)


# ---------------------------------------------------------------------------
# stream subcommand
# ---------------------------------------------------------------------------

stream_app = typer.Typer(help="Delete, undelete and list source streams.", add_completion=False)
app.add_typer(stream_app, name="stream")

_StreamArg = Annotated[str, typer.Argument(
    help="Stream name, stream URI, or a point URI with one stream")]
_SourceOpt = Annotated[Optional[str], typer.Option(
    "--source", help="Source ID; needed when several sources have a stream of that name")]


def _stream_name(name: str, source: Optional[str]) -> dict:
    """How the server names one stream for ``Deletions.resolve``."""
    return {"source_id": source, "stream_name": name} if source is not None else {"stream": name}


def _stream_call(client, call, *args, **kwargs):
    """Run a stream lifecycle request, exiting with the server's message on failure."""
    import requests

    try:
        return call(*args, **kwargs)
    except requests.HTTPError as error:
        typer.echo(f"Error: {getattr(error, 'detail', error)}", err=True)
        raise typer.Exit(1)
    except requests.RequestException as error:
        typer.echo(f"Could not reach the server at {client.base_url}: {error}", err=True)
        raise typer.Exit(1)


@stream_app.command("delete")
def stream_delete(
    name: _StreamArg,
    source: _SourceOpt = None,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Show the preview only.")] = False,
    yes: Annotated[bool, typer.Option("--yes", "-y", help="Delete without asking, with the impact at the time.")] = False,
    verbose: Annotated[bool, typer.Option("--verbose", help="List every instance, its ranges and what it depends on.")] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print raw result documents")] = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Delete a source stream: its registration and readings.

    Shows what the deletion would remove and which transforms it affects,
    then asks before deleting. If the graph or the transforms change while
    you read the preview, the new preview is shown and asked again. Current
    queries lose the stream at once; drivers stop reporting it until
    `acquirium stream undelete`. Running this again resumes a deletion that
    failed.
    """
    import uuid

    from acquirium.Client.client import DeletionPreviewStale, StreamIdentityChanged
    from acquirium.views import deletion_preview

    if dry_run and yes:
        typer.echo("Pass --dry-run or --yes, not both.", err=True)
        raise typer.Exit(2)
    client = _server_client(config, server_url, server_port)
    stream = _stream_name(name, source)
    # One ID for every confirmation of this run: a resend after a lost
    # reply returns the same deletion instead of starting another.
    request_id = uuid.uuid4().hex
    if not yes:
        preview = _stream_call(client, client.preview_stream_deletion, **stream)
        while True:
            typer.echo(json.dumps(preview, indent=2) if as_json else "\n".join(deletion_preview(preview, verbose)))
            if dry_run:
                return
            if not typer.confirm("\nDelete this stream?", default=False):
                typer.echo("Nothing was deleted.")
                return
            try:
                record = client.delete_stream(**stream, request_id=request_id, expect=preview["expect"])
                break
            except DeletionPreviewStale as stale:
                typer.echo("\nThe graph or the transforms changed since this preview. Review it again:\n")
                preview = stale.preview
            except StreamIdentityChanged as error:
                typer.echo(f"Error: {error.detail}", err=True)
                raise typer.Exit(1)
            except Exception as error:
                typer.echo(f"Error: {getattr(error, 'detail', error)}", err=True)
                raise typer.Exit(1)
    else:
        record = _stream_call(client, client.delete_stream, **stream, request_id=request_id)
    if as_json:
        typer.echo(json.dumps(record, indent=2))
    label = f"{record['source_id']}/{record['stream_name']}"
    if record["status"] == "failed":
        typer.echo(f"Deleting {label} stopped after {record['step']}: {record['error']}\n"
                   "The stream stays blocked. Run the same command to resume.", err=True)
        raise typer.Exit(1)
    if not as_json:
        typer.echo(f"Deleted {label}. Drivers skip it until "
                   f"`acquirium stream undelete {record['stream_name']} --source {record['source_id']}`.")


@stream_app.command("undelete")
def stream_undelete(
    name: _StreamArg,
    source: _SourceOpt = None,
    as_json: Annotated[bool, typer.Option("--json", help="Print the raw result document")] = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Let drivers report a deleted stream again.

    Restores nothing: the stream starts empty when a driver registers and
    writes it again, and observations skipped meanwhile are not replayed.
    Running drivers resume on their next check, without a restart.
    """
    client = _server_client(config, server_url, server_port)
    stream = _stream_name(name, source)
    listed = _stream_call(client, client.deleted_streams, source)["streams"]
    if source is None:
        matching = [r for r in listed if name in (r["stream_name"], r["stream_uri"])]
    else:
        matching = [r for r in listed if r["stream_name"] == name]
    # Name the deletion being lifted, so a later deletion is never lifted by this call.
    deletion = matching[0]["request_id"] if len(matching) == 1 else None
    record = _stream_call(client, client.undelete_stream, **stream, deletion=deletion)
    if as_json:
        typer.echo(json.dumps(record, indent=2))
    else:
        typer.echo(f"Undeleted {record['source_id']}/{record['stream_name']}; "
                   "drivers may register and report it again, starting empty.")


@stream_app.command("list")
def stream_list(
    deleted: Annotated[bool, typer.Option("--deleted", help="List deleting, failed and deleted streams")] = False,
    source: _SourceOpt = None,
    as_json: Annotated[bool, typer.Option("--json", help="Print the raw result document")] = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """List deleted streams: Deleting, Failed (with the reason) and Deleted."""
    from acquirium.views import deleted_streams

    if not deleted:
        typer.echo("Only `acquirium stream list --deleted` is available; query registered "
                   "streams through the Python client.", err=True)
        raise typer.Exit(2)
    client = _server_client(config, server_url, server_port)
    result = _stream_call(client, client.deleted_streams, source)
    typer.echo(json.dumps(result, indent=2) if as_json else "\n".join(deleted_streams(result["streams"])))


@app.command("reload")
def reload_command(
    wait: Annotated[bool, typer.Option("--wait", help="Wait for affected calculations.")] = False,
    timeout: Annotated[Optional[float], typer.Option("--timeout", help="Seconds to wait for calculations.")] = None,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Report what installing would change.")] = False,
    allow_replacement: Annotated[bool, typer.Option(
        "--allow-replacement",
        help="Replace transforms and actors installed from another configuration entry, for this reload only.",
    )] = False,
    verbose: Annotated[bool, typer.Option("--verbose", help="List every instance, its ranges and what it depends on.")] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the raw result document")] = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Install the transforms and actors in the server configuration.

    Entries removed from the configuration are uninstalled. Use --dry-run
    to see, before installing, which instances would be recalculated or
    retracted and why, over which time ranges and at most how much work,
    and apart from that, what the instances downstream may recalculate as
    a result (--verbose lists every instance and range). Nothing is
    calculated for a dry run.

    A transform or actor already installed from another file or target is
    a declaration conflict: the reload is refused and nothing changes.
    --allow-replacement accepts this reload's replacements.
    """
    import requests

    import math
    from acquirium.Client.client import ReloadError
    from acquirium.views import declaration_conflicts, deployment_error

    if wait and dry_run:
        raise typer.BadParameter("--wait cannot be used with --dry-run")
    if timeout is not None and (not wait or not math.isfinite(timeout) or timeout < 0):
        raise typer.BadParameter("--timeout requires --wait and a nonnegative finite delay")
    client = _server_client(config, server_url, server_port)
    try:
        result = client.reload(dry_run=dry_run, allow_replacement=allow_replacement)
    except ReloadError as error:
        # The JSON document goes to stdout for --json; the text to stderr.
        if as_json:
            typer.echo(json.dumps({"ok": False, **error.report}, indent=2))
        else:
            typer.echo("\n".join(deployment_error(error.report)), err=True)
        raise typer.Exit(1)
    except requests.HTTPError as error:
        typer.echo(f"Reload failed\n{error.detail}", err=True)
        raise typer.Exit(1)
    except requests.RequestException as error:
        typer.echo(f"Could not reach {client.base_url}: {error}", err=True)
        raise typer.Exit(1)
    transforms, actors = result["transforms"], result.get("actors", {})
    if wait:
        from acquirium.Client.observations import Deployment

        try:
            progress = Deployment(client, result).wait(timeout)
        except (TimeoutError, requests.RequestException) as error:
            progress = dict(state="timeout" if isinstance(error, TimeoutError) else "unavailable",
                            error=str(error))
        result["catch_up"] = progress
        if progress["state"] != "caught_up":
            typer.echo(json.dumps(result if as_json else progress, indent=2))
            if not as_json:
                for name, error in actors.get("failed", {}).items():
                    typer.echo(f"Actor {name} failed: {error}. Fix setup and retry acquirium reload.", err=True)
            raise typer.Exit(1)
    if as_json:
        typer.echo(json.dumps(result, indent=2))
        if actors.get("failed"):
            raise typer.Exit(1)
        return
    if dry_run:
        from acquirium.views import deployment_preview

        lines = deployment_preview(transforms["transforms"], verbose, empty=False)
    else:
        lines = [f"{label}: transform {name}" for label in ("added", "removed") for name in transforms[label]]
        for item in transforms["transforms"]:
            lines += [f"{item['name']}: {change['message']}" for change in item.get("changes", [])]
    lines += [f"{label}: actor {name}" for label in ("added", "removed", "changed", "restarted")
              for name in actors.get(label, [])]
    lines += [f"failed: actor {name}: {error}" for name, error in actors.get("failed", {}).items()]
    for item in transforms["transforms"]:
        lines += [f"{item['name']}: {warning}" for warning in item.get("warnings", [])]
    if result.get("conflicts"):
        lines += declaration_conflicts(result["conflicts"], accepted=not dry_run)
    for line in lines:
        typer.echo(line)
    if not dry_run and actors.get("failed"):
        typer.echo("Installed the rest. Fix failed actors and retry acquirium reload.", err=True)
        raise typer.Exit(1)
    if "receipt" in result:
        typer.echo(f"Accepted receipt {result['receipt']['sequence']}. "
                   "Retry reload after publication to apply the actor configuration.")
    elif not dry_run:
        milestone = "caught up" if wait else "builds continue in the background"
        typer.echo(f"Installed at epoch {transforms['epoch']}, {milestone}.")
    elif not lines:
        typer.echo("Nothing would change.")


@app.command("status")
def status_command(
    watch: _WatchOpt = False,
    interval: _IntervalOpt = None,
    as_json: Annotated[bool, typer.Option("--json")] = False,
    check: Annotated[bool, typer.Option("--check")] = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
):
    """Sample operational facts. --check exits 1 on errors and 3 on missing observations."""
    from acquirium.operations import render, status

    interval = _watch_interval(watch, interval)
    if watch and (check or as_json):
        raise typer.BadParameter("--watch requires text output without --check")
    client = _server_client(config, server_url, server_port)
    try:
        if watch:
            _watch(lambda: status(client), interval=interval,
                   render=lambda report: [f"Refreshing every {interval:g}s", *render(report), "Ctrl+C to exit"])
            return
        report = status(client)
        typer.echo(json.dumps(report) if as_json else "\n".join(render(report)))
        raise typer.Exit(report.exit_code(check))
    finally:
        client._http.close()


@app.command("doctor")
def doctor_command(
    as_json: Annotated[bool, typer.Option("--json", help="Print the diagnostics document as JSON")] = False,
    report: Annotated[bool, typer.Option(
        "--report", help="Print a Markdown bug report: selected fields, credentials and readings removed.")] = False,
    transform: Annotated[Optional[str], typer.Option("--transform", help="Include one transform's status, bindings and progress.")] = None,
    driver: Annotated[Optional[str], typer.Option("--driver", help="Include one running driver's status.")] = None,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml (for server address)")] = None,
    server_url: _ServerUrlOpt = None,
    server_port: _ServerPortOpt = None,
) -> None:
    """Check the client, the server and what it runs, for troubleshooting.

    Shows the Acquirium, Escapement and Python versions on both ends, the
    server's storage layout, health, startup install, resource settings and
    the transforms, actors and drivers that need attention. Information the
    server does not report is shown as unknown.

    --report prints Markdown to paste into a bug report, with fields to
    complete. It is generated locally and never sent anywhere. Name one
    --transform or --driver to include its details.
    """
    from acquirium import diagnostics

    if transform is not None and driver is not None:
        typer.echo("Name one target: --transform or --driver, not both.", err=True)
        raise typer.Exit(2)
    client = _server_client(config, server_url, server_port)
    try:
        document = diagnostics.collect(client, transform=transform, driver=driver)
    finally:
        client._http.close()
    if report:
        typer.echo(json.dumps(diagnostics.report_document(document), indent=2) if as_json
                   else diagnostics.report(document))
        return
    if as_json:
        typer.echo(json.dumps(document, indent=2))
    else:
        typer.echo("\n".join(diagnostics.doctor(document)))
    if not document["server"].get("reachable"):
        raise typer.Exit(1)


class ConflictPolicy(str, Enum):
    """``acquirium migrate --on-conflict`` choices; ``migration.CONFLICT_POLICIES`` lists the same names."""

    FAIL = "fail"
    KEEP = "keep"
    OVERWRITE = "overwrite"


@app.command("migrate")
def migrate(
    source: Annotated[Path, typer.Option("--from", exists=True, dir_okay=False,
                                        help="Configuration for the running source server.")],
    destination: Annotated[Path, typer.Option("--to", exists=True, dir_okay=False,
                                             help="Configuration for the running Escapement server.")],
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Check and count readings without writing.")] = False,
    workers: Annotated[int, typer.Option("--workers", min=1, help="Maximum streams to process concurrently.")] = 1,
    retries: Annotated[int, typer.Option(
        "--retries", min=0,
        help="Times to repeat a server check or stream step after a lost connection, timeout, or 502/503/504.",
    )] = 3,
    on_conflict: Annotated[ConflictPolicy, typer.Option(
        "--on-conflict", case_sensitive=False,
        help="When both servers hold different readings at one timestamp: fail before writing (default), "
             "keep the destination reading, or overwrite it with the source reading.",
    )] = ConflictPolicy.FAIL,
) -> None:
    """Copy registered raw readings between Acquirium servers using Escapement 0.5."""
    from requests import RequestException
    from acquirium.Client.client import AcquiriumClient
    from acquirium.migration import migrate_readings

    try:
        source_client = AcquiriumClient(*_config_server_address(load_config(source).data))
        target_client = AcquiriumClient(*_config_server_address(load_config(destination).data))
        migrate_readings(
            source_client, target_client, dry_run=dry_run, report=typer.echo,
            progress=lambda message: typer.echo(message, err=True), workers=workers, retries=retries, on_conflict=on_conflict.value,
        )
    except (OSError, RequestException, RuntimeError, ValueError) as error:
        typer.echo(f"Migration failed: {error}", err=True)
        raise typer.Exit(1) from None


def _run_uvicorn(
    application: object,
    *,
    host: str,
    port: int,
    reload: bool,
    workers: int,
    sockets: list[object] | None = None,
) -> None:
    """Run uvicorn for both the public CLI and aq.init()'s private mode."""
    import uvicorn

    import asyncio

    class _DriversFirstServer(uvicorn.Server):
        async def shutdown(self, sockets=None) -> None:
            # Drivers flush buffered rows and actors commit over HTTP as they
            # stop, so stop them while the server still accepts connections;
            # uvicorn closes its listeners before the app's lifespan shutdown runs.
            from acquirium.Server.app import app as server_app

            startup_task = getattr(server_app.state, "deployment_startup_task", None)
            if startup_task is not None:
                startup_task.cancel()
            supervisor = getattr(server_app.state, "drivers", None)
            if supervisor is not None:
                await asyncio.to_thread(supervisor.stop_all)
            await super().shutdown(sockets)

    signal.signal(signal.SIGTERM, _sigterm_as_keyboard_interrupt)
    os.environ["ACQUIRIUM_SERVER_RELOAD"] = "1" if reload else "0"
    typer.echo(f"Starting Acquirium server on {host}:{port}")
    if reload or workers > 1:
        # uvicorn's own process managers run these; the graph store forbids
        # workers > 1, so this is development-only --reload.
        uvicorn.run(application, host=host, port=port, reload=reload, workers=workers)
        return

    server = _DriversFirstServer(uvicorn.Config(application, host=host, port=port))
    server.run(sockets=sockets)


@contextmanager
def _local_runtime_setup(
    *,
    directory: Path,
    host: str,
    port: int,
    config_fingerprint: str | None,
) -> Iterator[tuple[object, int, list[object]]]:
    """Reserve the local listener and publish discovery data for aq.init().

    Hold the storage directory's server lock while the listener is owned.
    The registry and the private HTTP endpoint identify the same instance.
    """
    import socket
    from uuid import uuid4

    from filelock import FileLock

    # asyncio sets TCP_NODELAY on accepted connections only when the listener
    # says it is TCP; a bare socket.socket() does not, and every response on a
    # kept-alive connection then waits about 40 ms for the client's delayed ACK.
    family, kind, proto, _, address = socket.getaddrinfo(
        host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP
    )[0]
    with FileLock(directory / "server.lock", timeout=0):
        with socket.socket(family, kind, proto) as listener:
            listener.bind(address)
            actual_port = listener.getsockname()[1]
            os.environ["ACQUIRIUM_SELF_HOST"] = host
            os.environ["ACQUIRIUM_SELF_PORT"] = str(actual_port)

            from acquirium.Server.app import app as application

            info = {
                "port": actual_port,
                "token": uuid4().hex,
                "config": config_fingerprint,
                "exact_only": os.environ.get("ACQUIRIUM_EXACT_ONLY") == "true",
            }

            @application.get("/_local_runtime", include_in_schema=False)
            def local_runtime():
                return info

            registry = directory / "server.json"
            temporary = directory / "server.json.tmp"
            temporary.write_text(json.dumps(info))
            temporary.replace(registry)
            try:
                yield application, actual_port, [listener]
            finally:
                registry.unlink(missing_ok=True)


@app.command("server")
def server_cmd(
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml")] = None,
    host: Annotated[Optional[str], typer.Option("--host", help="Bind host")] = None,
    port: Annotated[Optional[int], typer.Option("--port", "-p", help="Bind port")] = None,
    reload: Annotated[bool, typer.Option("--reload", help="Enable uvicorn auto-reload (development)")] = False,
    workers: Annotated[Optional[int], typer.Option("--workers", "-w", help="Uvicorn worker processes; must be 1 — the embedded Oxigraph graph store is single-process on every backend")] = None,
    verbose: Annotated[bool, typer.Option("--verbose", "-v", help="Enable DEBUG logs in acquirium.* (server, storage, drivers)")] = False,
    runtime_directory: Annotated[Optional[Path], typer.Option("--runtime-directory", hidden=True)] = None,
) -> None:
    """Start the server, configured drivers, and configured transforms.

    Set ``server.enabled = false`` in the config to skip the HTTP server and
    submit its configured drivers to the remote address in the driver section
    instead (the same behavior as ``acquirium driver start``).
    """
    if verbose:
        os.environ["ACQUIRIUM_VERBOSE"] = "1"

    from acquirium.internals._log import configure_logging
    configure_logging(verbose=verbose or os.environ.get("ACQUIRIUM_VERBOSE") == "1")

    loaded_config = (
        load_local_config(config, discover=False)
        if runtime_directory is not None
        else load_config(config)
    )
    cfg = loaded_config.data
    loaded_config.apply_server_env()

    server_cfg = cfg.get("server", {})
    if not server_cfg.get("enabled", True):
        _push_drivers_to_server(cfg)
        return
    if reload and (cfg.get("drivers") or cfg.get("actors")):
        typer.echo("Managed drivers and actors are unavailable with --reload. Start without --reload to run them.", err=True)
        raise typer.Exit(1)

    # The lifespan, ontology loader, and reload child all consume this exact
    # selection. An empty value deliberately means no config.
    loaded_config.activate()

    if runtime_directory is None:
        effective_host = host if host is not None else server_cfg.get("host", "0.0.0.0")
        effective_port = port if port is not None else server_cfg.get("port", 8000)
    else:
        # aq.init() is always loopback-only and defaults to an ephemeral port.
        effective_host = str(DEFAULT_LOCAL_CONFIG["server"]["host"])
        effective_port = port if port is not None else server_cfg["port"]
    # Driver processes connect back to this server over HTTP; the lifespan reads
    # this to know its own port when [driver] server_port is not set.
    os.environ["ACQUIRIUM_SELF_PORT"] = str(effective_port)
    effective_workers = (
        workers
        or int(os.environ.get("ACQUIRIUM_WORKERS", 0))
        or server_cfg.get("workers", 1)
    )
    if reload:
        effective_workers = 1  # uvicorn forbids workers > 1 with reload

    if effective_workers > 1:
        # Each worker process builds its own Manager, and every Manager opens the
        # embedded Oxigraph store at the same graph_path. RocksDB permits one
        # process per store, so N workers means N writers over the same files.
        # out of process, but the graph store stays embedded.
        typer.echo(
            f"Refusing to start with workers={effective_workers}: the embedded Oxigraph "
            "graph store supports a single process, whatever the timeseries backend. "
            "Start with workers=1.",
            err=True,
        )
        raise typer.Exit(1)

    if runtime_directory is not None:
        directory = runtime_directory.resolve()
        with _local_runtime_setup(
            directory=directory,
            host=effective_host,
            port=int(effective_port),
            config_fingerprint=loaded_config.fingerprint,
        ) as (application, actual_port, sockets):
            _run_uvicorn(
                application,
                host=effective_host,
                port=actual_port,
                reload=False,
                workers=1,
                sockets=sockets,
            )
        return

    _run_uvicorn(
        "acquirium.Server.app:app",
        host=effective_host,
        port=effective_port,
        reload=reload,
        workers=effective_workers,
    )


# ---------------------------------------------------------------------------
# Config files
# ---------------------------------------------------------------------------

config_app = typer.Typer(help="Create Acquirium config files.", add_completion=False)
app.add_typer(config_app, name="config")


@config_app.command("init")
def config_init(
    path: Annotated[Path, typer.Argument(help="File to write, or a directory to put acquirium.toml in")] = Path("acquirium.toml"),
    force: Annotated[bool, typer.Option("--force", "-f", help="Overwrite the file if it exists")] = False,
) -> None:
    """Write a starter acquirium.toml: a local server and one example driver."""
    from acquirium._templates import starter_config

    target = path / "acquirium.toml" if path.is_dir() else path
    if target.exists() and not force:
        typer.echo(f"{target} already exists. Pass --force to overwrite it.", err=True)
        raise typer.Exit(1)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(starter_config(), encoding="utf-8")

    typer.echo(f"Wrote {target}")
    typer.echo(f"Start the server with: acquirium server --config {target}")


# ---------------------------------------------------------------------------
# Clearing stored data
# ---------------------------------------------------------------------------

# What an Acquirium data folder holds. ``clear`` refuses a folder with none of
# these, so a mistyped path cannot erase unrelated files.
_DATA_DIR_MARKERS = (".oxigraph", "escapement/catalog.duckdb", "escapement-epoch.duckdb", "experiments.duckdb", ".runtime",
                     ".ontoenv", "embedding_cache", "stream-catalogs")
_EMBEDDING_CACHE = "embedding_cache"


def _server_uses(data_dir: Path) -> bool:
    """True when a server has the stores of ``data_dir`` open."""
    from acquirium.runtime import _running

    runtime = data_dir / ".runtime"
    if runtime.is_dir() and _running(runtime):
        return True
    graph = data_dir / ".oxigraph"
    if graph.is_dir():
        # A standalone server has no runtime lock, but the graph store can
        # only be opened by one process.
        import pyoxigraph

        try:
            store = pyoxigraph.Store(str(graph))
        except OSError:
            return True
        del store
    return False


@app.command("clear")
def clear_cmd(
    path: Annotated[Optional[Path], typer.Argument(help="Data folder to clear. Default: data_dir of the config, else .acquirium")] = None,
    everything: Annotated[bool, typer.Option("--all", help="Also erase the embeddings")] = False,
    yes: Annotated[bool, typer.Option("--yes", "-y", help="Do not ask for confirmation")] = False,
    config: Annotated[Optional[Path], typer.Option("--config", "-c", help="Path to acquirium.toml")] = None,
) -> None:
    """Erase the stored data of a data folder, keeping the embeddings.

    Removes the graph, the readings and everything else in the folder except
    the embeddings, which take long to build and do not depend on your data.
    With --all the whole folder is removed. Does not start a server, and
    refuses while one is using the folder.
    """
    import shutil

    loaded = load_local_config(config, discover=True)
    server = loaded.data["server"]
    target = path if path is not None else loaded.directory / Path(server["data_dir"]).expanduser()
    target = target.expanduser().resolve()

    if not target.exists():
        typer.echo(f"Nothing to clear: {target} does not exist.")
        return
    if not target.is_dir():
        typer.echo(f"{target} is not a folder.", err=True)
        raise typer.Exit(1)
    entries = list(target.iterdir())
    if entries and not any((target / name).exists() for name in _DATA_DIR_MARKERS):
        typer.echo(f"{target} does not look like an Acquirium data folder; nothing was erased.", err=True)
        raise typer.Exit(1)
    if _server_uses(target):
        typer.echo(f"A server is using {target}. Stop it first; nothing was erased.", err=True)
        raise typer.Exit(1)

    what = "everything" if everything else "the stored data"
    if not yes and not typer.confirm(f"Erase {what} in {target}?"):
        typer.echo("Nothing was erased.")
        raise typer.Exit(1)

    if everything:
        shutil.rmtree(target)
        typer.echo(f"Removed {target}")
    else:
        for entry in entries:
            if entry.name == _EMBEDDING_CACHE:
                continue
            if entry.is_dir() and not entry.is_symlink():
                shutil.rmtree(entry)
            else:
                entry.unlink()
        kept = " (kept the embeddings)" if (target / _EMBEDDING_CACHE).exists() else ""
        typer.echo(f"Cleared {target}{kept}")

    from acquirium.Storage.ledger import is_postgres

    for key in ("engine_path", "experiments_path", "graph_path"):
        location = server.get(key)
        if not location:
            continue
        if is_postgres(location):
            typer.echo(f"Note: {key} uses PostgreSQL. Its data was kept.")
            continue
        outside = (loaded.directory / Path(location).expanduser()).resolve()
        if not outside.is_relative_to(target) and outside.exists():
            typer.echo(f"Note: {key} is outside the data folder and was kept: {outside}")


# ---------------------------------------------------------------------------
# Example data
# ---------------------------------------------------------------------------

example_app = typer.Typer(help="Create the files of the example plant.", add_completion=False)
app.add_typer(example_app, name="example")


@example_app.command("init")
def example_init(
    path: Annotated[Path, typer.Argument(help="Folder to create")] = Path("example"),
    step: Annotated[int, typer.Option("--step", help="Minutes between two rows of data.csv")] = 60,
    force: Annotated[bool, typer.Option("--force", "-f", help="Overwrite the files if they exist")] = False,
) -> None:
    """Create a folder with the example plant: its model and one year of data.

    Writes ``model.ttl``, the plant model of a seawater reverse-osmosis
    plant, and ``data.csv``, the year 2025 of that plant with a ``time``
    column and one column per stream. Does not start a server.
    """
    import shutil
    from datetime import timedelta

    import polars as pl

    from acquirium.examples import seawater_ro

    if step < 1:
        typer.echo("--step must be at least 1 minute.", err=True)
        raise typer.Exit(1)
    model, data = path / "model.ttl", path / "data.csv"
    existing = [str(target) for target in (model, data) if target.exists()]
    if existing and not force:
        typer.echo(f"{', '.join(existing)} already exist. Pass --force to overwrite.", err=True)
        raise typer.Exit(1)
    path.mkdir(parents=True, exist_ok=True)

    shutil.copyfile(seawater_ro.model_path, model)
    streams = seawater_ro.generate(step=timedelta(minutes=step))
    names = list(streams)
    frame = pl.DataFrame({
        "time": [timestamp for timestamp, _ in streams[names[0]]],
        **{name: [value for _, value in streams[name]] for name in names},
    })
    frame.write_csv(data)

    typer.echo(f"Wrote {model}")
    typer.echo(f"Wrote {data} ({frame.height} rows, {len(names)} streams)")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    app()


if __name__ == "__main__":
    main()
