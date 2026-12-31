"""The server raises its own limit on open files, which is too low for a large store on macOS."""

import subprocess
import sys

import pytest

from acquirium import cli

resource = pytest.importorskip("resource")


def test_a_process_with_a_low_limit_can_open_the_files_of_a_large_store():
    # Start with the 256 files that macOS allows, raise the limit, and open more than that.
    code = (
        "import resource, sys\n"
        "from acquirium.cli import _raise_open_file_limit\n"
        "hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]\n"
        "resource.setrlimit(resource.RLIMIT_NOFILE, (256, hard))\n"
        "_raise_open_file_limit()\n"
        "print(len([open(sys.executable, 'rb') for _ in range(600)]))\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert (result.returncode, result.stdout.strip()) == (0, "600"), result.stderr


@pytest.mark.parametrize("soft, hard, expected", [
    (256, resource.RLIM_INFINITY, 8192),
    (1024, 4096, 4096),  # the most that this system allows
    # A limit that is high enough is never lowered.
    (100_000, 500_000, None),
    (8192, resource.RLIM_INFINITY, None),
    (resource.RLIM_INFINITY, resource.RLIM_INFINITY, None),
])
def test_the_limit_is_raised_as_far_as_needed_and_allowed(monkeypatch, soft, hard, expected):
    changes = []
    monkeypatch.setattr(resource, "getrlimit", lambda kind: (soft, hard))
    monkeypatch.setattr(resource, "setrlimit", lambda kind, limits: changes.append(limits))
    cli._raise_open_file_limit()
    assert changes == ([] if expected is None else [(expected, hard)])


def test_a_system_that_refuses_gives_a_warning_and_no_error(monkeypatch, capsys):
    def refuse(kind, limits):
        raise ValueError("not allowed")

    monkeypatch.setattr(resource, "getrlimit", lambda kind: (256, resource.RLIM_INFINITY))
    monkeypatch.setattr(resource, "setrlimit", refuse)
    cli._raise_open_file_limit()
    assert "can open only 256 files at once (not allowed)" in capsys.readouterr().err


def test_the_server_raises_the_limit_before_it_starts(monkeypatch):
    class Raised(Exception):
        """Stops the start at the first step."""

    def raised():
        raise Raised

    monkeypatch.setattr(cli, "_raise_open_file_limit", raised)
    with pytest.raises(Raised):
        cli._run_uvicorn(object(), host="127.0.0.1", port=0, reload=False, workers=1)
