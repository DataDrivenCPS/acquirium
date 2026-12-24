"""Preserve successful observations when other components fail."""
from unittest.mock import Mock

from acquirium.operations import observe, status


def test_invalid_component_preserves_other_operational_facts():
    data = observe(dict(drivers=lambda: [None], engine=lambda: {"fault": "disk error"}))
    assert "drivers" in data["unavailable"] and data["errors"][0]["code"] == "fault"
    client = Mock(base_url="http://localhost")
    client._http.get.return_value.status_code = 200
    client._http.get.return_value.json.return_value = dict(data, drivers=[{}], transforms=[{}],
        memory={"server": {}, "descendants": []}, actors={"failed": [], "running": 1, "stopped": []})
    partial = status(client)
    assert partial.exit_code(True) == 3
    assert "disk error" in repr(partial)


def test_malformed_actor_reason_cannot_hide_an_engine_fault():
    sample = observe(dict(
        actors=lambda: dict(running=[], stopped=["pump"], failed=["pump"], failures={"pump": None}),
        engine=lambda: dict(fault="storage unavailable"),
    ))
    assert "actors" in sample["unavailable"]
    assert [error["code"] for error in sample["errors"]] == ["fault"]
