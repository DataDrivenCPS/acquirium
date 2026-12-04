"""MQTT receive slots recover as the observation buffer drains."""

from datetime import datetime, timezone
from types import SimpleNamespace
from threading import Event
from unittest.mock import Mock

import paho.mqtt.client as mqtt
import polars as pl
import pytest

from acquirium.Drivers.BuiltInDrivers.mqtt_ingestion import (
    MQTTIngestDriver, MQTTStreamSpec,
)

BROKER = "localhost|1883"


def connack(client, *, resumed):
    """Report the broker's session decision through the Paho callback."""
    client.on_connect(
        client, None, SimpleNamespace(session_present=resumed),
        SimpleNamespace(is_failure=False), None,
    )


@pytest.fixture
def driver(tmp_path, monkeypatch):
    monkeypatch.setattr(MQTTIngestDriver, "_sync_subscriptions", lambda self: None)
    aq = Mock()
    aq.insert_timeseries_arrow.return_value = {"ok": True, "rows_inserted": 1, "receipts": []}
    driver = MQTTIngestDriver(aq, {
        "driver": {"source_id": "mqtt"}, "server": {"data_dir": str(tmp_path)},
    })
    driver.setup()
    driver.max_buffered_rows = 1
    driver.receive_maximum = 3
    client = Mock()
    client.ack.return_value = mqtt.MQTT_ERR_SUCCESS
    client.connect.side_effect = lambda *args, **kwargs: connack(client, resumed=False)
    monkeypatch.setattr(mqtt, "Client", lambda *args, **kwargs: client)
    specs = []
    for name in ("a", "b", "c"):
        driver.declare(name, value_kind="numeric")
        specs.append(MQTTStreamSpec(
            "urn:point", "urn:ref", name, "localhost", 1883, "topic", "Timestamp", "Value", "numeric",
        ))
    driver._subscribe(specs)
    return driver


def message(mid, *, qos=1, value=None):
    """Make a numeric MQTT reading, defaulting its value to the packet ID."""
    value = mid if value is None else value
    return SimpleNamespace(topic="topic", qos=qos, mid=mid, payload=f'{{"Value": {value}}}'.encode())


def sent(driver):
    """Decode the Arrow payloads the driver sent to Acquirium."""
    return [pl.from_arrow(call.args[1]) for call in driver.aq.insert_timeseries_arrow.call_args_list]


@pytest.mark.parametrize("fail_first", [
    pytest.param(False, id="accepted-immediately"),
    pytest.param(True, id="connection-fails-on-first-flush"),
])
def test_overflowed_messages_resume_without_reconnecting(driver, fail_first):
    driver._topic_specs[BROKER]["topic"] = driver._topic_specs[BROKER]["topic"][:1]
    client = driver._clients[BROKER]
    receive = client.on_message
    receive(client, None, message(1))
    receive(client, None, message(2))
    receive(client, None, message(3))
    assert driver._windows[BROKER].unacked == 3
    # A failed flush leaves the batch and its MQTT acknowledgment pending.
    if fail_first:
        driver.aq.insert_timeseries_arrow.side_effect = ConnectionError("offline")
        with pytest.raises(ConnectionError):
            driver.flush()
        client.ack.assert_not_called()
        driver.aq.insert_timeseries_arrow.side_effect = None
        driver.aq.insert_timeseries_arrow.reset_mock()
    # As each flush frees space, the next pending message is stored and acknowledged.
    for expected in (1, 2, 3):
        driver.tick()
        assert len(driver._pending) <= driver.max_buffered_rows
        assert [call.args[0] for call in client.ack.call_args_list] == list(range(1, expected + 1))
    assert [frame["value"].item() for frame in sent(driver)] == [1, 2, 3]
    assert not driver._messages
    assert driver._windows[BROKER].unacked == 0


def test_expired_session_cannot_ack_a_reused_packet_id(driver):
    driver._topic_specs[BROKER]["topic"] = driver._topic_specs[BROKER]["topic"][:1]
    client = driver._clients[BROKER]
    client.on_message(client, None, message(7, value=10))

    # The old reading stays buffered as a new session reuses its packet ID.
    client.on_socket_close(client, None, None)
    connack(client, resumed=False)
    client.on_message(client, None, message(7, value=20))
    assert driver._windows[BROKER].unacked == 1

    driver.flush()
    client.ack.assert_not_called()  # Only the old reading has been accepted.
    assert driver._windows[BROKER].unacked == 1
    driver.flush()
    client.ack.assert_called_once_with(7, 1)
    assert driver._windows[BROKER].unacked == 0
    assert [frame["value"].item() for frame in sent(driver)] == [10, 20]


@pytest.mark.parametrize("accept_offline", [False, True], ids=["accept-after-resume", "accept-offline"])
def test_resumed_session_acknowledges_a_redelivery_once(driver, accept_offline):
    driver._topic_specs[BROKER]["topic"] = driver._topic_specs[BROKER]["topic"][:1]
    client = driver._clients[BROKER]
    delivery = message(7)
    client.on_message(client, None, delivery)
    client.on_socket_close(client, None, None)
    if accept_offline:
        driver.flush()
    client.ack.assert_not_called()

    connack(client, resumed=True)
    client.ack.assert_not_called()
    client.on_message(client, None, delivery)
    if not accept_offline:
        client.ack.assert_not_called()
    driver.flush()
    client.ack.assert_called_once_with(7, 1)
    assert driver._windows[BROKER].unacked == 0
    assert [frame["value"].item() for frame in sent(driver)] == [7]


def test_resumed_qos_two_session_acknowledges_without_another_message_callback(driver):
    driver._topic_specs[BROKER]["topic"] = driver._topic_specs[BROKER]["topic"][:1]
    client = driver._clients[BROKER]
    client.on_message(client, None, message(7, qos=2))
    client.on_socket_close(client, None, None)
    driver.flush()
    client.ack.assert_not_called()

    # Paho does not deliver another message callback for a retransmitted PUBREL.
    connack(client, resumed=True)
    client.ack.assert_called_once_with(7, 2)
    assert driver._windows[BROKER].unacked == 0


def test_one_message_spanning_several_flushes_is_decoded_once_and_acked_last(driver):
    when = datetime(2026, 1, 1, tzinfo=timezone.utc)
    driver.decode_payload = Mock(return_value=(when, 42))
    client = driver._clients[BROKER]
    client.on_message(client, None, message(1))
    # This message feeds three streams and each flush has room for one row.
    for _ in range(2):
        driver.flush()
        client.ack.assert_not_called()
    driver.flush()
    client.ack.assert_called_once_with(1, 1)
    assert driver.decode_payload.call_count == 3  # Once for each stream spec.
    frames = sent(driver)
    assert [frame["stream_name"].item() for frame in frames] == ["a", "b", "c"]
    assert all(frame["ts"].item() == when for frame in frames)
    assert driver._windows[BROKER].unacked == 0


def test_qos_zero_does_not_grow_a_blocked_retry_queue(driver):
    driver._topic_specs[BROKER]["topic"] = driver._topic_specs[BROKER]["topic"][:1]
    client = driver._clients[BROKER]
    receive = client.on_message
    receive(client, None, message(1))
    receive(client, None, message(2))
    for mid in (3, 4, 5):
        receive(client, None, message(mid, qos=0))
    assert len(driver._messages) == 1
    driver.flush()
    driver.flush()
    assert [frame["value"].item() for frame in sent(driver)] == [1, 2]
    assert driver._windows[BROKER].unacked == 0


def test_background_flush_drains_overflow_without_ticks(driver):
    driver._topic_specs[BROKER]["topic"] = driver._topic_specs[BROKER]["topic"][:1]
    client = driver._clients[BROKER]
    receive = client.on_message
    drained = Event()

    def acknowledge(mid, qos):
        if mid == 3:
            drained.set()
        return mqtt.MQTT_ERR_SUCCESS

    client.ack.side_effect = acknowledge
    for mid in (1, 2, 3):
        receive(client, None, message(mid))
    driver._after_setup()
    try:
        assert drained.wait(5), "overflow did not drain in the background"
        assert [frame["value"].item() for frame in sent(driver)] == [1, 2, 3]
    finally:
        driver._shutdown()
