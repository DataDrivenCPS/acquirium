"""The MQTT driver warns when its receive window stays full."""

import logging
from unittest.mock import Mock

from acquirium.Drivers.BuiltInDrivers import mqtt_ingestion
from acquirium.Drivers.BuiltInDrivers.mqtt_ingestion import MQTTIngestDriver, _Window


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now


def fill(window, client):
    """Use every receive slot without acknowledging a message."""
    return [window.deliver(client, mid, 1) for mid in range(1, window.size + 1)]


def test_window_reports_the_share_of_time_it_was_full(monkeypatch):
    clock = Clock()
    monkeypatch.setattr(mqtt_ingestion, "time", clock)
    window = _Window(3)
    client = Mock()
    client.ack.return_value = mqtt_ingestion.mqtt.MQTT_ERR_SUCCESS
    window.connected(client, resumed=False)

    clock.now += 2
    deliveries = fill(window, client)
    clock.now += 6
    for delivery in deliveries:
        window.accepted(client, delivery)
    clock.now += 2
    assert window.sample() == (10, 0.6)

    deliveries = fill(window, client)
    clock.now += 4
    assert window.sample() == (4, 1.0)  # Still full when sampled.
    clock.now += 1
    window.accepted(client, deliveries[0])
    clock.now += 4
    assert window.sample() == (5, 0.2)


def test_driver_warns_while_a_window_stays_full_and_says_when_it_catches_up(
    tmp_path, monkeypatch, caplog
):
    clock = Clock()
    monkeypatch.setattr(mqtt_ingestion, "time", clock)
    monkeypatch.setattr(MQTTIngestDriver, "_sync_subscriptions", lambda self: None)
    driver = MQTTIngestDriver(object(), {
        "__config_dir": str(tmp_path),
        "driver": {"source_id": "building-mqtt", "mqtt_receive_maximum": 2},
    })
    driver.setup()
    window = driver._windows["broker|1883"] = _Window(driver.receive_maximum)
    client = Mock()
    client.ack.return_value = mqtt_ingestion.mqtt.MQTT_ERR_SUCCESS
    window.connected(client, resumed=False)
    caplog.set_level(logging.INFO, logger="acquirium.mqtt")

    deliveries = fill(window, client)
    clock.now += 10
    driver._check_lag()
    assert caplog.records == []  # Too soon to judge.

    # A full window for the entire reporting period means the driver is falling behind.
    clock.now += 20
    driver._check_lag()
    [warning] = caplog.records
    assert warning.levelno == logging.WARNING
    assert "falling behind client=broker|1883" in warning.getMessage()
    assert "100% of the last 30s" in warning.getMessage()

    # Drain the window and report recovery once. Later periods stay quiet.
    caplog.clear()
    clock.now += 10
    for delivery in deliveries:
        window.accepted(client, delivery)
    clock.now += 20
    driver._check_lag()
    [notice] = caplog.records
    assert notice.levelno == logging.INFO
    assert notice.getMessage() == "mqtt caught up client=broker|1883"

    caplog.clear()
    clock.now += 30
    driver._check_lag()
    assert caplog.records == []
