"""Registration through the HTTP client and the server's real graph."""

from concurrent.futures import ThreadPoolExecutor

from rdflib import Literal, URIRef
from rdflib.namespace import XSD

import acquirium as aq
import pytest


@pytest.mark.usefixtures("separate_server")
def test_register_streams_validates_the_batch_and_serializes_competing_calls(tmp_path):
    client = aq.init(data_dir=tmp_path, exact_only=True)
    try:
        source = "registration-test"
        point = "urn:registration-test:level"
        predicate = URIRef("urn:registration-test:channel")

        for item in (None, "level", {"list": []}):
            response = client.client._http.post(f"{client.client.base_url}/streams/register", json=[item])
            assert response.status_code == 400

        before = client.graph_version()
        with pytest.raises(ValueError, match="source_id"):
            client.register_streams([
                {"source_id": source, "stream_name": "partial"},
                {"stream_name": "invalid"},
            ])
        with pytest.raises(ValueError, match="invalid metadata key"):
            client.register_streams([
                {"source_id": source, "stream_name": "partial"},
                {"source_id": source, "stream_name": "invalid", "metadata": {"bad key": 1}},
            ])
        assert client.graph_version() == before

        def register(stream_name, unit):
            """Use an independent HTTP session for each competing writer."""
            writer = aq.Acquirium(server_url=client.address)
            try:
                writer.register_streams([{
                    "source_id": source, "stream_name": stream_name,
                    "property_uri": point, "unit": unit, "value_kind": "numeric",
                    "properties": {predicate: Literal(17, datatype=XSD.integer)},
                }])
            finally:
                writer.client._http.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            requests = {
                "level": pool.submit(register, "level", "http://qudt.org/vocab/unit/M"),
                "temperature": pool.submit(register, "temperature", "http://qudt.org/vocab/unit/DEG_C"),
            }
            outcomes = {stream: future.exception() for stream, future in requests.items()}

        (accepted,) = [stream for stream, error in outcomes.items() if error is None]
        (error,) = [error for error in outcomes.values() if error is not None]
        assert isinstance(error, ValueError)
        assert "unit" in str(error)

        client.insert_timeseries(source, accepted, [("2026-10-31T12:00:00Z", 21.5)])
        assert client.stream(source, accepted).dataframe()["value"].to_list() == [21.5]
        reference = client.reference_uri(source, accepted)
        select = f"SELECT ?channel WHERE {{ <{reference}> <{predicate}> ?channel }}"
        assert client.client.sparql_query(select)["rows"] == [["17"]]
    finally:
        aq.shutdown()
