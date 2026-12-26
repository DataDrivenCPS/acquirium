"""A two-tank fixture for scope and history tests."""
from acquirium.internals.models import compute_stream_uri

S223 = "http://data.ashrae.org/standard223#"
TURBIDITY = "http://qudt.org/vocab/quantitykind/Turbidity"
NTU = "http://qudt.org/vocab/unit/NTU"
MINUTE = 60_000_000_000


class Plant:
    """Two tanks under ``ns``, each with a turbidity property, and their
    streams ``t1`` and ``t2`` from source ``source``, written at 0 and 1 minute."""

    def __init__(self, manager, client, ns, *, write=True, second=True):
        self.manager, self.client = manager, client
        self.ns, self.source = f"urn:{ns}#", f"{ns}-source"
        T = self.ns
        client.insert_graph(f"""
            <{T}tank1> a <{T}Tank> ; <{S223}hasProperty> <{T}p1> .
            <{T}tank2> a <{T}Tank> ; <{S223}hasProperty> <{T}p2> .
        """, source_id=f"{ns}-model")
        names = ["t1", "t2"] if second else ["t1"]
        client.register_streams([
            dict(source_id=self.source, stream_name=name, property_uri=f"{T}p{name[1]}", unit=NTU,
                 quantity_kind=TURBIDITY) for name in names])
        if write:
            for name, rows in (("t1", [(0, 1.0), (MINUTE, 3.0)]), ("t2", [(0, 5.0), (MINUTE, 7.0)]))[:len(names)]:
                self.write(name, rows)

    def ref(self, name):
        return str(compute_stream_uri(self.source, name))

    def write(self, name, rows):
        result = self.manager.insert_timeseries_batch(self.source, {name: rows})
        self.manager.core.wait(result.receipt)
        return result

    def tanks(self):
        return self.client.query().entity(f"{self.ns}Tank", alias="tank")

    def turbidity(self):
        return self.tanks().measurement(alias="turbidity", quantity_kind=TURBIDITY)

    def values(self, ref, **options):
        return self.client.client.timeseries_df(ref, **options)["value"].to_list()



def install(manager, *transforms):
    return manager.apply_transforms(list(transforms))["transforms"]
