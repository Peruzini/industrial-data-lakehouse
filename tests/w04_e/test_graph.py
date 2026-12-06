import pytest

from industrial_lakehouse.lineage.graph import VersionGraph, pinned_lineage


def test_versioned_graph_and_deterministic_export():
    sources = {"equipment": "a" * 64, "telemetry": "b" * 64}
    silver = dict(gate="PASS", input_bronze_version=23,
                  tables={"equipment_history": 1, "telemetry": 2, "quarantine": 0})
    gold = dict(gate="PASS", input_bronze_version=23,
                dimensional_tables={"dim_equipment": {"version": 0}},
                products={"mart_reliability": {"version": 3}})
    dependencies = {"dim_equipment": ["silver/equipment_history"],
                    "mart_reliability": ["gold/dim_equipment", "silver/telemetry"]}
    graph = pinned_lineage(sources, silver, gold, dependencies)
    assert len(graph["nodes"]) == 8 and len(graph["edges"]) == 8
    assert {"source": "bronze/raw@23", "target": "silver/quarantine@0"} in graph["edges"]
    assert {"source": "silver/telemetry@2", "target": "gold/mart_reliability@3"} in graph["edges"]
    assert graph == pinned_lineage(dict(reversed(list(sources.items()))),
                                   silver, gold, dependencies)
    with pytest.raises(ValueError, match="incomplete"):
        pinned_lineage(sources, silver, gold, {})


def test_cycle_and_unknown_endpoint():
    graph = VersionGraph()
    a, b = graph.add("silver", "a", 0), graph.add("gold", "b", 1)
    with pytest.raises(ValueError, match="endpoint"):
        graph.connect(a, "missing")
    graph.connect(a, b)
    graph.connect(b, a)
    with pytest.raises(ValueError, match="cycle"):
        graph.export()
