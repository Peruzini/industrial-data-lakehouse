"""Deterministic version graph with endpoint and cycle checks."""
import re


def dataset_id(layer, name, version):
    if not re.fullmatch(r"[a-z][a-z0-9_]*", layer):
        raise ValueError("invalid layer")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", name):
        raise ValueError("invalid dataset name")
    if type(version) is int:
        if version < 0:
            raise ValueError("invalid version")
        version = str(version)
    if not isinstance(version, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", version):
        raise ValueError("invalid version")
    return f"{layer}/{name}@{version}"


class VersionGraph:
    def __init__(self):
        self.nodes = {}
        self.edges = set()

    def add(self, layer, name, version):
        key = dataset_id(layer, name, version)
        self.nodes[key] = dict(id=key, layer=layer, name=name, version=str(version))
        return key

    def connect(self, source, target):
        if source not in self.nodes or target not in self.nodes:
            raise ValueError("unknown lineage endpoint")
        self.edges.add((source, target))

    def export(self):
        incoming = dict.fromkeys(self.nodes, 0)
        children = {node: [] for node in self.nodes}
        for source, target in self.edges:
            incoming[target] += 1
            children[source].append(target)
        queue = sorted(node for node, degree in incoming.items() if degree == 0)
        visited = 0
        while queue:
            node = queue.pop()
            visited += 1
            for child in children[node]:
                incoming[child] -= 1
                if incoming[child] == 0:
                    queue.append(child)
        if visited != len(self.nodes):
            raise ValueError("lineage cycle")
        return {
            "schema_version": 1, "namespace": "local/industrial",
            "nodes": [self.nodes[key] for key in sorted(self.nodes)],
            "edges": [dict(source=a, target=b) for a, b in sorted(self.edges)],
        }


def pinned_lineage(source_batches, silver, gold, dependencies):
    """Candidate graph over actual-version-shaped manifests.

    Dependencies are declared by the caller for each Gold table, not inferred
    from Spark plans. Source batches map entity to manifest SHA256.
    """
    if silver.get("gate") != "PASS" or gold.get("gate") != "PASS":
        raise ValueError("unpublished input")
    version = silver["input_bronze_version"]
    if version != gold["input_bronze_version"]:
        raise ValueError("Bronze lineage mismatch")
    graph = VersionGraph()
    raw = graph.add("bronze", "raw", version)
    for name, digest in sorted(source_batches.items()):
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError("invalid source manifest digest")
        graph.connect(graph.add("source", name, digest), raw)
    silver_nodes = {name: graph.add("silver", name, v) for name, v in silver["tables"].items()}
    for node in silver_nodes.values():
        graph.connect(raw, node)
    gold_tables = gold["dimensional_tables"] | gold["products"]
    if set(dependencies) != set(gold_tables):
        raise ValueError("incomplete Gold dependency inventory")
    gold_nodes = {name: graph.add("gold", name, item["version"])
                  for name, item in gold_tables.items()}
    lookup = {"silver/" + name: node for name, node in silver_nodes.items()}
    lookup.update({"gold/" + name: node for name, node in gold_nodes.items()})
    for name, upstream in dependencies.items():
        if not upstream:
            raise ValueError("missing declared input")
        for item in upstream:
            if item not in lookup:
                raise ValueError("unknown lineage dependency")
            graph.connect(lookup[item], gold_nodes[name])
    return graph.export()
