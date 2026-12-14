

from typing import Dict, List, Optional
import requests

HEADERS = {"Accept": "application/sparql-results+json", "User-Agent": "rdf-dataset-profiler"}


OWN_OUTPUT_PREFIXES = ("http://example.org/metadata/", "http://example.org/data_cube/")


METADATA_NAME_HINTS = (".well-known", "void", "metadata", "data_cube", "datacube",
                       "sparql-examples", "service-description", "provenance")


METADATA_TYPE_NAMESPACES = {
    "http://rdfs.org/ns/void#": "VoID dataset description",
    "http://www.w3.org/ns/sparql-service-description#": "SPARQL service description",
    "http://www.w3.org/ns/shacl#": "SHACL shapes / SPARQL example queries",
}


RDFS = "http://www.w3.org/2000/01/rdf-schema#"
OWL = "http://www.w3.org/2002/07/owl#"
SCHEMA_TYPES = {
    RDFS + "Class", RDFS + "Datatype", "http://www.w3.org/1999/02/22-rdf-syntax-ns#Property",
    OWL + "Class", OWL + "Ontology", OWL + "ObjectProperty", OWL + "DatatypeProperty",
    OWL + "AnnotationProperty", OWL + "FunctionalProperty", OWL + "InverseFunctionalProperty",
    OWL + "TransitiveProperty", OWL + "SymmetricProperty", OWL + "AsymmetricProperty",
    OWL + "ReflexiveProperty", OWL + "IrreflexiveProperty", OWL + "Restriction", OWL + "Axiom",
    OWL + "AllDisjointClasses", OWL + "AllDisjointProperties", OWL + "OntologyProperty",
}
SCHEMA_NAME_HINTS = ("vocab", "ontology", "schema", "owl")


AMBIGUOUS_TYPE_NAMESPACES = {
    "http://purl.org/linked-data/cube#": "RDF Data Cube",
    "http://www.w3.org/ns/dcat#": "DCAT",
}


class EndpointError(Exception):
    """The endpoint could not be used; the message is meant for the user."""


def _post(endpoint: str, query: str, timeout: int) -> Dict:
    try:
        r = requests.post(endpoint, data={"query": query}, headers=HEADERS,
                          timeout=timeout, allow_redirects=False)
    except requests.exceptions.ConnectionError:
        raise EndpointError("The endpoint is not reachable. Check the URL, or whether the "
                            "server (e.g. Fuseki) is running.")
    except requests.exceptions.Timeout:
        raise EndpointError(f"The endpoint did not answer within {timeout} s.")
    except requests.exceptions.RequestException:
        raise EndpointError("This is not a valid endpoint URL. It should look like "
                            "http://localhost:3030/<dataset>/query or https://example.org/sparql")
    if 300 <= r.status_code < 400:
        raise EndpointError("The endpoint redirected the query to "
                            f"{r.headers.get('Location', '?')[:100]} instead of answering it. "
                            "Check the URL; the service may have moved or be under maintenance.")
    if r.status_code == 503:
        raise EndpointError("The endpoint is temporarily unavailable (HTTP 503). Try again later.")
    if r.status_code in (404, 405):
        raise EndpointError(f"No SPARQL query endpoint at this URL (HTTP {r.status_code}). Check the "
                            "dataset name; for Fuseki the URL looks like "
                            "http://localhost:3030/<dataset>/query")
    if r.status_code != 200:
        raise EndpointError(f"The endpoint returned HTTP {r.status_code}: {r.text[:200]}")
    try:
        return r.json()
    except ValueError:
        raise EndpointError("The URL answered, but not with SPARQL results. Is it the query "
                            "endpoint (not the web page)?")


def check_reachable(endpoint: str) -> None:
    # A one-row SELECT rather than ASK: some endpoints (e.g. the Nobel Prize store)
    # answer SELECT correctly but fail on ASK with HTTP 500.
    data = _post(endpoint, "SELECT ?s WHERE { ?s ?p ?o } LIMIT 1", timeout=60)
    if "results" not in data:
        raise EndpointError("The endpoint did not answer a simple test query correctly.")


def list_named_graphs(endpoint: str) -> List[str]:
    data = _post(endpoint, "SELECT DISTINCT ?g WHERE { GRAPH ?g { ?s ?p ?o } }", timeout=300)
    if "g" not in data.get("head", {}).get("vars", []):
        raise EndpointError("The endpoint answered a different query than the one sent.")
    return sorted(b["g"]["value"] for b in data["results"]["bindings"] if "g" in b)


def sample_types(endpoint: str, graph: str, limit: int = 15) -> Optional[List[str]]:
    query = f"SELECT DISTINCT ?type WHERE {{ GRAPH <{graph}> {{ ?s a ?type }} }} LIMIT {limit}"
    try:
        data = _post(endpoint, query, timeout=120)
    except EndpointError:
        return None
    return [b["type"]["value"] for b in data.get("results", {}).get("bindings", []) if "type" in b]


def classify_graph(graph: str, types: Optional[List[str]]) -> Dict[str, str]:
    """Suggest 'data' or 'metadata' for one named graph, with a short reason."""
    if graph.startswith(OWN_OUTPUT_PREFIXES):
        return {"suggestion": "metadata", "reason": "output of this tool (VoID / Data Cube)"}

    name = graph.lower()
    hint = next((h for h in METADATA_NAME_HINTS if h in name), None)

    metadata_types = []
    for t in types or []:
        for ns, label in METADATA_TYPE_NAMESPACES.items():
            if t.startswith(ns) and label not in metadata_types:
                metadata_types.append(label)
    only_metadata_types = bool(types) and all(
        any(t.startswith(ns) for ns in METADATA_TYPE_NAMESPACES) for t in types)

    if hint and (only_metadata_types or not types):
        return {"suggestion": "metadata", "reason": f"name contains '{hint}'"
                + (f"; types: {', '.join(metadata_types)}" if metadata_types else "")}
    if only_metadata_types:
        return {"suggestion": "metadata", "reason": "types: " + ", ".join(metadata_types)}

    schema_hint = next((h for h in SCHEMA_NAME_HINTS if h in name), None)
    only_schema_types = bool(types) and all(t in SCHEMA_TYPES for t in types)
    if only_schema_types or (schema_hint and not types):
        return {"suggestion": "schema", "reason": "defines classes / properties"
                + (f"; name contains '{schema_hint}'" if schema_hint else "")}
    if hint:
        return {"suggestion": "data", "reason": f"name contains '{hint}', but it holds "
                "ordinary data types - please check"}
    ambiguous = sorted({label for t in types or [] for ns, label in AMBIGUOUS_TYPE_NAMESPACES.items()
                        if t.startswith(ns)})
    if ambiguous:
        return {"suggestion": "data", "reason": f"uses {', '.join(ambiguous)} types: statistical/"
                "catalog data or a description of other data - please check"}
    if types is None:
        return {"suggestion": "data", "reason": "type sample failed; assumed data"}
    if not types:
        return {"suggestion": "data", "reason": "no rdf:type statements in the sample"}
    return {"suggestion": "data", "reason": f"{len(types)} data types in sample"}


def inspect_endpoint(endpoint: str) -> Dict:
    """Run the whole pre-flight check. Raises EndpointError with a user-facing message."""
    check_reachable(endpoint)
    graphs = list_named_graphs(endpoint)
    if not graphs:
        raise EndpointError("No named graphs found. This tool analyses named graphs; "
                            "data stored only in the default graph is not supported yet.")
    rows = []
    for g in graphs:
        types = sample_types(endpoint, g)
        rows.append({"graph": g, **classify_graph(g, types)})
    return {"endpoint": endpoint, "graphs": rows}


if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        sys.exit("usage: python graph_inspector.py <sparql-endpoint-url>")
    url = sys.argv[1]
    try:
        result = inspect_endpoint(url)
        for row in result["graphs"]:
            print(f"{row['suggestion']:9} {row['graph']}  ({row['reason']})")
    except EndpointError as e:
        print("ERROR:", e)
