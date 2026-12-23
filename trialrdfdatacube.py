import requests
import sys
import json
import os
from collections import defaultdict
from rdflib import Graph, URIRef, Literal, Namespace, BNode
from rdflib.namespace import RDF, RDFS, DC, XSD, FOAF, VOID as rdflib_VOID, QB
import hashlib
import networkx as nx
import statistics
from datetime import datetime
import psutil
import os
import time
import traceback
import seaborn as sns
import matplotlib.pyplot as plt
from matplotlib.animation import FuncAnimation
from collections import deque
from typing import Dict, List, DefaultDict
from collections import defaultdict
from typing import Dict, Optional, List, Any
from urllib.parse import urlsplit
from sqlite import SQLiteIntermediateStore
import gc
import re




class MemoryMonitor:
    def __init__(self, visualizer=None):
        self.process = psutil.Process(os.getpid())
        # Measured Fuseki memory (the old code reported a fixed 4 GB, which is only
        # Fuseki's -Xmx limit, not what it actually uses).
        self.server_process = self._find_server_process()
        if self.server_process is None:
            print("Fuseki process not found on this machine; server memory will be reported as 0")

        self.last_memory = 0
        self.peak_memory = 0

    @staticmethod
    def _find_server_process():
        for proc in psutil.process_iter(['cmdline']):
            try:
                cmdline = " ".join(proc.info['cmdline'] or []).lower()
                if 'fuseki' in cmdline and 'java' in cmdline:
                    return proc
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        return None

    def get_server_memory(self):
        if self.server_process is None:
            return 0.0
        try:
            return self.server_process.memory_info().rss / (1024 ** 3)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            return 0.0

    def get_client_memory(self):

        return self.process.memory_info().rss / (1024 ** 3)

    def record_memory(self, batches_processed, current_batch_size):
        current_mem = self.get_client_memory()
        server_mem = self.get_server_memory()
        self.peak_memory = max(self.peak_memory, current_mem)

        overhead = max(0, self.peak_memory - self.last_memory)
        self.last_memory = current_mem
        self.peak_memory = current_mem

        return{
            "client_memory_gb": current_mem,
            "server_memory_gb": server_mem,
            "total_memory_gb": current_mem + server_mem,
            "actual_overhead_gb": overhead,
            "overhead_per_triple_gb": overhead/current_batch_size if current_batch_size > 0 else 0}
        


        
class BatchReport:
    def __init__(self):
        self.reports = []
        self.start_time = time.time()
        self.report_filename = os.path.join(os.getcwd(), "batch_report.json")
        print(f"Report will be saved to: {self.report_filename}") 

    def add_report(self, batch_number, batch_size, memory_usage_gb, actual_overhead_gb, 
              overhead_per_triple_gb, total_memory_gb, processing_time=None, 
              triples_per_sec=None, spilled_to_disk=None, current_batch_size=None,
              memory_pressure=None, emergency_mode=False):
      
        report = {
            "batch_number": batch_number,
        "batch_size": batch_size,
        "memory_usage_gb": memory_usage_gb,
        "actual_overhead_gb": actual_overhead_gb,
        "overhead_per_triple_gb": overhead_per_triple_gb,
        "total_memory_gb": total_memory_gb,
        "timestamp": datetime.now().isoformat(),
        "processing_time": time.time() - self.start_time,
        "emergency_mode": emergency_mode
        }
        
       
        if processing_time is not None:
            report["processing_time"] = processing_time
        if triples_per_sec is not None:
            report["triples_per_sec"] = triples_per_sec
        if spilled_to_disk is not None:
            report["spilled_to_disk"] = spilled_to_disk
        if current_batch_size is not None:
            report["current_batch_size"] = current_batch_size
        if memory_pressure is not None:
            report["memory_pressure"] = memory_pressure
        
        
        self.reports.append(report)
        
      
        print(f"\nBatch {batch_number} (Size: {batch_size} triples)")
        print(f"Memory Usage: {memory_usage_gb:.2f} GB")
        print(f"Actual Overhead: {actual_overhead_gb:.3f} GB")
        print(f"Per-Triple Overhead: {overhead_per_triple_gb*1e6:.2f} MB per 1k triples")
        print(f"Total Memory (Client+Server): {total_memory_gb:.2f} GB")
        
       
        if processing_time is not None:
            print(f"Processing Time: {processing_time:.2f}s")
        if triples_per_sec is not None:
            print(f"Processing Rate: {triples_per_sec/1000:.1f}k tps")
        if memory_pressure is not None:
            print(f"Memory Pressure: {memory_pressure:.0%}")
        if spilled_to_disk is not None:
            print(f"Spilled to Disk: {'Yes' if spilled_to_disk else 'No'}")
        if current_batch_size is not None:
            print(f"Next Batch Size: {current_batch_size:,}")
        if emergency_mode:
            print(f"Emergency Mode: {'Yes' if emergency_mode else 'No'}")
        
    def save_to_file(self, filename=None):
       
        filename = filename or self.report_filename
        try:
            with open(filename, 'w') as f:
                json.dump(self.reports, f, indent=2)
            print(f"\nSaved {os.path.abspath(filename)}")  
        except Exception as e:
            print(f"Error {str(e)}")



MAX_MEMORY_MB = 1024


FUSEKI_QUERY_URL: Optional[str] = None

FUSEKI_UPLOAD_URL: Optional[str] = None


SELECTED_GRAPHS: Optional[List[str]] = None


PROGRESS_FILE: Optional[str] = None

HTTP_HEADERS = {"Accept": "application/sparql-results+json",
                "User-Agent": "rdf-dataset-profiler"}


def configure(endpoint: Optional[str] = None, max_memory_mb: Optional[int] = None,
              graphs: Optional[List[str]] = None, progress_file: Optional[str] = None):
    """Override the settings above without editing this file."""
    global FUSEKI_QUERY_URL, MAX_MEMORY_MB, SELECTED_GRAPHS, PROGRESS_FILE
    if endpoint:
        FUSEKI_QUERY_URL = endpoint
    if max_memory_mb:
        MAX_MEMORY_MB = int(max_memory_mb)
    if graphs:
        SELECTED_GRAPHS = list(graphs)
    if progress_file:
        PROGRESS_FILE = progress_file


def emit_progress(event: Dict[str, Any]):
    """Append one progress event (one JSON object per line) for the dashboard."""
    if not PROGRESS_FILE:
        return
    event = dict(event, time=time.time())
    try:
        with open(PROGRESS_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, default=str) + "\n")
    except OSError:
        pass


VOID = Namespace("http://rdfs.org/ns/void#")
QB = Namespace("http://purl.org/linked-data/cube#")
DS = Namespace("http://purl.org/vocab/dataset/schema#")
# Every IRI the profiler mints starts with BASE. The terms under MYVOID are
# described in vocab.ttl; register BASE at https://w3id.org so it redirects there.
BASE = "https://w3id.org/hybridsparql/"
MYVOID = Namespace(BASE + "vocab#")
METRIC = Namespace(BASE + "metric/")
DCTERMS = Namespace("http://purl.org/dc/terms/")


METADATA_BASE = BASE + "metadata/"
DATA_CUBE_BASE = BASE + "cube/"


def dataset_identity(endpoint: str, graphs: Optional[List[str]]) -> URIRef:
    """The same endpoint and graph selection always get the same IRI, so profiles
    of one dataset taken at different times describe the same resource."""
    key = endpoint + "\n" + "\n".join(sorted(graphs or []))
    return URIRef(f"{BASE}dataset/{hashlib.sha1(key.encode('utf-8')).hexdigest()[:16]}")

QUERIES = {
    "total_triples": "SELECT (COUNT(*) AS ?count) WHERE { GRAPH ?g { ?s ?p ?o } }",
    "unique_subjects": "SELECT (COUNT(DISTINCT ?s) AS ?count) WHERE { GRAPH ?g { ?s ?p ?o } }",
    "unique_predicates": "SELECT (COUNT(DISTINCT ?p) AS ?count) WHERE { GRAPH ?g { ?s ?p ?o } }",
    "unique_objects": "SELECT (COUNT(DISTINCT ?o) AS ?count) WHERE { GRAPH ?g { ?s ?p ?o } }",
   
                        
                        
   
  
    "total_literals": """
        SELECT (COUNT(?literal) AS ?totalLiterals)
        WHERE {
            GRAPH ?g { ?s ?p ?literal } .
            FILTER (isLiteral(?literal))  
        }
    """,
  
    "blank_nodes": """
        SELECT (COUNT(DISTINCT ?blank) AS ?blankNodeCount)
        WHERE {
            { GRAPH ?g { ?blank ?p ?o } FILTER(isBlank(?blank)) }
            UNION
            { GRAPH ?g { ?s ?p ?blank } FILTER(isBlank(?blank)) }
        }
    """,
    
     "triples_per_graph": """
        SELECT ?g (COUNT(*) AS ?count) 
        WHERE { GRAPH ?g { ?s ?p ?o } }
        GROUP BY ?g
        ORDER BY DESC(?count)
    """,
    "subjects_per_graph": """
        SELECT ?g (COUNT(DISTINCT ?s) AS ?count) 
        WHERE { GRAPH ?g { ?s ?p ?o } }
        GROUP BY ?g
        ORDER BY DESC(?count)
    """,
    "predicates_per_graph": """
        SELECT ?g (COUNT(DISTINCT ?p) AS ?count) 
        WHERE { GRAPH ?g { ?s ?p ?o } }
        GROUP BY ?g
        ORDER BY DESC(?count)
    """,
    "objects_per_graph": """
        SELECT ?g (COUNT(DISTINCT ?o) AS ?count) 
        WHERE { GRAPH ?g { ?s ?p ?o } }
        GROUP BY ?g
        ORDER BY DESC(?count)
    """,
    "literals_per_graph": """
        SELECT ?g (COUNT(?literal) AS ?count)
        WHERE {
            GRAPH ?g { ?s ?p ?literal } .
            FILTER (isLiteral(?literal))  
        }
        GROUP BY ?g
        ORDER BY DESC(?count)
    """
}

def calculate_centralities(graph: nx.Graph, top_n: int = 10,
                           distance: Optional[str] = None) -> Dict[str, Any]:
    """distance: edge attribute used as path length (None = every edge counts 1)."""
    try:
        betweenness_kwargs = {}
        if graph.number_of_nodes() > 100:
            betweenness_kwargs = {'k': min(100, graph.number_of_nodes()), 'seed': 42}

        return {
            'closeness_centrality': nx.closeness_centrality(graph, distance=distance),
            'betweenness_centrality': nx.betweenness_centrality(graph, weight=distance,
                                                                **betweenness_kwargs)
        }
    except Exception as e:
        print(f"Error calculating centralities: {str(e)}")
        return {}

RDF_NS = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
RDF_TYPE = RDF_NS + "type"
RDFS_SUBCLASSOF = "http://www.w3.org/2000/01/rdf-schema#subClassOf"
RDFS_SUBPROPERTYOF = "http://www.w3.org/2000/01/rdf-schema#subPropertyOf"
SKOS_BROADER = "http://www.w3.org/2004/02/skos/core#broader"
SKOS_NARROWER = "http://www.w3.org/2004/02/skos/core#narrower"


def extract_namespace(uri: str) -> str:
    """Vocabulary namespace of a class/property IRI, e.g.
    http://xmlns.com/foaf/0.1/Person -> http://xmlns.com/foaf/0.1/
    http://www.w3.org/2004/02/skos/core#Concept -> http://www.w3.org/2004/02/skos/core#
    (The old code cut everything after the host, so rdf, rdfs, owl, skos, xsd ... all
    became the single 'vocabulary' http://www.w3.org/.)"""
    if not uri or not isinstance(uri, str):
        return "invalid"
    uri = uri.strip()
    if "#" in uri:
        return uri.split("#", 1)[0] + "#"
    head, sep, _ = uri.rpartition("/")
    if sep and not head.endswith(":/") and not head.endswith(":"):
        return head + "/"
    if sep:  # bare host such as http://example.org
        return uri + "/"
    head, sep, _ = uri.rpartition(":")  # e.g. urn:x:y
    return head + ":" if sep else uri


def extract_domain(uri: str) -> str:
    """scheme://host/ of an IRI, used to decide internal vs. external links."""
    if not uri or not isinstance(uri, str):
        return "invalid"
    parts = urlsplit(uri.strip())
    if not parts.scheme or not parts.netloc:
        return "invalid"
    return f"{parts.scheme}://{parts.netloc.lower()}/"


def compute_hierarchy_depth(predicate_iri: str, inverse_predicate_iri: Optional[str] = None) -> Optional[int]:
    """Length (in edges) of the longest rdfs:subClassOf / rdfs:subPropertyOf chain.
    A -> B -> C gives depth 2; no hierarchy triples gives depth 0.
    Cycles (e.g. equivalent classes declared as mutual subclasses) are collapsed.
    inverse_predicate_iri (e.g. skos:narrower) is read in the opposite direction."""
    inverse = ""
    if inverse_predicate_iri:
        inverse = f"UNION {{ GRAPH ?g {{ ?sup <{inverse_predicate_iri}> ?sub }} }}"
    query = f"""
        SELECT DISTINCT ?sub ?sup WHERE {{
            {{ GRAPH ?g {{ ?sub <{predicate_iri}> ?sup }} }} {inverse}
            FILTER(isIRI(?sub) && isIRI(?sup) && ?sub != ?sup)
        }}
    """
    data = query_fuseki(query)
    if not data or "results" not in data:
        return None
    hierarchy = nx.DiGraph()
    for row in data["results"]["bindings"]:
        hierarchy.add_edge(row["sub"]["value"], row["sup"]["value"])
    if hierarchy.number_of_edges() == 0:
        return 0
    return nx.dag_longest_path_length(nx.condensation(hierarchy))


_GRAPH_BLOCK = re.compile(r"GRAPH \?g \{[^{}]*\}")


def exclude_output_graphs(sparql_query: str) -> str:
    
    if SELECTED_GRAPHS:
        graph_list = ", ".join(f"<{g}>" for g in SELECTED_GRAPHS)
        graph_filter = f" FILTER(?g IN ({graph_list}))"
    else:
        graph_filter = (f' FILTER(!STRSTARTS(STR(?g), "{METADATA_BASE}") && '
                        f'!STRSTARTS(STR(?g), "{DATA_CUBE_BASE}"))')
    return _GRAPH_BLOCK.sub(lambda m: m.group(0) + graph_filter, sparql_query)


_AGGREGATE_ALIAS = re.compile(r"\(.*?\bAS\s+\?(\w+)\s*\)", re.IGNORECASE | re.DOTALL)


def _projected_vars(sparql_query: str) -> set:
    """Variables a SELECT query returns, e.g. 'SELECT ?g (COUNT(?s) AS ?count)' -> {g, count}."""
    match = re.search(r"\bSELECT\b(.*?)\bWHERE\b", sparql_query, re.IGNORECASE | re.DOTALL)
    if not match:
        return set()
    clause = _AGGREGATE_ALIAS.sub(lambda m: f"?{m.group(1)}", match.group(1))
    return set(re.findall(r"\?(\w+)", clause))


def _check_answer(response, sparql_query: str) -> Optional[Dict]:
   
    if response.status_code != 200:
        reason = {206: "partial result (server time limit)"}.get(response.status_code, "")
        if 300 <= response.status_code < 400:
            reason = f"endpoint redirected the query to {response.headers.get('Location', '?')[:120]}"
        print(f"Query failed: HTTP {response.status_code} {reason} - {response.text[:300]}")
        return None
    try:
        data = response.json()
    except ValueError:
        print("Query failed: endpoint did not return SPARQL JSON results")
        return None
    expected = _projected_vars(sparql_query)
    returned = set(data.get("head", {}).get("vars", []))
    if expected and not expected <= returned:
        print(f"Query failed: endpoint answered a different query (expected variables "
              f"{sorted(expected)}, got {sorted(returned)})")
        return None
    return data


def query_fuseki(sparql_query: str) -> Optional[Dict]:
    sparql_query = exclude_output_graphs(sparql_query)
    try:
        response = requests.post(
            FUSEKI_QUERY_URL,
            data={"query": sparql_query},
            headers=HTTP_HEADERS,
            timeout=3600,
            allow_redirects=False
        )
        return _check_answer(response, sparql_query)
    except Exception as e:
        print(f"Query error: {str(e)}")
        return None

def batch_query_fuseki(query_template: str, processor, initial_batch_size: int = 100000):
    offset = 0
    batch_size = initial_batch_size
    # Some endpoints return at most N rows per request, whatever LIMIT asks for.
    # A short page can also just be the end of the data, so a cap is only
    # confirmed when a short page is followed by another non-empty page.
    server_row_limit = None
    short_page_size = None

    while True:
        
        query = exclude_output_graphs(f"{query_template} LIMIT {batch_size} OFFSET {offset}")
        response = requests.post(
            FUSEKI_QUERY_URL,
            data={"query": query},
            headers=HTTP_HEADERS,
            timeout=3600,
            allow_redirects=False
        )

        data = _check_answer(response, query)
        if data is None:
           
            raise RuntimeError(f"Batch query failed at OFFSET {offset} (HTTP {response.status_code})")

        bindings = data.get("results", {}).get("bindings", [])
        if not bindings:
            break

        if short_page_size is not None:
            if server_row_limit is None or short_page_size < server_row_limit:
                server_row_limit = short_page_size
                print(f"Endpoint returns at most {server_row_limit:,} rows per request; "
                      f"using that as the effective batch size")
                emit_progress({"type": "info", "server_row_limit": server_row_limit,
                               "message": f"Server limits pages to {server_row_limit:,} rows"})
            short_page_size = None
        if len(bindings) < batch_size:
            short_page_size = len(bindings)

        batch = []
        for row in bindings:
            triple = {}
            for var in ["s", "p", "o"]:
                if var in row:
                    triple[var] = row[var]
            batch.append(triple)

       
        actual_processed = processor.process_batch(batch)
        offset += actual_processed
        batch_size = processor.current_batch_size
        if server_row_limit is not None:
            batch_size = min(batch_size, server_row_limit)
        processor.server_row_limit = server_row_limit
        print(f"Processed batch up to OFFSET {offset} (Batch size: {len(batch)}, Processed: {actual_processed})")

        last = processor.batch_reporter.reports[-1] if processor.batch_reporter.reports else {}
        emit_progress({
            "type": "batch",
            "batch": processor.batch_count,
            "processed_total": offset,
            "batch_triples": actual_processed,
            "next_batch_size": batch_size,
            "memory_mb": round(last.get("memory_usage_gb", 0) * 1024, 1),
            "memory_limit_mb": processor.max_memory_mb,
            "pressure": last.get("memory_pressure"),
            "emergency": last.get("emergency_mode", False),
            "spilled": last.get("spilled_to_disk", False),
            "seconds": last.get("processing_time"),
            "server_row_limit": server_row_limit,
        })

    return offset

class TripleProcessor:
  def __init__(self, max_memory_mb: int = MAX_MEMORY_MB, db_path=":memory:", 
             initial_batch_size: int = 100000, min_batch_size: int = 10000, 
             max_batch_size: int = 125000):
    
   
    self.max_memory_mb = max_memory_mb
    
   
    storage_memory_mb = int(max_memory_mb * 0.9)
    self.storage = SQLiteIntermediateStore(
        db_path=db_path,
        max_memory_mb=storage_memory_mb,  
      
    )
    
    
    self.initial_batch_size = initial_batch_size
    self.current_batch_size = initial_batch_size
    self.min_batch_size = min_batch_size
    self.max_batch_size = max_batch_size
    
    
    self.reduce_threshold = 0.75 
    self.increase_threshold = 0.5  
    
   
    self.memory_monitor = MemoryMonitor()
    self.batch_count = 0
    self.batch_reporter = BatchReport()
    
   
    self.memory_history = deque(maxlen=5) 
    self.batch_times = deque(maxlen=10)    
    self.spill_count = 0
    self.server_row_limit = None  # set by batch_query_fuseki when the endpoint caps rows


  def process_batch(self, batch_results: List[Dict]):
    self.batch_count += 1
    actual_batch_size = len(batch_results)
    processed_count = 0
    emergency_triggered = False
    
    try:
      
        current_memory = self.memory_monitor.get_client_memory() * 1024 
        memory_pressure = current_memory / self.max_memory_mb
        
       
        if memory_pressure > 0.80:  
            self.current_batch_size = max(
                self.min_batch_size,
                int(self.current_batch_size * 0.7) 
            )
            print(f"High memory pressure ({memory_pressure:.0%}), reducing batch size to {self.current_batch_size}")
        elif memory_pressure < 0.5: 
            self.current_batch_size = min(
                self.max_batch_size,
                int(self.current_batch_size * 1.2)  
            )
            print(f"Low memory pressure ({memory_pressure:.0%}), increasing batch size to {self.current_batch_size}")

       
      

        
        start_time = time.time()
        processed_count = 0
        emergency_triggered = False
        
        for i, row in enumerate(batch_results):
            self._process_row(row)
            processed_count += 1
            
            
            if i % 1000 == 0:
                current_mem = self.memory_monitor.get_client_memory() * 1024  
                if current_mem > self.max_memory_mb * 0.90:
                    print(f"EMERGENCY: Memory at {current_mem:.1f}MB, processed {processed_count} of {actual_batch_size}")
                    remaining = batch_results[i+1:] if i+1 < len(batch_results) else []
                    if remaining:
                        emergency_processed = self._handle_memory_emergency(remaining)
                        processed_count += emergency_processed
                    emergency_triggered = True
                    break

       
        self.storage.commit()
        processing_time = time.time() - start_time
        current_mem_after = self.memory_monitor.get_client_memory()
        memory_used = current_mem_after - (self.memory_monitor.last_memory or 0)
        

        
        mem_report = self.memory_monitor.record_memory(
                self.batch_count,
                processed_count  )
        
        final_memory_mb = self.memory_monitor.get_client_memory() * 1024
        final_pressure = final_memory_mb / self.max_memory_mb 
            
            
        self.batch_reporter.add_report(
            batch_number=self.batch_count,
            batch_size=processed_count,  
            memory_usage_gb=mem_report['client_memory_gb'],
            actual_overhead_gb=mem_report['actual_overhead_gb'],
            overhead_per_triple_gb=mem_report['overhead_per_triple_gb'],
            total_memory_gb=mem_report['total_memory_gb'],
            processing_time=processing_time,
            triples_per_sec=processed_count/processing_time if processing_time > 0 else 0,
            spilled_to_disk=self.storage.db_path != ":memory:",
            current_batch_size=self.current_batch_size,
            memory_pressure=final_pressure,
            emergency_mode=emergency_triggered  
        )

     
        status_message = (
            f"Processed batch {self.batch_count} ({processed_count:,} of {actual_batch_size:,} triples) | "
            f"Memory: {current_mem_after:.2f}GB ({final_pressure:.0%}) | "
            f"Overhead: {memory_used*1024:.1f}MB | "
            f"Time: {processing_time:.2f}s | "
            f"Rate: {(processed_count/processing_time/1000) if processing_time > 0 else 0:.1f}k tps | "
            f"Next batch: {self.current_batch_size:,}"
            f"{' (DISK)' if self.storage.db_path != ':memory:' else ''}"
            f"{' (EMERGENCY MODE)' if emergency_triggered else ''}"
        )
        print(status_message)
        gc.collect()
        return processed_count
    
        
    
    except MemoryError:
        remaining = batch_results[i:] if 'i' in locals() else batch_results
        if remaining:
            emergency_processed = self._handle_memory_emergency(remaining)
            processed_count += emergency_processed
        self.current_batch_size = max(
            self.min_batch_size,
            int(self.current_batch_size * 0.5)
        )
        print(f"memory error. Processed {processed_count} of {actual_batch_size}")
        gc.collect()
        return processed_count

  def _handle_memory_emergency(self, remaining_triples):
    
    emergency_batch_size = max(1000, int(self.current_batch_size * 0.2))
    print(f"Processing remaining {len(remaining_triples)} triples in emergency mode")
    
    total_processed = 0
    for i in range(0, len(remaining_triples), emergency_batch_size):
        chunk = remaining_triples[i:i+emergency_batch_size]
        total_processed += len(chunk)
        self._process_emergency_chunk(chunk)
        gc.collect()
  
    self.current_batch_size = max(self.min_batch_size, int(self.current_batch_size * 0.5))
    print(f"EMERGENCY: Processed {total_processed} triples, reduced next batch to {self.current_batch_size}")
    return total_processed
  
  def _process_emergency_chunk(self, chunk):
    # FIX: emergency mode now uses exactly the same per-triple logic as the normal path
    # (before, it counted "literals" by looking for quote characters and skipped the
    # property->object vocabulary relations, so results depended on memory pressure).
    for row in chunk:
        self._process_row(row)
    self.storage.commit()
    gc.collect()
    if hasattr(self.storage, 'conn'):
        self.storage.conn.execute("PRAGMA shrink_memory")

  @staticmethod
  def _term(row: Dict, var: str):
    """Return (value, type) of a SPARQL JSON binding. type is 'uri', 'literal',
    'typed-literal' or 'bnode'. Using the real term type instead of
    value.startswith('http') stops literals such as "http://..." being treated as IRIs."""
    term = row.get(var)
    if isinstance(term, dict):
        return term.get('value'), term.get('type')
    if isinstance(term, str):
        return term, ('uri' if term.startswith(('http://', 'https://')) else 'literal')
    return None, None

  def _process_row(self, row: Dict):
    s, s_type = self._term(row, 's')
    p, _ = self._term(row, 'p')
    o, o_type = self._term(row, 'o')

    s_is_iri = s_type == 'uri'
    o_is_iri = o_type == 'uri'

    # Degree counts: triples whose subject / object is an IRI.
    if s_is_iri:
        self.storage.update_metric('total_out_degree', int_value=1)
    if o_is_iri:
        self.storage.update_metric('total_in_degree', int_value=1)

   
    if s_is_iri and o_is_iri and p != RDF_TYPE:
        s_domain = extract_domain(s)
        o_domain = extract_domain(o)
        if s_domain != "invalid" and o_domain != "invalid":
            if s_domain != o_domain:
                self.storage.update_metric('external_links', int_value=1)
            else:
                self.storage.update_metric('internal_links', int_value=1)

    # Class usage (only IRI classes).
    if p == RDF_TYPE and o_is_iri:
        class_vocab = extract_namespace(o)
        self.storage.add_class_count(class_vocab, o)
        if s_is_iri and class_vocab != "invalid":
            self.storage.add_subject_vocab(s, class_vocab)

    # Property usage + vocabulary co-usage (which vocabularies describe this subject).
    # Blank-node subjects are skipped: their labels are not stable across batch requests.
    if p:
        p_vocab = extract_namespace(p)
        self.storage.add_property_count(p_vocab, p)
        if s_is_iri and p_vocab != "invalid":
            self.storage.add_subject_vocab(s, p_vocab)

  def get_final_counts(self) -> Dict:
        return self.storage.get_final_counts()

  def close(self):
     self.storage.close()
     self.batch_reporter.save_to_file()  
     

def analyze_vocabulary_network(pairs, subjects_per_vocab: Dict[str, int]) -> Dict[str, Any]:
    """Undirected vocabulary co-usage network: two vocabularies are linked when they are
    used to describe the same subject; the edge weight is the number of such subjects.
    Centralities use plain (unweighted) shortest paths; the weights are reported in
    "edges". Weighted distances let a few very weak links dominate closeness."""
    G = nx.Graph()
    for vocab, n in subjects_per_vocab.items():
        G.add_node(vocab, subjects=n)
    for a, b, n in pairs:
        G.add_edge(a, b, weight=n)

    if G.number_of_edges() == 0:
        return {}

    graph_metrics = {
        "number_of_nodes": G.number_of_nodes(),
        "number_of_edges": G.number_of_edges(),
        "is_directed": False,
        "is_connected": nx.is_connected(G),
        "number_connected_components": nx.number_connected_components(G),
        "density": round(nx.density(G), 4),
    }

    centralities = calculate_centralities(G)
    results = {
        "graph_metrics": graph_metrics,
        "definition": "co-usage: vocabularies linked when they describe the same subject "
                      "(weight = shared subjects; unweighted shortest paths)",
        "centralities": {"closeness": {}, "betweenness": {}},
        "subjects_per_vocabulary": dict(sorted(subjects_per_vocab.items(), key=lambda x: -x[1])),
        "edges": [{"source": a, "target": b, "subjects": n}
                  for a, b, n in sorted(pairs, key=lambda x: -x[2])],
    }
    for centrality_type in ["closeness", "betweenness"]:
        data = centralities.get(centrality_type + "_centrality")
        if data:
            top = sorted(data.items(), key=lambda x: (-x[1], x[0]))[:20]
            results["centralities"][centrality_type] = dict(top)
    return results

def process_metrics(visualizer=None) -> Dict[str, Any]:
    metrics = {
        "total_triples": 0,
        "unique_subjects": 0,
        "unique_predicates": 0,
        "unique_objects": 0,
        "total_literals": 0,
        "distinct_classes": 0,
       
        "vcs": [],
        "vps": [],
        "distinct_vocabularies": 0,
    
        
        "blank_nodes": {"blankNodeCount": 0},
        "class_hierarchy_depth": 0,
        "property_hierarchy_depth": 0,
        "vocabulary_network": {},
        "internal_links": 0,
        "external_links": 0,
        "total_out_degree": 0,
        "total_in_degree": 0,
        "per_graph_metrics": {
            "triples": {},
            "subjects": {},
            "predicates": {},
            "objects": {},
            "literals": {}
           
        }
    }

    emit_progress({"type": "stage", "stage": "counts",
                   "message": "Server-side counts (direct SPARQL queries)"})

    for metric in ["triples_per_graph", "subjects_per_graph", "predicates_per_graph",
                  "objects_per_graph", "literals_per_graph"]:
        try:
            data = query_fuseki(QUERIES[metric])
            if not data or "results" not in data:
                continue

            for result in data["results"]["bindings"]:
                graph_uri = result["g"]["value"]
                count = int(result["count"]["value"])
                
                metric_key = {
                    "triples_per_graph": "triples",
                    "subjects_per_graph": "subjects",
                    "predicates_per_graph": "predicates",
                    "objects_per_graph": "objects",
                    "literals_per_graph": "literals"
                }[metric]
                
                metrics["per_graph_metrics"][metric_key][graph_uri] = count

        except Exception as e:
            print(f"Error processing {metric}: {str(e)}")

   
    for metric in ["total_triples", "unique_subjects", "unique_predicates",
                  "unique_objects", "total_literals", "blank_nodes"]:
        try:
            data = query_fuseki(QUERIES[metric])
            if not data or "results" not in data:
                # Leave the metric out instead of silently reporting 0.
                print(f"Could not compute {metric}; it will be left out of the output")
                if metric == "blank_nodes":
                    metrics[metric]["blankNodeCount"] = None
                else:
                    metrics[metric] = None
                continue

            bindings = data["results"]["bindings"]
            if not bindings:
                continue

            if metric == "blank_nodes":
                result = bindings[0]
                metrics[metric]["blankNodeCount"] = int(result.get("blankNodeCount", {}).get("value", 0))
            
            elif metric in ["total_triples", "unique_subjects", "unique_predicates", 
                          "unique_objects", "total_literals"]:
                result = bindings[0]
                value = result.get("count", result.get("totalLiterals", {})).get("value", 0)
                metrics[metric] = int(value) if value else 0

        except Exception as e:
            print(f"Error processing {metric}: {str(e)}")

    emit_progress({"type": "stage", "stage": "hierarchy",
                   "message": "Hierarchy depths (class, property, SKOS concept)"})
    for metric, predicate, inverse in [("class_hierarchy_depth", RDFS_SUBCLASSOF, None),
                                       ("property_hierarchy_depth", RDFS_SUBPROPERTYOF, None),
                                       ("concept_hierarchy_depth", SKOS_BROADER, SKOS_NARROWER)]:
        try:
            depth = compute_hierarchy_depth(predicate, inverse)
            if depth is None:
                print(f"Could not compute {metric}; it will be left out of the output")
            metrics[metric] = depth
        except Exception as e:
            print(f"Error processing {metric}: {str(e)}")
            metrics[metric] = None

    
    print("\nbatch processing")
    emit_progress({"type": "stage", "stage": "batches",
                   "message": "Client-side analysis in memory-adaptive batches",
                   "total_triples": metrics["total_triples"]})
    processor = None

    try:
        processor = TripleProcessor(max_memory_mb=MAX_MEMORY_MB)
        
        processed_total = batch_query_fuseki(
            query_template="SELECT ?g ?s ?p ?o WHERE { GRAPH ?g { ?s ?p ?o } }",
            processor=processor,
            initial_batch_size=100000
        )
        
        metrics["processed_triples"] = processed_total
        if metrics["total_triples"] is None:
            metrics["complete"] = None
            print(f"Completeness unknown: {processed_total:,} triples processed, "
                  "but the endpoint did not return a total to compare with")
        elif processed_total != metrics["total_triples"]:
            metrics["complete"] = False
            print(f"WARNING: batch processing saw {processed_total:,} triples but the dataset has "
                  f"{metrics['total_triples']:,}; batch-based metrics may be incomplete")
            emit_progress({"type": "warning", "message":
                           f"Processed {processed_total:,} of {metrics['total_triples']:,} triples"})
        else:
            metrics["complete"] = True
            print(f"Completeness check passed: {processed_total:,} triples processed")

        batch_results = processor.get_final_counts()
        metrics["server_row_limit"] = processor.server_row_limit

        metrics["vcs"] = batch_results["vcs"]
        metrics["vps"] = batch_results["vps"]
        metrics["distinct_classes"] = len(batch_results["vcs"])
        
        metrics["internal_links"] = batch_results["metrics"]["internal_links"]
        metrics["external_links"] = batch_results["metrics"]["external_links"]
        metrics["total_out_degree"] = batch_results["metrics"]["total_out_degree"]
        metrics["total_in_degree"] = batch_results["metrics"]["total_in_degree"]
        
        all_vocabularies = set()
        for entry in batch_results["vcs"] + batch_results["vps"]:
            if entry["vocabulary"] != "invalid":
                all_vocabularies.add(entry["vocabulary"])

        metrics["vocabularies"] = sorted(all_vocabularies)
        metrics["distinct_vocabularies"] = len(all_vocabularies)
        
        # Vocabulary co-usage network over all vocabularies (rdf included, like in
        # the other statistics).
        cousage = processor.storage.get_vocab_cousage()
        network_metrics = analyze_vocabulary_network(cousage["pairs"],
                                                     cousage["subjects_per_vocab"])
        if network_metrics:
            print(f"\nvocab network: {network_metrics['graph_metrics']['number_of_nodes']} "
                  f"vocabularies, {network_metrics['graph_metrics']['number_of_edges']} links")
            metrics["vocabulary_network"] = network_metrics
        else:
            print("No vocabularies used together on the same subject; no network")
   
    finally:
        if processor is not None:
            processor.close()
       

    return metrics

def _int_literal(value):
    return Literal(int(value), datatype=XSD.integer)


def _decimal_literal(value):
    
    return Literal(f"{float(value):.6f}", datatype=XSD.decimal)


def _top_centrality_vocabs(network, top_n=5):
    centralities = network.get("centralities", {})
    closeness = centralities.get("closeness", {})
    betweenness = centralities.get("betweenness", {})
    top = set()
    for scores in (closeness, betweenness):
        for vocab, _ in sorted(scores.items(), key=lambda x: (-x[1], x[0]))[:top_n]:
            top.add(vocab)
    return sorted(top), closeness, betweenness


def create_void_metadata(dataset_uri, metrics, profile_uri=None, endpoint=None, created=None):

    g = Graph()
    g.bind("void", VOID)
    g.bind("myvoid", MYVOID)
    g.bind("xsd", XSD)
    g.bind("dcterms", DCTERMS)
    g.bind("foaf", FOAF)

    ds = dataset_uri
    g.add((ds, RDF.type, VOID.Dataset))
    if endpoint:
        g.add((ds, VOID.sparqlEndpoint, URIRef(endpoint)))

    # One description per run: when and how completely the dataset was profiled.
    if profile_uri is not None:
        g.add((profile_uri, RDF.type, VOID.DatasetDescription))
        g.add((profile_uri, FOAF.primaryTopic, ds))
        if created is not None:
            g.add((profile_uri, DCTERMS.created, created))
        if metrics.get("processed_triples") is not None:
            g.add((profile_uri, MYVOID.processedTriples, _int_literal(metrics["processed_triples"])))
        if metrics.get("complete") is not None:
            g.add((profile_uri, MYVOID.complete, Literal(bool(metrics["complete"]))))

    def add_int(subject, prop, key):
        value = metrics.get(key)
        if value is not None:
            g.add((subject, prop, _int_literal(value)))

   
    add_int(ds, VOID.triples, "total_triples")
    add_int(ds, VOID.distinctSubjects, "unique_subjects")
    add_int(ds, VOID.properties, "unique_predicates")
    add_int(ds, VOID.distinctObjects, "unique_objects")
    add_int(ds, VOID.classes, "distinct_classes")

   
    add_int(ds, MYVOID.literals, "total_literals")
    blank_nodes = metrics.get("blank_nodes", {}).get("blankNodeCount")
    if blank_nodes is not None:
        g.add((ds, MYVOID.blankNodeCount, _int_literal(blank_nodes)))
    add_int(ds, MYVOID.distinctVocabularies, "distinct_vocabularies")
    add_int(ds, MYVOID.classHierarchyDepth, "class_hierarchy_depth")
    add_int(ds, MYVOID.propertyHierarchyDepth, "property_hierarchy_depth")
    add_int(ds, MYVOID.conceptHierarchyDepth, "concept_hierarchy_depth")
    add_int(ds, MYVOID.internalLinks, "internal_links")
    add_int(ds, MYVOID.externalLinks, "external_links")
    add_int(ds, MYVOID.totalOutDegree, "total_out_degree")
    add_int(ds, MYVOID.totalInDegree, "total_in_degree")

    
    for vocab in metrics.get("vocabularies", []):
        g.add((ds, VOID.vocabulary, URIRef(vocab)))

    
    for entry in metrics.get("vcs", []):
        part = BNode()
        g.add((ds, VOID.classPartition, part))
        g.add((part, RDF.type, VOID.Dataset))
        g.add((part, VOID["class"], URIRef(entry["class"])))
        g.add((part, MYVOID.classUsageCount, _int_literal(entry["usageCount"])))

    # FIX: a property's usage count is a number of TRIPLES, so the VoID term is
    # void:triples (void:entities means number of distinct entities).
    for entry in metrics.get("vps", []):
        part = BNode()
        g.add((ds, VOID.propertyPartition, part))
        g.add((part, RDF.type, VOID.Dataset))
        g.add((part, VOID.property, URIRef(entry["property"])))
        g.add((part, VOID.triples, _int_literal(entry["usageCount"])))

    network = metrics.get("vocabulary_network") or {}
    if "centralities" in network:
        top_vocabs, closeness, betweenness = _top_centrality_vocabs(network)
        for vocab in top_vocabs:
            obs = BNode()
            g.add((ds, MYVOID.vocabularyCentralityObservation, obs))
            g.add((obs, RDF.type, MYVOID.VocabularyCentrality))
            g.add((obs, MYVOID.vocabulary, URIRef(vocab)))  # FIX: IRI, not a plain string
            g.add((obs, MYVOID.closenessCentrality, _decimal_literal(closeness.get(vocab, 0.0))))
            g.add((obs, MYVOID.betweennessCentrality, _decimal_literal(betweenness.get(vocab, 0.0))))

    per_graph = metrics.get("per_graph_metrics", {})
    per_graph_props = {
        "subjects": VOID.distinctSubjects,
        "predicates": VOID.properties,
        "objects": VOID.distinctObjects,
        "literals": MYVOID.literals,
    }
    for graph_uri, count in per_graph.get("triples", {}).items():
        graph_node = URIRef(graph_uri)
        g.add((ds, VOID.subset, graph_node))
        g.add((graph_node, RDF.type, VOID.Dataset))
        g.add((graph_node, VOID.triples, _int_literal(count)))
        for metric_type, prop in per_graph_props.items():
            counts = per_graph.get(metric_type, {})
            if counts:  # query succeeded; a graph missing from the GROUP BY result has 0
                g.add((graph_node, prop, _int_literal(counts.get(graph_uri, 0))))

    return g


def create_data_cube(dataset_uri, metrics, profile_uri=None, created=None):
    # Dimensions, measures and structures are shared by all runs; data sets and
    # observations belong to one run, so cubes of several runs can be merged.
    run_base = f"{profile_uri}/" if profile_uri is not None else DATA_CUBE_BASE
   
    g = Graph()
    g.bind("qb", QB)
    g.bind("metric", METRIC)
    g.bind("xsd", XSD)
    g.bind("dcterms", DCTERMS)
    g.bind("rdfs", RDFS)

    dimensions = {
        "graph": URIRef(f"{DATA_CUBE_BASE}dimension/graph"),
        "metric_type": URIRef(f"{DATA_CUBE_BASE}dimension/metricType"),
        "vocabulary": URIRef(f"{DATA_CUBE_BASE}dimension/vocabulary"),
        "class": URIRef(f"{DATA_CUBE_BASE}dimension/class"),
        "property": URIRef(f"{DATA_CUBE_BASE}dimension/property"),
    }
    for key, label in [("graph", "Graph"), ("metric_type", "Metric Type"),
                       ("vocabulary", "Vocabulary"), ("class", "Class"),
                       ("property", "Property")]:
        g.add((dimensions[key], RDF.type, RDF.Property))
        g.add((dimensions[key], RDF.type, QB.DimensionProperty))
        g.add((dimensions[key], RDFS.label, Literal(label)))
        g.add((dimensions[key], RDFS.range, RDFS.Resource))

    count_measure = URIRef(f"{DATA_CUBE_BASE}measure/count")
    value_measure = URIRef(f"{DATA_CUBE_BASE}measure/value")
    for measure_uri, label, datatype in [(count_measure, "Count", XSD.integer),
                                         (value_measure, "Value", XSD.decimal)]:
        g.add((measure_uri, RDF.type, RDF.Property))
        g.add((measure_uri, RDF.type, QB.MeasureProperty))
        g.add((measure_uri, RDFS.label, Literal(label)))
        g.add((measure_uri, RDFS.range, datatype))

    metric_types = {
        "total_triples": "totalTriples",
        "distinct_subjects": "distinctSubjects",
        "distinct_predicates": "distinctPredicates",
        "distinct_objects": "distinctObjects",
        "distinct_classes": "distinctClasses",
        "total_literals": "totalLiterals",
        "blank_nodes": "blankNodes",
        "total_out_degree": "totalOutDegree",
        "total_in_degree": "totalInDegree",
        "internal_links": "internalLinks",
        "external_links": "externalLinks",
        "graph_triples": "graphTriples",
        "graph_subjects": "graphSubjects",
        "graph_predicates": "graphPredicates",
        "graph_objects": "graphObjects",
        "graph_literals": "graphLiterals",
        "class_usage": "classUsage",
        "property_usage": "propertyUsage",
        "class_hierarchy_depth": "classHierarchyDepth",
        "property_hierarchy_depth": "propertyHierarchyDepth",
        "concept_hierarchy_depth": "conceptHierarchyDepth",
        "distinct_vocabularies": "distinctVocabularies",
        "closeness_centrality": "closenessCentrality",
        "betweenness_centrality": "betweennessCentrality",
    }
    metric_types = {k: URIRef(f"{DATA_CUBE_BASE}metricType/{v}") for k, v in metric_types.items()}
    for uri in metric_types.values():
        g.add((uri, RDF.type, RDFS.Resource))
        g.add((uri, RDFS.label, Literal(uri.rsplit("/", 1)[-1])))

    # cube key -> (URI suffix, label, dimension keys in order, measure)
    cube_defs = {
        "structural": ("structural", "Dataset-Level Structural Metrics", ["metric_type"], count_measure),
        "per_graph": ("perGraph", "Per-Graph Analytical Metrics", ["graph", "metric_type"], count_measure),
        "class_usage": ("classUsage", "Class Usage Counts", ["vocabulary", "class", "metric_type"], count_measure),
        "property_usage": ("propertyUsage", "Property Usage Counts", ["vocabulary", "property", "metric_type"], count_measure),
        "hierarchy": ("hierarchy", "Hierarchy and Vocabulary Metrics", ["metric_type"], count_measure),
        "vocabulary_network": ("vocabularyNetwork", "Inter-Vocabulary Network Metrics", ["vocabulary", "metric_type"], value_measure),
    }
    if created is None:
        created = Literal(datetime.now().isoformat(), datatype=XSD.dateTime)
    datasets = {}
    cube_measure = {}
    cube_dims = {}
    for key, (suffix, label, dim_keys, measure_uri) in cube_defs.items():
        cube_ds = URIRef(f"{run_base}dataset/{suffix}")
        dsd = URIRef(f"{DATA_CUBE_BASE}dsd/{suffix}")
        g.add((dsd, RDF.type, QB.DataStructureDefinition))
        for order, dim_key in enumerate(dim_keys, start=1):
            spec = BNode()
            g.add((dsd, QB.component, spec))
            g.add((spec, RDF.type, QB.ComponentSpecification))
            g.add((spec, QB.dimension, dimensions[dim_key]))
            g.add((spec, QB.order, Literal(order, datatype=XSD.integer)))
        spec = BNode()
        g.add((dsd, QB.component, spec))
        g.add((spec, RDF.type, QB.ComponentSpecification))
        g.add((spec, QB.measure, measure_uri))

        g.add((cube_ds, RDF.type, QB.DataSet))
        g.add((cube_ds, RDFS.label, Literal(label)))
        g.add((cube_ds, DCTERMS.created, created))
        g.add((cube_ds, DCTERMS.source, dataset_uri))
        g.add((cube_ds, QB.structure, dsd))
        datasets[key] = cube_ds
        cube_measure[key] = measure_uri
        cube_dims[key] = dim_keys

    obs_counter = 0

    def as_term(value):
        if isinstance(value, URIRef):
            return value
        if isinstance(value, str) and value.startswith(("http://", "https://", "urn:")):
            return URIRef(value)
        return Literal(value)

    def add_observation(cube_key, dims, measure_value):
        nonlocal obs_counter
        if measure_value is None:
            return
        missing = set(cube_dims[cube_key]) - set(dims)
        if missing:
            raise ValueError(f"Observation in {cube_key} is missing dimensions {missing}")
        obs_counter += 1
        obs_uri = URIRef(f"{run_base}observation/{obs_counter}")
        g.add((obs_uri, RDF.type, QB.Observation))
        g.add((obs_uri, QB.dataSet, datasets[cube_key]))
        for dim_key, value in dims.items():
            g.add((obs_uri, dimensions[dim_key], as_term(value)))
        measure_uri = cube_measure[cube_key]
        if measure_uri == count_measure:
            g.add((obs_uri, measure_uri, _int_literal(measure_value)))
        else:
            g.add((obs_uri, measure_uri, _decimal_literal(measure_value)))

    structural_metrics = {
        "total_triples": metrics.get("total_triples"),
        "distinct_subjects": metrics.get("unique_subjects"),
        "distinct_predicates": metrics.get("unique_predicates"),
        "distinct_objects": metrics.get("unique_objects"),
        "total_literals": metrics.get("total_literals"),
        "distinct_classes": metrics.get("distinct_classes"),
        "blank_nodes": metrics.get("blank_nodes", {}).get("blankNodeCount"),
        "total_out_degree": metrics.get("total_out_degree"),
        "total_in_degree": metrics.get("total_in_degree"),
        "internal_links": metrics.get("internal_links"),
        "external_links": metrics.get("external_links"),
    }
    for metric_key, value in structural_metrics.items():
        add_observation("structural", {"metric_type": metric_types[metric_key]}, value)

    per_graph = metrics.get("per_graph_metrics", {})
    graph_metric_mapping = {
        "triples": "graph_triples",
        "subjects": "graph_subjects",
        "predicates": "graph_predicates",
        "objects": "graph_objects",
        "literals": "graph_literals",
    }
    for graph_uri in per_graph.get("triples", {}):
        for metric_type, metric_key in graph_metric_mapping.items():
            counts = per_graph.get(metric_type, {})
            value = counts.get(graph_uri, 0) if counts else None
            add_observation("per_graph",
                            {"graph": graph_uri, "metric_type": metric_types[metric_key]},
                            value)

    for entry in metrics.get("vcs", []):
        add_observation("class_usage",
                        {"vocabulary": entry["vocabulary"], "class": entry["class"],
                         "metric_type": metric_types["class_usage"]},
                        entry["usageCount"])

    for entry in metrics.get("vps", []):
        add_observation("property_usage",
                        {"vocabulary": entry["vocabulary"], "property": entry["property"],
                         "metric_type": metric_types["property_usage"]},
                        entry["usageCount"])

    for metric_key in ["class_hierarchy_depth", "property_hierarchy_depth",
                       "concept_hierarchy_depth", "distinct_vocabularies"]:
        add_observation("hierarchy", {"metric_type": metric_types[metric_key]},
                        metrics.get(metric_key))

    network = metrics.get("vocabulary_network") or {}
    if "centralities" in network:
        top_vocabs, closeness, betweenness = _top_centrality_vocabs(network)
        for vocab in top_vocabs:
            add_observation("vocabulary_network",
                            {"vocabulary": vocab, "metric_type": metric_types["closeness_centrality"]},
                            closeness.get(vocab, 0.0))
            add_observation("vocabulary_network",
                            {"vocabulary": vocab, "metric_type": metric_types["betweenness_centrality"]},
                            betweenness.get(vocab, 0.0))

    print("Data Cube creation completed!")
    return g

def upload_to_fuseki(file_path: str, graph_name: str):
    if not FUSEKI_UPLOAD_URL:
        print("Upload skipped: FUSEKI_UPLOAD_URL is not set")
        return
    try:
        with open(file_path, 'rb') as f:
           
            response = requests.put(
                f"{FUSEKI_UPLOAD_URL}?graph={graph_name}",
                data=f,
                headers={"Content-Type": "text/turtle"},
                timeout=600
            )
        if response.status_code in (200, 201, 204):
            print(f"Uploaded {file_path} to {graph_name}")
        else:
            print(f"Upload failed: {response.status_code} - {response.text}")
    except Exception as e:
        print(f"Upload error: {str(e)}")

def main():
    print("analysing")

    visualizer = None
    try:
        print("\ndata collection")
        

       
        metrics = process_metrics()

        if not metrics:
            print("Failed to get metrics. Exiting.")
            emit_progress({"type": "error", "message": "Failed to get metrics"})
            return

        
        now = datetime.now().replace(microsecond=0)
        created = Literal(now.isoformat(), datatype=XSD.dateTime)
        dataset_uri = dataset_identity(FUSEKI_QUERY_URL, SELECTED_GRAPHS)
        profile_uri = URIRef(f"{BASE}profile/{dataset_uri.rsplit('/', 1)[-1]}/"
                             f"{now.strftime('%Y%m%dT%H%M%S')}")

        with open("metrics.json", "w", encoding="utf-8") as f:
            json.dump({"endpoint": FUSEKI_QUERY_URL, "max_memory_mb": MAX_MEMORY_MB,
                       "selected_graphs": SELECTED_GRAPHS, "dataset_uri": str(dataset_uri),
                       "profile_uri": str(profile_uri), "created": now.isoformat(),
                       "metrics": metrics},
                      f, indent=2, default=lambda o: sorted(o) if isinstance(o, set) else str(o))

    


       
        print("\nMetadata")
        void_graph = create_void_metadata(dataset_uri, metrics, profile_uri=profile_uri,
                                          endpoint=FUSEKI_QUERY_URL, created=created)
        void_graph.serialize("void.ttl", format="turtle")
        cube_graph = create_data_cube(dataset_uri, metrics, profile_uri=profile_uri,
                                      created=created)
        cube_graph.serialize("cube.ttl", format="turtle")

        
        
       #upload_to_fuseki("void.ttl", METADATA_BASE + "main")
        #upload_to_fuseki("cube.ttl", DATA_CUBE_BASE + "main")

        print("\nAnalysis completed successfully!")
        emit_progress({"type": "done", "message": "Analysis completed"})

    except Exception as e:
        print(f"\nError during processing: {str(e)}")
        traceback.print_exc()
        emit_progress({"type": "error", "message": str(e)})
    finally:
        print("Cleanup completed. Exiting program.")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Profile the named graphs of a SPARQL endpoint.")
    parser.add_argument("--endpoint", required=True,
                        help="SPARQL query URL, e.g. http://localhost:3030/<dataset>/query")
    parser.add_argument("--memory", type=int, help=f"client memory limit in MB (default: {MAX_MEMORY_MB})")
    parser.add_argument("--graph", action="append",
                        help="named graph IRI to analyse; repeat for several (default: all data graphs)")
    parser.add_argument("--progress-file", help="write live progress events (JSON lines) to this file")
    args = parser.parse_args()
    configure(endpoint=args.endpoint, max_memory_mb=args.memory,
              graphs=args.graph, progress_file=args.progress_file)
    main()