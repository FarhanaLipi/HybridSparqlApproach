import hashlib
import sqlite3
import tempfile
import os
import psutil
from typing import Dict, List, Set, Any, Tuple

class SQLiteIntermediateStore:
    def __init__(self, max_memory_mb, db_path=":memory:", spill_threshold=0.85):
       
       
        self.max_memory_mb = max_memory_mb
        self.spill_threshold = spill_threshold
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path)
        self._create_tables()
        self.process = psutil.Process(os.getpid())
        self._ops_since_check = 0
        
    def _create_tables(self):
       
        cursor = self.conn.cursor()
        
      
        cursor.execute("PRAGMA temp_store = MEMORY;")
        cursor.execute("PRAGMA journal_mode = MEMORY;")
        cursor.execute("PRAGMA synchronous = OFF;")
        cursor.execute("PRAGMA cache_size = -10000;")  
        
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS class_counts (
            vocab TEXT,
            class_uri TEXT,
            count INTEGER,
            PRIMARY KEY (vocab, class_uri)
        )
        """)
        
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS property_counts (
            vocab TEXT,
            property_uri TEXT,
            count INTEGER,
            PRIMARY KEY (vocab, property_uri)
        )
        """)
        
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS vocabulary_relations (
            source_vocab TEXT,
            target_vocab TEXT,
            PRIMARY KEY (source_vocab, target_vocab)
        )
        """)
        
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS entity_degrees (
            entity_uri TEXT PRIMARY KEY,
            degree INTEGER
        )
        """)
        
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS metrics (
            metric_name TEXT PRIMARY KEY,
            int_value INTEGER,
            set_count INTEGER
        )
        """)
        
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS metrics_sets (
            metric_name TEXT,
            item TEXT,
            PRIMARY KEY (metric_name, item)
        )
        """)

        # Vocabulary co-usage: which vocabularies describe each subject. A subject's
        # triples are spread over many batches, so this has to persist for the whole
        # run; it grows with the number of subjects and is what usually triggers the
        # spill to disk. Subjects are stored as 64-bit hashes, vocabularies as ids.
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS vocab_ids (
            id INTEGER PRIMARY KEY,
            vocab TEXT UNIQUE
        )
        """)
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS subject_vocab (
            subject INTEGER,
            vocab_id INTEGER,
            PRIMARY KEY (subject, vocab_id)
        ) WITHOUT ROWID
        """)
        self._vocab_ids: Dict[str, int] = {}

        self.conn.commit()
    
    def commit(self):
        self.conn.commit()

    def _check_memory(self) -> bool:
        # Reading the process RSS on every single write is expensive; check every 5000 writes.
        self._ops_since_check += 1
        if self._ops_since_check < 5000:
            return False
        self._ops_since_check = 0
        current_mem = self.process.memory_info().rss / (1024 ** 2)  # MB
        
        
        memory_pressure = current_mem / self.max_memory_mb
        
        if memory_pressure > self.spill_threshold and self.db_path == ":memory:":
            self._spill_to_disk()
            return True
        return False
    
    def _spill_to_disk(self):
       
        try:
           
            temp_db = tempfile.NamedTemporaryFile(suffix='.db', delete=False)
            temp_path = temp_db.name
            temp_db.close() 
            
            print(f"Memory threshold exceeded, spilling to disk ")
            
           
            self.conn.commit()  # flush pending writes before copying
            disk_conn = sqlite3.connect(temp_path)
            
           
            self.conn.backup(disk_conn)
            
            
            self.conn.close()
            self.conn = disk_conn
            self.db_path = temp_path
            
           
            cursor = self.conn.cursor()
            cursor.execute("PRAGMA journal_mode = WAL;")
            cursor.execute("PRAGMA synchronous = NORMAL;")
            self.conn.commit()
            
        except Exception as e:
            print(f"Error during spilling to disk: {str(e)}")
            raise
    
    def add_class_count(self, vocab: str, class_uri: str, count: int = 1):
        self._check_memory()
        cursor = self.conn.cursor()
        cursor.execute("""
        INSERT INTO class_counts (vocab, class_uri, count)
        VALUES (?, ?, ?)
        ON CONFLICT(vocab, class_uri) DO UPDATE SET count = count + ?
        """, (vocab, class_uri, count, count))
    
    def add_property_count(self, vocab: str, property_uri: str, count: int = 1):
        self._check_memory()
        cursor = self.conn.cursor()
        cursor.execute("""
        INSERT INTO property_counts (vocab, property_uri, count)
        VALUES (?, ?, ?)
        ON CONFLICT(vocab, property_uri) DO UPDATE SET count = count + ?
        """, (vocab, property_uri, count, count))
    
    def add_vocabulary_relation(self, source_vocab: str, target_vocab: str):
        self._check_memory()
        cursor = self.conn.cursor()
        cursor.execute("""
        INSERT OR IGNORE INTO vocabulary_relations (source_vocab, target_vocab)
        VALUES (?, ?)
        """, (source_vocab, target_vocab))
    
    def add_subject_vocab(self, subject: str, vocab: str):
        """Record that `vocab` is used to describe `subject`."""
        self._check_memory()
        cursor = self.conn.cursor()
        vocab_id = self._vocab_ids.get(vocab)
        if vocab_id is None:
            cursor.execute("INSERT OR IGNORE INTO vocab_ids (vocab) VALUES (?)", (vocab,))
            cursor.execute("SELECT id FROM vocab_ids WHERE vocab = ?", (vocab,))
            vocab_id = self._vocab_ids[vocab] = cursor.fetchone()[0]
        subject_key = int.from_bytes(
            hashlib.blake2b(subject.encode("utf-8"), digest_size=8).digest(), "big", signed=True)
        cursor.execute("INSERT OR IGNORE INTO subject_vocab (subject, vocab_id) VALUES (?, ?)",
                       (subject_key, vocab_id))

    def get_vocab_cousage(self, exclude: Tuple[str, ...] = ()) -> Dict[str, Any]:
        """Pairs of vocabularies used for the same subject, with the number of such
        subjects, plus the number of subjects each vocabulary describes.
        Runs inside SQLite (on disk after a spill), so memory stays bounded."""
        self.conn.commit()
        cursor = self.conn.cursor()
        placeholders = ",".join("?" * len(exclude)) or "''"
        cursor.execute(f"""
        SELECT va.vocab, vb.vocab, COUNT(*)
        FROM subject_vocab a
        JOIN subject_vocab b ON a.subject = b.subject AND a.vocab_id < b.vocab_id
        JOIN vocab_ids va ON va.id = a.vocab_id
        JOIN vocab_ids vb ON vb.id = b.vocab_id
        WHERE va.vocab NOT IN ({placeholders}) AND vb.vocab NOT IN ({placeholders})
        GROUP BY a.vocab_id, b.vocab_id
        """, exclude + exclude)
        pairs = [(a, b, n) for a, b, n in cursor.fetchall()]
        cursor.execute(f"""
        SELECT v.vocab, COUNT(*) FROM subject_vocab s JOIN vocab_ids v ON v.id = s.vocab_id
        WHERE v.vocab NOT IN ({placeholders}) GROUP BY s.vocab_id
        """, exclude)
        subjects_per_vocab = dict(cursor.fetchall())
        return {"pairs": pairs, "subjects_per_vocab": subjects_per_vocab}

    def add_entity_degree(self, entity_uri: str, degree: int = 1):
        self._check_memory()
        cursor = self.conn.cursor()
        cursor.execute("""
        INSERT INTO entity_degrees (entity_uri, degree)
        VALUES (?, ?)
        ON CONFLICT(entity_uri) DO UPDATE SET degree = degree + ?
        """, (entity_uri, degree, degree))
    
    def update_metric(self, metric_name: str, int_value: int = None, set_item: str = None):
        self._check_memory()
        cursor = self.conn.cursor()
        
        if int_value is not None:
            cursor.execute("""
            INSERT INTO metrics (metric_name, int_value)
            VALUES (?, ?)
            ON CONFLICT(metric_name) DO UPDATE SET int_value = int_value + ?
            """, (metric_name, int_value, int_value))
        
        if set_item is not None:
            cursor.execute("""
            INSERT OR IGNORE INTO metrics_sets (metric_name, item)
            VALUES (?, ?)
            """, (metric_name, set_item))
            
    
    def get_final_counts(self) -> Dict[str, Any]:
        self.conn.commit()
        cursor = self.conn.cursor()
        
        cursor.execute("SELECT vocab, class_uri, count FROM class_counts ORDER BY count DESC")
        vcs = [
            {"vocabulary": row[0], "class": row[1], "usageCount": row[2]}
            for row in cursor.fetchall()
        ]
        
        cursor.execute("SELECT vocab, property_uri, count FROM property_counts ORDER BY count DESC")
        vps = [
            {"vocabulary": row[0], "property": row[1], "usageCount": row[2]}
            for row in cursor.fetchall()
        ]
        
        cursor.execute("SELECT source_vocab, target_vocab FROM vocabulary_relations")
        vocab_relations = {}
        for row in cursor.fetchall():
            if row[0] not in vocab_relations:
                vocab_relations[row[0]] = set()
            vocab_relations[row[0]].add(row[1])
        
        cursor.execute("SELECT metric_name, int_value, set_count FROM metrics")
        metrics = {}
        for row in cursor.fetchall():
            metrics[row[0]] = row[1] if row[1] is not None else row[2]
        cursor.execute("SELECT metric_name, COUNT(*) FROM metrics_sets GROUP BY metric_name")
        for name, n in cursor.fetchall():
            metrics.setdefault(name, n)
        
        cursor.execute("SELECT SUM(degree) FROM entity_degrees")
        total_degree = cursor.fetchone()[0] or 0
        
        return {
            "vcs": vcs,
            "vps": vps,
            "vocabulary_relations": {k: list(v) for k, v in vocab_relations.items()},
            "metrics": {
                'triples': metrics.get('triples', 0),
                'distinctSubjects': metrics.get('subjects', 0),
                'distinctPredicates': metrics.get('predicates', 0),
                'distinctObjects': metrics.get('objects', 0),
                'distinctClasses': metrics.get('classes', 0),
                'literals': metrics.get('literals', 0),
                'blankNodes': metrics.get('blank_nodes', 0),
                'distinctEntities': metrics.get('entities', 0),
                'internal_links': metrics.get('internal_links', 0),
                'external_links': metrics.get('external_links', 0),
                'total_out_degree': metrics.get('total_out_degree', 0),
                'total_in_degree': metrics.get('total_in_degree', 0)
            },
            "degree_stats": {
                "total_out_degree": metrics.get('total_out_degree', 0),
                "total_in_degree": metrics.get('total_in_degree', 0)
            }
        }
    
    def close(self):
        """Close the database connection and clean up"""
        if hasattr(self, 'conn') and self.conn:
            self.conn.close()
        if hasattr(self, 'db_path') and self.db_path != ":memory:" and os.path.exists(self.db_path):
            try:
                os.unlink(self.db_path)
            except:
                pass
    
    def __del__(self):
        self.close()