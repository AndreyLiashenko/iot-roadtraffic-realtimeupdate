import json
import time
import threading
import numpy as np
from kafka import KafkaConsumer, errors
from flask import Flask, jsonify, send_from_directory
from flask_cors import CORS
from prometheus_client import Summary, Counter, start_http_server

from csr_graph import CSRGraph
from edge_mapper import EdgeMapper

# --- CONFIG ---
SERVICE_NAME = "sut-fuzzy-inference"
KAFKA_TOPIC_DATA = "traffic_updates"
KAFKA_TOPIC_RULES = "fuzzy-rules"
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
GRAPH_FILE = "irpin_drive_graph.graphml"
UI_API_PORT = 5004
METRICS_PORT = 9104

# Memory tuning
BATCH_SIZE = 500
BATCH_TIMEOUT = 1.0

DIMENSION_WEIGHTS = [1.0, 1.0, 2.5]

# --- METRICS ---
PROCESSING_TIME = Summary("message_processing_seconds", "Time spent", ["consumer_name"])
MESSAGE_COUNTER = Counter("messages_processed_total", "Total messages processed", ["consumer_name"])

# --- OPTIMIZED ENGINE (lower peak RAM) ---
class FuzzyInferenceEngine:
    def __init__(self, dim_weights):
        # float32 to cut memory + better cache
        self.weights_vec = np.asarray(dim_weights, dtype=np.float32)

        self.centers = np.empty((0, 3), dtype=np.float32)
        self.sigmas = np.empty((0, 3), dtype=np.float32)
        self.alphas = np.empty((0,), dtype=np.float32)

        # Work buffers (reused to avoid allocations)
        self._d_sq = None          # (N, K)
        self._weights = None       # (N, K)
        self._total = None         # (N,)
        self._final_alphas = None  # (N,)

        self._initialized = False

    def update_rules(self, centers, sigmas, alphas, weights):
        # weights param kept for compatibility (not used here)
        self.centers = np.asarray(centers, dtype=np.float32)
        self.sigmas = np.asarray(sigmas, dtype=np.float32)
        self.alphas = np.asarray(alphas, dtype=np.float32)
        self._initialized = True

        # Reset work buffers (sizes depend on K)
        self._d_sq = None
        self._weights = None

    def _ensure_buffers(self, n: int, k: int):
        # Allocate once per (N,K) shape, then reuse
        if self._d_sq is None or self._d_sq.shape != (n, k):
            self._d_sq = np.empty((n, k), dtype=np.float32)
            self._weights = np.empty((n, k), dtype=np.float32)

        if self._total is None or self._total.shape != (n,):
            self._total = np.empty((n,), dtype=np.float32)

        if self._final_alphas is None or self._final_alphas.shape != (n,):
            self._final_alphas = np.empty((n,), dtype=np.float32)

    def infer_alpha_batch(self, X_batch: np.ndarray) -> np.ndarray:
        """
        X_batch: view into pre-allocated buffer (N,3) float32
        Returns: (N,) float32
        """
        n = int(X_batch.shape[0])

        if not self._initialized or self.centers.shape[0] == 0:
            # allocate minimal output once
            self._ensure_buffers(n, 1)
            self._final_alphas[:n].fill(np.float32(0.5))
            return self._final_alphas[:n].copy()  # safe to return a standalone array

        k = int(self.centers.shape[0])
        self._ensure_buffers(n, k)

        # Compute squared Mahalanobis distance without broadcasting (lower peak RAM)
        # d_sq[i,k] = sum_j (( (X[i,j]-C[k,j])*w[j] )^2 / (sigma[k,j]^2 + eps) )
        eps = np.float32(1e-9)

        # Precompute denom per cluster (K,3)
        denom = (self.sigmas * self.sigmas) + eps  # float32

        # Fill d_sq column by column to avoid (N,K,3) tensor
        for kk in range(k):
            diff0 = (X_batch[:, 0] - self.centers[kk, 0]) * self.weights_vec[0]
            diff1 = (X_batch[:, 1] - self.centers[kk, 1]) * self.weights_vec[1]
            diff2 = (X_batch[:, 2] - self.centers[kk, 2]) * self.weights_vec[2]

            self._d_sq[:, kk] = (
                (diff0 * diff0) / denom[kk, 0] +
                (diff1 * diff1) / denom[kk, 1] +
                (diff2 * diff2) / denom[kk, 2]
            )

        # weights = exp(-0.5*d_sq)  (still (N,K) but no (N,K,3) peak)
        np.multiply(self._d_sq, np.float32(-0.5), out=self._d_sq)
        np.exp(self._d_sq, out=self._weights)

        # total per row
        self._total[:n] = np.sum(self._weights, axis=1, dtype=np.float32)

        # default: unknown state -> high alpha
        self._final_alphas[:n].fill(np.float32(0.9))

        safe_mask = self._total[:n] > np.float32(1e-9)
        if np.any(safe_mask):
            # numerator = weights @ alphas  for safe rows
            # using dot on a sliced view (allocates small temp but ok)
            numerator = np.dot(self._weights[safe_mask], self.alphas).astype(np.float32, copy=False)
            self._final_alphas[safe_mask] = numerator / self._total[:n][safe_mask]

        # Return a standalone array (so caller won't be affected on next reuse)
        return self._final_alphas[:n].copy()

    @property
    def is_initialized(self):
        return self._initialized


# --- INITIALIZATION ---
print(f"[{SERVICE_NAME}] Initializing graph...")
mapper = EdgeMapper(GRAPH_FILE)
csr_graph = CSRGraph(mapper)
print(f"✅ [{SERVICE_NAME}] Graph loaded.")

print(f"[{SERVICE_NAME}] Initializing Engine...")
engine = FuzzyInferenceEngine(dim_weights=DIMENSION_WEIGHTS)
engine_lock = threading.Lock()

app = Flask(__name__)
CORS(app)
app.config["GRAPH"] = csr_graph
app.config["ENGINE"] = engine


# --- THREADS ---
def connect_kafka_consumer(topic, group_id, retries=20):
    for attempt in range(retries):
        try:
            print(f"[{SERVICE_NAME}] Connecting to '{topic}' ({attempt+1}/{retries})...")

            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset="latest" if topic == KAFKA_TOPIC_RULES else "earliest",
                group_id=group_id,

                # IMPORTANT: reduce internal buffering
                max_poll_records=500,                 # align with batch
                fetch_max_bytes=5 * 1024 * 1024,      # cap fetch buffer
                max_partition_fetch_bytes=1 * 1024 * 1024,
                receive_buffer_bytes=256 * 1024,
                send_buffer_bytes=256 * 1024,

                # JSON stays (no producer change)
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            )

            print(f"✅ Connected to '{topic}'")
            return consumer
        except errors.NoBrokersAvailable:
            time.sleep(5)
    return None


def rule_consumer_thread():
    consumer = connect_kafka_consumer(KAFKA_TOPIC_RULES, "sut-fuzzy-inference-group")
    if not consumer:
        return

    for msg in consumer:
        try:
            payload = msg.value
            with engine_lock:
                engine.update_rules(
                    centers=payload["centers"],
                    sigmas=payload["sigmas"],
                    alphas=payload["alphas"],
                    weights=payload.get("weights"),
                )
        except Exception:
            # swallow errors to keep consumer alive
            pass


def traffic_consumer_thread():
    consumer = connect_kafka_consumer(KAFKA_TOPIC_DATA, "sut-fuzzy-processing-group")
    if not consumer:
        return

    print(f"🚀 [{SERVICE_NAME}] Starting Zero-Copy Batch Loop...")

    # --- STATIC ALLOCATION (MEMORY POOL) ---
    batch_matrix = np.zeros((BATCH_SIZE, 3), dtype=np.float32)
    batch_meta_ids = [None] * BATCH_SIZE  # can't avoid strings w/o producer change
    batch_meta_speeds = np.zeros(BATCH_SIZE, dtype=np.float32)

    ptr = 0
    last_flush_time = time.time()

    for msg in consumer:
        try:
            data = msg.value

            # Fill buffers (avoid creating new arrays)
            # Keep float conversion minimal (JSON already makes Python floats)
            batch_matrix[ptr, 0] = np.float32(data.get("speed_efficiency", 0.0))
            batch_matrix[ptr, 1] = np.float32(data.get("load_factor", 0.0))
            batch_matrix[ptr, 2] = np.float32(data.get("traffic_trend", 0.0))

            # key decode (unavoidable if key is bytes->str and CSRGraph expects str)
            batch_meta_ids[ptr] = msg.key.decode("utf-8") if msg.key else None
            batch_meta_speeds[ptr] = np.float32(data.get("speed", 0.0))

            ptr += 1

            # Flush conditions
            current_time = time.time()
            is_full = (ptr >= BATCH_SIZE)
            is_timeout = (current_time - last_flush_time) >= BATCH_TIMEOUT

            if (is_full or is_timeout) and ptr > 0:
                process_batch_zero_copy(
                    batch_matrix[:ptr],
                    batch_meta_ids,          # pass full list, use length ptr (avoid slicing alloc)
                    batch_meta_speeds[:ptr],
                    ptr
                )
                ptr = 0
                last_flush_time = current_time

        except Exception as e:
            print(f"⚠️ Error in loop: {e}")
            ptr = 0  # Safe reset


def process_batch_zero_copy(X_view, ids_full_list, speeds_view, n: int):
    """
    X_view: (n,3) view
    ids_full_list: fixed-size list (avoid creating ids_view slice list)
    speeds_view: (n,) view
    n: number of valid items
    """
    start_time = time.time()

    try:
        # Infer alphas (vectorized, low peak RAM)
        with engine_lock:
            alphas = engine.infer_alpha_batch(X_view)

        # Update graph
        for i in range(n):
            edge_id = ids_full_list[i]
            if edge_id:
                alpha = float(alphas[i])  # scalar
                raw_speed = float(speeds_view[i])
                prev_speed = csr_graph.get_speed(edge_id)
                updated_speed = alpha * raw_speed + (1.0 - alpha) * prev_speed
                csr_graph.update_speed(edge_id, updated_speed)

        duration = time.time() - start_time
        if n > 0:
            avg_per_msg = duration / n
            PROCESSING_TIME.labels(consumer_name="fuzzy_sut").observe(avg_per_msg)
            MESSAGE_COUNTER.labels(consumer_name="fuzzy_sut").inc(n)

    except Exception as e:
        print(f"⚠️ Batch Error: {e}")


# --- API ---
@app.route("/graph")
def get_graph_data():
    return jsonify(csr_graph.get_graph_data())

@app.route("/monitor")
def serve_monitor():
    return send_from_directory('ui', 'monitor.html')

@app.route("/monitor3d")
def monitor_3d_page():
    return send_from_directory('ui', 'monitor_3d.html')

@app.route("/comparison")
def comparison_page():
    return send_from_directory('ui', 'comparison.html')

@app.route("/clusters")
def get_clusters_status():
    return jsonify({
        "centers": engine.centers.tolist(),
        "sigmas": engine.sigmas.tolist(),
        "alphas": engine.alphas.tolist(),
        "k": int(engine.centers.shape[0]),
        "mode": "zero_copy_inference"
    })

if __name__ == "__main__":
    start_http_server(port=METRICS_PORT, addr="0.0.0.0")
    threading.Thread(target=rule_consumer_thread, daemon=True).start()
    threading.Thread(target=traffic_consumer_thread, daemon=True).start()
    app.run(host="0.0.0.0", port=UI_API_PORT)
