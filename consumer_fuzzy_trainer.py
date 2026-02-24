import json
import time
import numpy as np
from kafka import KafkaConsumer, KafkaProducer, errors
from prometheus_client import Summary, start_http_server
from adaptive_phase_clusterer import AdaptivePhaseSpaceClusterer

SERVICE_NAME = "fuzzy-trainer"
KAFKA_TOPIC_INPUT = "traffic_updates"
KAFKA_TOPIC_OUTPUT = "fuzzy-rules"
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
METRICS_PORT = 9105 # Окремий порт для метрик
BATCH_SIZE = 25000

PROCESSING_TIME = Summary("training_processing_seconds", "Time spent training", ["consumer_name"])

batch_X = []

print(f"[{SERVICE_NAME}] Initializing Adaptive Phase Space Clusterer...")
# Тут використовуємо той самий клас, що ти надав
clusterer = AdaptivePhaseSpaceClusterer(
    dim=3,
    dimension_weights=[1.0, 1.0, 2.5], 
    min_sigma_vec=[0.05, 0.2, 0.03],
)

def connect_kafka_producer():
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        return producer
    except Exception as e:
        print(f"⚠️ Producer connection failed: {e}")
        return None

def connect_kafka_consumer():
    for attempt in range(10):
        try:
            print(f"[{SERVICE_NAME}] Connecting to Kafka ({attempt+1}/10)...")
            consumer = KafkaConsumer(
                KAFKA_TOPIC_INPUT,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset="latest", # Тренеру важливі свіжі дані
                group_id="fuzzy-trainer-group",
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            )
            print("✅ Kafka Consumer connected")
            return consumer
        except errors.NoBrokersAvailable:
            time.sleep(5)
    return None

@PROCESSING_TIME.labels(consumer_name="fuzzy_trainer").time()
def train_on_batch(producer):
    global batch_X
    if not batch_X: return

    print(f"\n[TRAINER] Training on {len(batch_X)} samples...")
    X_np = np.asarray(batch_X, dtype=float)
    
    # Виконуємо важку роботу (KMeans, Merging)
    clusterer.update_batch(X_np)
    
    print(f"[TRAINER] New Regimes count: {len(clusterer.centers)}")
    
    # Формуємо повідомлення з правилами (стан кластера)
    rules_payload = {
        "timestamp": time.time(),
        "centers": clusterer.centers.tolist(),
        "sigmas": clusterer.sigmas.tolist(),
        "alphas": clusterer.alphas.tolist(),
        "weights": clusterer.weights.tolist(),
        "count": len(clusterer.centers)
    }

    # Відправляємо правила в топік fuzzy-rules
    if producer:
        producer.send(KAFKA_TOPIC_OUTPUT, rules_payload)
        print(f"[TRAINER] 🚀 Published new rules to '{KAFKA_TOPIC_OUTPUT}'")

    batch_X = [] # Очищаємо батч

def run_trainer():
    consumer = connect_kafka_consumer()
    producer = connect_kafka_producer()
    
    if not consumer or not producer: return

    print(f"🚀 [{SERVICE_NAME}] Collecting data for training...")
    
    for msg in consumer:
        try:
            data = msg.value
            
            # Extract Phase Vector
            speed_efficiency = float(data.get("speed_efficiency", 0.0))
            load_factor      = float(data.get("load_factor", 0.0))
            traffic_trend    = float(data.get("traffic_trend", 0.0))

            x = [speed_efficiency, load_factor, traffic_trend]
            batch_X.append(x)

            if len(batch_X) >= BATCH_SIZE:
                train_on_batch(producer)

        except Exception as e:
            print(f"⚠️ Error processing msg: {e}")

if __name__ == "__main__":
    start_http_server(port=METRICS_PORT, addr="0.0.0.0")
    run_trainer()