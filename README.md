# Real-Time IoT Anomaly Detection System

A real-time anomaly detection platform for high-volume IoT telemetry using Apache Kafka, Spark Structured Streaming, TensorFlow, MinIO, Prometheus, and Grafana.

## Project Ownership

- Creator: DevDesai-444
- Author: DevDesai-444
- Lead Developer: DevDesai-444

## What This Project Does

This system simulates large fleets of IoT sensors, streams their readings through Kafka, computes streaming features in Spark, scores anomalies with a TensorFlow LSTM autoencoder served by TF-Serving, stores enriched outputs in MinIO (Parquet), and exposes operational metrics for monitoring.

Core goal:
- Detect anomalous sensor behavior (spike, drift, stuck, noise) in near real time while keeping the architecture deployment friendly for local development (Docker Compose) and cluster deployment (Kubernetes manifests).

## Architecture At A Glance

```text
Sensor Simulator (Python + aiokafka)
        |
        v
Kafka topic: raw-readings
        |
        v
Spark Structured Streaming
(windowed feature extraction)
        |
        +--> TF-Serving REST inference (anomaly score)
        |
        +--> Kafka topic: anomalies (flagged events)
        |
        +--> MinIO: features + scores (Parquet)

Prometheus <- metrics endpoints -> Grafana dashboard
```

## Technology Stack: What, Why, and How

| Layer | Technology | Why It Is Used | How It Is Used Here |
|---|---|---|---|
| Event ingestion | Apache Kafka (KRaft) | Durable, scalable event backbone for high-throughput telemetry | Receives raw sensor events on `raw-readings`, publishes flagged anomalies to `anomalies` |
| Sensor simulation | Python + `aiokafka` | Async producer supports large sensor fanout with manageable IO overhead | `src/producer/kafka_producer.py` simulates per-sensor readings with anomaly injection |
| Stream processing | Spark Structured Streaming | Stateful/windowed processing over continuous data streams | `src/streaming/spark_streaming.py` reads Kafka stream, applies watermark/window aggregation |
| ML model | TensorFlow (LSTM Autoencoder) | Sequence reconstruction error is a practical unsupervised anomaly signal | `src/training/train_model.py` builds/trains model and writes SavedModel artifacts |
| Model serving | TensorFlow Serving | Standardized online model inference via REST/gRPC | Spark micro-batches call TF-Serving REST `/v1/models/anomaly_detector:predict` |
| Object storage | MinIO (S3-compatible) | Simple local S3-compatible storage for parquet outputs and model artifacts | Spark writes features/scores to `s3a://iot-data/features/`; model path under `models/` |
| Monitoring | Prometheus + Grafana | Metrics collection + visual dashboards for throughput/latency/anomalies | Metrics module defines counters/gauges/histograms; dashboard JSON included |
| Packaging/runtime | Docker + Docker Compose | Reproducible local multi-service environment | `docker-compose.yml` defines Kafka, Spark, TF-Serving, MinIO, Grafana, Prometheus, producer, trainer |
| Cluster deploy | Kubernetes manifests | Baseline cluster deployment templates | `k8s/*.yaml` provides namespace/services/deployments/PVCs |
| Testing | Pytest | Unit + optional integration confidence checks | `tests/` contains producer, training, and integration suites |

## End-To-End Data Flow (Detailed)

1. Producer simulates sensor events.
- `SensorSimulator` generates JSON readings with `sensor_id`, timestamp, metric, value, and anomaly metadata.
- `KafkaProducerService` sends keyed records to Kafka (`sensor_id` as key).

2. Spark consumes and parses raw Kafka records.
- Kafka value is deserialized using the schema in `RAW_SCHEMA`.
- Event timestamps are cast to Spark `TimestampType`.

3. Spark computes window features per sensor.
- Watermark: 30 seconds.
- Windowing: default 60-second window, 10-second slide.
- Features: `mean`, `stddev`, `min`, `max`, `count`, and derived `range`.

4. Spark invokes model inference through TF-Serving.
- For each feature row, it posts feature vectors to TF-Serving REST endpoint.
- Receives anomaly score and applies threshold (`ANOMALY_THRESHOLD`, default `0.95`).

5. Outputs are written to sinks.
- Anomalies are serialized to Kafka topic `anomalies`.
- Scored feature rows are appended to MinIO-backed parquet path.

6. Monitoring layer provides visibility.
- Prometheus scrape config and Grafana dashboard are included for key indicators.

## Repository Structure

```text
.
├── src/
│   ├── producer/          # Async Kafka sensor simulator
│   ├── streaming/         # Spark Structured Streaming pipeline
│   ├── training/          # LSTM autoencoder training pipeline
│   └── common/            # Shared MinIO and metrics helpers
├── tests/                 # Unit + integration tests
├── scripts/               # PowerShell ops/demo scripts + data generator
├── monitoring/            # Prometheus and Grafana provisioning
├── k8s/                   # Kubernetes manifests
├── models/                # TF-Serving model config and model artifacts
├── docker-compose.yml     # Local orchestration
├── Dockerfile             # Base Python image used by producer/trainer
└── requirements.txt       # Python dependency set
```

## Core Modules Explained

### 1) Producer (`src/producer/kafka_producer.py`)

What it does:
- Simulates `N` sensors (`--num-sensors`, default `10000`).
- Injects controlled anomalies with configurable `--anomaly-rate` (default `0.05`).

Why this approach:
- A synthetic producer makes load and anomaly patterns repeatable.
- Async Kafka writes reduce blocking overhead under high event rates.

How it works:
- One `SensorSimulator` instance per sensor.
- Batch send uses `asyncio.gather` over producer send futures.
- Payload includes metadata: anomaly flag and anomaly type.

### 2) Streaming (`src/streaming/spark_streaming.py`)

What it does:
- Consumes Kafka stream.
- Computes windowed statistical features.
- Calls TF-Serving for anomaly scoring.
- Writes anomalies to Kafka and all scored rows to MinIO.

Why Spark Structured Streaming:
- Native support for event-time windows, watermarks, and continuous execution.
- Clear path to distributed scaling.

How it works:
- `readStream(format="kafka")` with `maxOffsetsPerTrigger=10000`.
- `groupBy(window(...), sensor_id)` aggregation and derived `range`.
- `foreachBatch` processes each micro-batch and handles inference/sinks.

### 3) Model Training (`src/training/train_model.py`)

What it does:
- Generates synthetic normal/anomalous feature data.
- Trains LSTM autoencoder.
- Evaluates ROC-AUC, PR-AUC, precision/recall/F1 threshold stats.
- Saves model/scaler/metrics artifacts.

Why LSTM autoencoder:
- Suitable when anomaly labels are partial or evolving.
- Learns normal behavior reconstruction; anomalies have higher error.

How it works:
- Features per sample: `[mean, stddev, min, max, count, range]`.
- Sequence length default `50`.
- Encoder/decoder LSTM stack with reconstruction loss (`mse`).
- Early stopping and learning rate reduction callbacks.

Artifacts:
- SavedModel under `models/anomaly_detector/<timestamp>/`.
- `scaler.pkl` and `metrics.json` stored per version.
- Symlink `models/anomaly_detector/1` points to latest version.

### 4) Shared Utilities

`src/common/utils.py`
- MinIO client creation.
- Bucket existence and object upload/download helpers.

`src/common/metrics.py`
- Prometheus counters/gauges/histogram definitions.
- Helper methods to record event/anomaly/latency/model metrics.

## Data Contracts

### Input Event (Producer -> Kafka `raw-readings`)

```json
{
  "sensor_id": "sensor_000001",
  "timestamp": "2026-03-13T12:00:00Z",
  "metric": "temperature",
  "value": 25.42,
  "meta": {
    "unit": "celsius",
    "location": "zone_42",
    "is_anomaly": false,
    "anomaly_type": null
  }
}
```

### Scored Event (Spark -> Kafka `anomalies`)

```json
{
  "sensor_id": "sensor_000001",
  "window_start": "2026-03-13 11:59:00",
  "window_end": "2026-03-13 12:00:00",
  "mean": 25.5,
  "stddev": 0.4,
  "min": 24.8,
  "max": 26.1,
  "count": 60,
  "range": 1.3,
  "anomaly_score": 0.97,
  "is_anomaly": true,
  "detection_time": "..."
}
```

## Local Deployment (Docker Compose)

### Services defined

- Kafka
- MinIO + init helper (`minio-init`)
- Spark master + worker
- TF-Serving
- Prometheus
- Grafana
- Producer container
- Trainer container

### Quick run sequence

```bash
# 1) Start infrastructure
docker-compose up -d

# 2) Create Kafka topics (if not already present)
docker-compose exec -T kafka kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic raw-readings --partitions 10 --replication-factor 1 --if-not-exists

docker-compose exec -T kafka kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic anomalies --partitions 3 --replication-factor 1 --if-not-exists

# 3) Train model
docker-compose exec -T trainer python src/training/train_model.py

# 4) Start streaming job
docker-compose exec spark-master spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1 \
  --master spark://spark-master:7077 \
  /app/src/streaming/spark_streaming.py

# 5) Start producer
docker-compose exec producer python src/producer/kafka_producer.py --num-sensors 10000
```

### Service endpoints

- Grafana: `http://localhost:3000` (`admin/admin`)
- Prometheus: `http://localhost:9090`
- MinIO console: `http://localhost:9001` (`minioadmin/minioadmin`)
- Spark UI: `http://localhost:8080`
- TF-Serving REST: `http://localhost:8501`

## Kubernetes Deployment

Manifests are available in `k8s/`:
- `namespace.yaml`
- `kafka.yaml`
- `minio.yaml`
- `spark.yaml`
- `tfserving.yaml`
- `monitoring.yaml`
- `producer.yaml`

Apply:

```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/minio.yaml
kubectl apply -f k8s/kafka.yaml
kubectl apply -f k8s/spark.yaml
kubectl apply -f k8s/tfserving.yaml
kubectl apply -f k8s/monitoring.yaml
kubectl apply -f k8s/producer.yaml
```

Note:
- These manifests provide baseline resources and may require cluster-specific hardening (storage classes, secrets, image registry, topic/bootstrap jobs, and model artifact mounting).

## Configuration

Key runtime environment variables:

| Variable | Default | Used by |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Producer, Spark |
| `KAFKA_RAW_TOPIC` | `raw-readings` | Producer, Spark |
| `KAFKA_ANOMALY_TOPIC` | `anomalies` | Spark |
| `NUM_SENSORS` | `10000` | Producer |
| `MESSAGES_PER_SECOND` | `1` | Producer |
| `ANOMALY_RATE` | `0.05` | Producer |
| `MINIO_ENDPOINT` | `minio:9000` | Spark, trainer, utils |
| `MINIO_ACCESS_KEY` | `minioadmin` | Spark, trainer, utils |
| `MINIO_SECRET_KEY` | `minioadmin` | Spark, trainer, utils |
| `MINIO_BUCKET` | `iot-data` | Spark |
| `TFSERVING_URL` | `http://tfserving:8501` | Spark |
| `MODEL_NAME` | `anomaly_detector` | Spark, TF-Serving |
| `WINDOW_DURATION` | `60 seconds` | Spark |
| `SLIDE_DURATION` | `10 seconds` | Spark |
| `ANOMALY_THRESHOLD` | `0.95` | Spark |
| `LSTM_UNITS` | `128` | Trainer |
| `SEQUENCE_LENGTH` | `50` | Trainer |
| `BATCH_SIZE` | `64` | Trainer |
| `EPOCHS` | `50` | Trainer |
| `LEARNING_RATE` | `0.001` | Trainer |

## Monitoring and Observability

Prometheus targets are configured in `monitoring/prometheus.yml`.
Grafana dashboard JSON is included at `monitoring/grafana/dashboards/iot-anomaly-dashboard.json`.

Tracked metrics in code (`src/common/metrics.py`):
- `events_processed_total`
- `anomalies_detected_total`
- `processing_latency_seconds`
- `model_precision`
- `model_recall`
- `kafka_consumer_lag`

Dashboard panels include event rate, anomaly rate, p95/p99 latency, model precision/recall, and consumer lag.

## Testing

### Unit tests

- Producer behavior and anomaly generation
- Training data generator
- LSTM autoencoder build/sequence prep/training

Run:

```bash
python -m pytest tests/ -v -m "not integration"
```

### Integration tests

- Kafka connectivity and produce/consume loop
- MinIO connectivity

Run:

```bash
python -m pytest tests/ -v --integration
```

## Scaling Considerations

Horizontal scaling paths:
- Increase Kafka topic partitions.
- Increase Spark worker replicas/cores.
- Run multiple producer instances.
- Scale TF-Serving replicas behind a service.

Latency/throughput tuning:
- Tune `maxOffsetsPerTrigger`, window/slide durations, and Kafka partitioning.
- Move from per-row inference calls to batched inference per micro-batch partition.
- Avoid `collect()` in large micro-batches.

## Known Implementation Gaps and Practical Notes

These are important for production planning:

1. Prometheus metrics module exists but is not wired into producer/streaming runtime.
- The metrics server is defined in code but not started by default services.

2. Streaming inference currently performs driver-side row collection and per-row REST calls.
- This is simple but can bottleneck at large scale.

3. `scripts/test.ps1` expects a `test` Compose service that is not defined in `docker-compose.yml`.

4. `scripts/setup.ps1` copies `.env.example`, but `.env.example` is not currently in this repository.

5. Some docs/scripts assume exact versions that differ from compose image tags (`latest` in several services).

6. Kubernetes manifests are baseline templates and do not include full production concerns (secrets, persistent model mount strategy, topic/bootstrap jobs, stricter health checks).

## Why This Design Is Useful

- It demonstrates a full streaming ML architecture with clear component boundaries.
- It supports local reproducibility while still showing a path to Kubernetes.
- It separates training from serving and uses explicit model versioning for TF-Serving.
- It keeps storage format analytics friendly (Parquet on S3-compatible backend).

## Security and Production Hardening Checklist

- Replace default credentials for MinIO and Grafana.
- Use Kafka authentication and TLS.
- Put TF-Serving behind authenticated API gateway/service mesh.
- Manage secrets via Kubernetes secrets or vault.
- Pin image versions (avoid broad `latest` tags).
- Add CI checks for tests, linting, and image scanning.

## License

MIT License (`LICENSE`)
