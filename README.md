# Real-Time Wikimedia Streaming Pipeline (Kafka → Apache Flink → Snowflake → Metabase)

An end-to-end **Kappa Architecture** real-time data engineering pipeline that ingests live Wikipedia edit events from the Wikimedia Server-Sent Events (SSE) stream, processes and aggregates them in real time with **Apache Flink**, lands the metrics into **Snowflake** using **passwordless AWS Workload Identity Federation (WIF)**, and visualizes live trends in **Metabase**.

---

## Architecture

```mermaid
graph TD
    classDef api fill:#10B981,stroke:#047857,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef python fill:#3776AB,stroke:#FFD43B,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef kafka fill:#F37021,stroke:#231F20,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef flink fill:#E6526F,stroke:#FFFFFF,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef aws fill:#FF9900,stroke:#232F3E,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef snowflake fill:#29B5E8,stroke:#FFFFFF,stroke-width:2px,color:#ffffff,rx:8,ry:8
    classDef metabase fill:#509EE3,stroke:#FFFFFF,stroke-width:2px,color:#ffffff,rx:8,ry:8

    API["Wikimedia EventStreams (SSE)"]:::api
    PROD["Python Producer (SSE → JSON)"]:::python
    KAFKA["Apache Kafka 3.7 (KRaft)"]:::kafka
    KUI["Kafka UI (:8080)"]:::kafka
    FLINK["Apache Flink 1.18<br/>(1-min Tumbling Windows + Checkpointing)"]:::flink
    FUI["Flink Dashboard (:8081)"]:::flink
    LAMBDA["AWS STS Broker (Serverless Lambda)"]:::aws
    WIF["AWS IAM / Workload Identity Federation"]:::aws
    SNOW["Snowflake DWH<br/>(METRICS & DIM_NAMESPACES)"]:::snowflake
    META["Metabase BI Dashboard (:3000)"]:::metabase

    API ==>|Live Stream| PROD
    PROD ==>|Topic: wikimedia-raw| KAFKA
    KAFKA -.->|Monitor| KUI
    KAFKA ==>|Consume| FLINK
    FLINK -.->|Monitor| FUI
    LAMBDA -.->|1h Temp STS Creds| FLINK
    LAMBDA -.->|1h Temp STS Creds| META
    FLINK ==>|JDBC Sink + WIF| WIF
    META <==>|Live Queries + WIF| WIF
    WIF <==>|Zero-Secret Auth| SNOW

    linkStyle default stroke:#4B5563,stroke-width:2px
```

### Key Engineering Highlights
* **True Streaming (Kappa Architecture):** Continuous ingestion of live Wikimedia `recentchange` events via Python SSE producer into a single-node **Apache Kafka 3.7 (KRaft mode — no Zookeeper)**.
* **Stateful Stream Processing (Java / Apache Flink 1.18):**
  * Parses raw JSON events and filters valid edits.
  * Enriches events on the fly with human-readable Wikipedia namespace names (`Article`, `Talk`, `User`, `Category`, etc.).
  * Aggregates activity in **1-minute Tumbling Event-Time Windows** (`total_edits`, `bot_edits`, `human_edits`, `net_bytes_changed`) with **Checkpointing** enabled for fault tolerance.
* **Zero-Secret Cloud Authentication (Snowflake + AWS WIF):**
  * Eliminates hardcoded Snowflake passwords and static AWS IAM keys from the repository.
  * On startup, `start.sh` requests short-lived temporary STS credentials from a **Serverless AWS Lambda Broker**, allowing both **Apache Flink JDBC Sink** and **Metabase** to authenticate into Snowflake seamlessly via **AWS Workload Identity Federation (`WORKLOAD_IDENTITY`)**.
* **One-Command Reproducible Deployment:**
  * Compiles the Flink fat-JAR automatically inside an ephemeral Maven Docker container if not present locally.
  * Launches Kafka, Kafka UI, Python Producer, Flink Cluster, and a pre-configured Metabase dashboard with a single `./start.sh` command.

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| **Data Source** | Wikimedia EventStreams API (`https://wikimedia.org`) |
| **Ingestion & Broker** | Python 3, `sseclient-py`, `kafka-python`, Apache Kafka 3.7 (KRaft), Kafka UI |
| **Stream Processing** | Java 11, Apache Flink 1.18, Maven (`maven-shade-plugin`) |
| **Cloud Data Warehouse** | Snowflake (`WIKI_DB.STREAMING` — Fact `METRICS` & Dimension `DIM_NAMESPACES`) |
| **Security & IAM** | AWS IAM, AWS STS, AWS Lambda Function URL, Snowflake Workload Identity Federation |
| **BI & Visualization** | Metabase (pre-packaged H2 metadata store) |
| **Infrastructure** | Docker & Docker Compose |

---

## Quick Start (One-Command Run)

### Prerequisites
* **Docker** & **Docker Compose** (v2+)
* **Python 3** & **curl**
* Internet access (to consume Wikimedia live stream, pull Docker images, and connect to Snowflake)

### Launch the Pipeline
```bash
git clone https://github.com
cd Wikimedia_Kafka_Flink_Streaming_Pipeline
chmod +x start.sh
./start.sh
```

> **Note:** On the very first run, `start.sh` automatically builds the Flink fat-JAR using a temporary `maven:3.9-eclipse-temurin-17` container (~1–2 minutes) before starting the Docker Compose stack.

### Access Web Interfaces

| Service | URL | Credentials |
| :--- | :--- | :--- |
| **Metabase Dashboard** | `http://localhost:3000` | `admin@admin.com` / `Admin1234!` |
| **Apache Flink UI** | `http://localhost:8081` | No auth required |
| **Kafka UI** | `http://localhost:8080` | No auth required |

> **Token Lifetime Note:** Temporary AWS STS credentials issued by the Lambda broker remain valid for **1 hour**. If the session expires while exploring the dashboard, simply re-run `./start.sh` to refresh `.env` and restart the connectors.

---

## Project Structure

```├── docker-compose.yaml      # Full multi-container stack (Kafka, Flink, Producer, Metabase)
├── start.sh                 # Automated bootstrap: STS creds, Maven build, Compose up, Flink deploy
├── .gitignore               # Excludes .env, build artifacts, and local runtime jars
├── producer/                # Python SSE-to-Kafka streaming producer
│   ├── Dockerfile
│   ├── producer.py
│   └── requirements.txt
├── flink-job/               # Java Apache Flink streaming aggregation & Snowflake sink
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/main/java/com/portfolio/flink/
│       ├── WikimediaJob.java                 # Main Flink topology (Kafka Source -> Window -> JDBC Sink)
│       ├── WikimediaEvent.java               # POJO model for Wikimedia JSON events
│       ├── WikimediaEventDeserializer.java   # Custom Kafka JSON deserializer
│       ├── GenericCountAggregate.java        # Incremental count aggregation function
│       ├── LengthDeltaAggregate.java         # Incremental byte-length delta aggregation
│       ├── AddWindowTimeFunction.java        # Attaches window start/end timestamps
│       └── WindowedResult.java               # Output record model mapped to Snowflake METRICS
├── jars/                    # Auto-generated directory for compiled Flink fat-JAR (gitignored)
└── metabase-data/           # Pre-configured Metabase dashboard & Snowflake WIF connection

```

---

## Stopping & Cleanup

To stop all containers cleanly (preserving local state):
```bash
docker compose down -t 30
```
