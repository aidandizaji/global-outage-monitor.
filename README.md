# Global Outage Monitor

Global Outage Monitor is a real-time monitoring system designed to
ingest, process, and visualize health-check data at scale. It achieves
**10K+ events/second throughput** using a Kafka → ClickHouse pipeline,
with automated alerting and dashboards for proactive outage detection.

------------------------------------------------------------------------

## Techniques Used

-   **[Apache Kafka](https://kafka.apache.org/)** --- distributed log
    system for streaming health-check events.\
-   **[FastAPI](https://fastapi.tiangolo.com/)** --- lightweight,
    high-performance API layer for ingesting and serving monitoring
    data.\
-   **[ClickHouse](https://clickhouse.com/docs/en/)** --- columnar
    database optimized for real-time analytics on high-throughput event
    data.\
-   **[Grafana](https://grafana.com/)** --- dashboards and alerting for
    metrics such as uptime, latency, and error rate.\
-   **[Python
    Concurrency](https://docs.python.org/3/library/asyncio.html)** ---
    async workers for ingestion and processing at scale.

------------------------------------------------------------------------

## Notable Technologies

-   **Kafka** --- fault-tolerant event ingestion at high scale.\
-   **ClickHouse** --- optimized for OLAP queries and real-time
    monitoring workloads.\
-   **Grafana** --- visualization and alerting stack.\
-   **FastAPI** --- modern Python web framework with async support.

------------------------------------------------------------------------

## Project Structure

``` bash
.
├── api/              # FastAPI service for ingestion and queries
├── consumer/         # Kafka consumer service for processing and persisting data
├── dashboards/       # Grafana dashboard configurations
├── docker/           # Docker Compose and infra setup (Kafka, ClickHouse, Grafana)
├── scripts/          # Setup and maintenance scripts
├── tests/            # Unit and integration tests
├── .gitignore
├── README.md
├── requirements.txt  # Python dependencies
└── docker-compose.yml # Local stack orchestration
```

-   **api/** --- FastAPI app exposing monitoring endpoints.\
-   **consumer/** --- Kafka consumers pushing data into ClickHouse.\
-   **dashboards/** --- Prebuilt Grafana dashboards.\
-   **docker/** --- Containerized infra stack.

------------------------------------------------------------------------
