# Seismic Pulse

### A Replayable Distributed Streaming Pipeline for Seismic Event Detection, Analysis, and Forecasting

![Python](https://img.shields.io/badge/Python-3.11+-blue?logo=python)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-4.1+-black?logo=apachekafka)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-4.x-orange?logo=apachespark)
![Docker](https://img.shields.io/badge/Docker-Enabled-blue?logo=docker)
![Status](https://img.shields.io/badge/Status-In%20Development-yellow)

---

## Overview

**Seismic Pulse** is a distributed seismic data processing pipeline designed to detect, analyze, and forecast earthquake-related events using a replayable event-streaming architecture.

The system processes seismic waveform data and earthquake catalog records through a unified streaming infrastructure. It supports both historical data replay and live-style event processing, enabling reproducible experiments and consistent processing across different execution modes.

The project follows the **Kappa Architecture** principle: a unified event-processing pipeline handles both historical and streaming data rather than maintaining separate processing systems.

## Objectives

The main objectives of Seismic Pulse are:

- Build a distributed and replayable seismic data processing pipeline.
- Detect potential seismic activity from continuous waveform data.
- Associate triggers from multiple seismic stations to identify earthquake candidates.
- Estimate earthquake magnitude using early P-wave characteristics.
- Forecast short-term earthquake probabilities across geographical regions.
- Evaluate streaming correctness, latency, reliability, and model performance.
- Support reproducible experiments through event-time processing and historical replay.

## System Architecture

The pipeline uses Apache Kafka as its event-streaming backbone and Apache Spark Structured Streaming for distributed stream processing.

At a high level, the system consists of two data producers and four processing use cases.

```text
                   DATA SOURCES
                         |
              +----------+----------+
              |                     |
       Waveform Producer     Catalog Producer
              |                     |
              v                     v
       Kafka: Waveforms      Kafka: Catalog
              |                     |
              v                     v
       UC1: Trigger           UC3: Earthquake
        Detection               Forecasting
              |
              v
       UC2: Event Association
              |
              +------------------+
              |                  |
              v                  v
       Event Candidates    UC4: Early Warning
              |                  |
              +--------+---------+
                       |
                       v
              Storage & Evaluation
                 HDFS / Hive
                       |
                       v
                 Project Scorer
```

The architecture is designed around a shared event log and consistent processing logic. Historical replay and live-style execution use the same processing code.

## Use Cases

### UC1 – Seismic Trigger Detection

Detects potential seismic signals from continuous waveform data collected by seismic stations.

Key responsibilities:

- Process waveform chunks using the STA/LTA algorithm.
- Maintain event-time ordering.
- Handle out-of-order and late-arriving data.
- Support watermarks and allowed lateness.
- Handle duplicate chunks and missing data.
- Use heartbeats to advance event-time processing during periods of inactivity.
- Track station health and reset detection state after data gaps.

### UC2 – Earthquake Event Association

Combines triggers detected at different stations to identify potential earthquake events.

Key responsibilities:

- Associate triggers across multiple seismic stations.
- Generate and update earthquake event candidates.
- Manage candidate lifecycle states:
  - `PRELIMINARY`
  - `CONFIRMED`
  - `DISCARDED`
- Match candidates against earthquake catalog records.
- Handle late catalog updates and revisions.

### UC3 – Earthquake Forecasting

Estimates the probability of an earthquake with magnitude M≥3 occurring within the next seven days.

Key responsibilities:

- Generate forecasts every six hours.
- Divide the study region into 140 geographical cells.
- Extract features from historical earthquake catalog data.
- Train and evaluate a Logistic Regression model.
- Measure predictive performance using Brier Score, Brier Skill Score, and calibration metrics.

### UC4 – Earthquake Early Warning

Estimates earthquake magnitude using the first three seconds of P-wave information.

Key responsibilities:

- Extract early waveform characteristics.
- Calculate features such as:
  - Peak displacement (Pd)
  - Characteristic period (τc)
  - Mean logarithmic distance (mean_log_dist)
- Apply a Linear Regression model for magnitude estimation.
- Generate alerts when the estimated magnitude reaches the specified threshold (M≥4).
- Evaluate prediction latency and warning lead time.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11+ | Application logic and machine learning |
| Apache Kafka 4.1+ | Distributed event streaming |
| Apache Spark Structured Streaming 4.x | Stream processing |
| Apache Hadoop 3.4+ | Distributed storage |
| Apache Hive 4.0.1+ | Structured data querying |
| Docker & Docker Compose | Infrastructure and service management |
| ObsPy | Seismic waveform processing |
| scikit-learn | Machine learning models |
| Avro | Data serialization and schema management |

## Data Sources

The project uses the course-provided Seismic Pulse dataset, which includes:

- Seismic waveform data from the Ridgecrest region.
- Seismic station metadata.
- Earthquake catalog records.
- Historical catalog publication and revision information.
- Ground-truth seismic picks.
- Historical training windows.
- Geographic and fault-related metadata.

The dataset covers the July 2019 Ridgecrest seismic sequence and historical earthquake records used for model development and evaluation.

Course-provided assets are kept outside the Git repository and are not redistributed through this project.

## Repository Structure

```text
seismic-pulse/
│
├── src/                  # Application and streaming pipeline code
│   ├── producers/        # Data producers
│   ├── uc1/              # Seismic trigger detection
│   ├── uc2/              # Event association
│   ├── uc3/              # Earthquake forecasting
│   └── uc4/              # Earthquake early warning
│
├── tests/                # Unit, integration, and acceptance tests
│
├── configs/              # Application and infrastructure configuration
│
├── README.md             # Project documentation
└── .gitignore
```

## Getting Started

### Prerequisites

Make sure the following tools are installed:

- Python 3.11 or later
- Docker Desktop with WSL2 integration (or Docker Engine)
- Git
- Apache Kafka, Spark, Hadoop, and Hive through the provided Docker infrastructure

### Environment Setup

Clone the repository:

```bash
git clone https://github.com/iremmozkaynak/seismic-pulse.git
cd seismic-pulse
```

Create and activate a Python virtual environment:

```bash
uv venv --python 3.11 .venv
source .venv/bin/activate
```

Install the required Python dependencies as the project develops.

### Start the Infrastructure

The course-provided Docker Compose configuration is used to start the infrastructure services:

```bash
docker compose -f course-assets-v1/docker/docker-compose.yml up -d
```

Check the running services:

```bash
docker compose -f course-assets-v1/docker/docker-compose.yml ps
```

> Note: The course asset directory must be available locally for this command. It is intentionally excluded from this Git repository.

## Testing and Evaluation

The system is evaluated using the official project acceptance criteria and scorer.

Evaluation focuses on:

- Trigger detection precision and recall.
- Event association correctness.
- Forecasting performance and probability calibration.
- Magnitude estimation accuracy.
- Event-time correctness and late-data handling.
- Processing latency and warning lead time.
- Reliability, fault tolerance, and reproducibility.

## Reproducibility

Reproducibility is a core design principle of Seismic Pulse.

The pipeline is designed to support:

- Historical event replay.
- Consistent event-time processing.
- Controlled replay speed.
- Reprocessing with updated application logic.
- Comparison of processing results across different experiments.

Replay metadata and processing outputs are used to support experiment tracking and provenance.

## Project Status

**Current phase: Infrastructure setup and architecture exploration.**

| Component | Status |
|---|---|
| Development environment | Completed |
| Docker infrastructure setup | Completed |
| Course assets inspection | Completed |
| Python helper tests | Passed |
| Scorer self-test | Passed |
| Kafka and streaming integration | Planned |
| UC1 – Trigger Detection | Planned |
| UC2 – Event Association | Planned |
| UC3 – Earthquake Forecasting | Planned |
| UC4 – Early Warning | Planned |
| End-to-end evaluation | Planned |

*Note: Passing the provided helper tests and scorer self-test does not mean the project pipeline or its use cases have been implemented.*

## License and Data Attribution

This repository contains project-developed code and documentation. Course-provided datasets and assets remain subject to their original sources and usage conditions.

Relevant data sources include the Southern California Earthquake Data Center (SCEDC) and the California Geological Survey.

## Acknowledgements

This project is developed as part of an academic term project using the provided Seismic Pulse project specification and course assets.

---

**Seismic Pulse — Turning seismic data streams into actionable earthquake intelligence.**
