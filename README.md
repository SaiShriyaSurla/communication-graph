# Communication Graph Anomaly Explorer (Synthetic)

Graph-based anomaly exploration demo: synthetic communication events are produced into Kafka, a Python worker consumes them and maintains an interaction graph in Neo4j. Day 2 will add anomaly scoring + FastAPI + React UI.

## Stack
- Kafka (event stream)
- Neo4j (graph store)
- Python worker (Kafka consumer -> Neo4j writer)
- FastAPI + React (planned for Day 2)

## Prereqs
- Docker Desktop
- Python 3.10+ (3.11 recommended)

## Services (Kafka + Neo4j)
From repo root:
```bash
docker compose up -d
docker compose ps
