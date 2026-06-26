# Alemeno Backend & DevOps Assessment

## Architecture

- **FastAPI** -- REST API
- **Celery** -- Background job processing
- **Redis** -- Message broker
- **PostgreSQL** -- Persistent storage
- **Gemini API** -- Transaction classification & risk assessment
- **Docker Compose** -- Container orchestration

---

## Processing Pipeline

1.  Upload CSV.
2.  Validate file type.
3.  Create Job record (status=`PENDING`).
4.  Store uploaded CSV in `uploads/`.
5.  Queue background task using Redis + Celery.
6.  Worker:
    - Cleans and normalizes data.
    - Detects anomalies.
    - Performs batched LLM transaction classification.
    - Generates an LLM financial summary.
    - Stores transactions and summary.
    - Updates the job status to `COMPLETED` or `FAILED`.

---

## API Endpoints

GET `/jobs` List all jobs\
POST `/jobs/upload` Upload a CSV file\
GET `/jobs/{job_id}/status` Retrieve job status\
GET `/jobs/{job_id}/results` Retrieve processed results

---

## Project Structure

```text
app/
├── main.py
├── worker.py
├── database.py
└── uploads/
Dockerfile
docker-compose.yml
init.sql
requirements.txt
.env.example
.gitignore
```

---

## Prerequisites

- Docker Desktop
- Google Gemini API Key

---

## Environment Variables

Create a `.env` file in the project root (or copy from `.env.example`):

```env
GEMINI_API_KEY=YOUR_API_KEY

POSTGRES_HOST=postgres
POSTGRES_DB=jobsdb
POSTGRES_USER=admin
POSTGRES_PASSWORD=password

REDIS_HOST=redis
```

> **Note:** The Gemini API key is intentionally **not** included in this
> repository for security reasons.

---

## Running the Project

Clone the repository:

```bash
git clone <repository-url>
cd <repository-folder>
```

Start all services:

```bash
docker compose up --build
```

This starts:

- FastAPI
- PostgreSQL
- Redis
- Celery Worker

The PostgreSQL tables (default schema) are automatically initialized using `init.sql`.

---

## API

Base URL:

    http://localhost:8000

Docs UI:

    http://localhost:8000/docs

---

## Technologies Used

- Python
- FastAPI
- Celery
- Redis
- PostgreSQL
- psycopg2
- Docker
- Docker Compose
- Google Gemini API

---

-- By **Mevin John Rejimon** (jrmevin@gmail.com)
