# Data430 - Franklin University – Project 1

## Prerequisites

- Python 3.x
- Docker & Docker Compose

---

## Setup

It is recommended to use a Python virtual environment before installing dependencies.

```bash
# Create and activate a virtual environment
python -m venv .venv

# Windows
.venv\Scripts\activate

# macOS / Linux
source .venv/bin/activate
```

Then install the required packages:

```bash
pip install -r requirements.txt
```

---

## Generating Data

With your virtual environment active, run the data generation script:

```bash
python scripts\generate_data.py
```

This script runs slightly modified versions of the professor's data generation scripts. The generators have been arranged into a module so they can all be called from our single generate_data.py script. Running this script will produce 1,000 rows each for the following tables: customers, products, and orders. Each table is also generated in three different formats: json, csv, and yaml.

---

## Running the Pipeline

Once data generation is complete, deactivate the virtual environment and spin up the Docker services:

```bash
deactivate
docker compose up
```

This will:

- Launch the **Apache Airflow** web UI
- Make the ETL pipeline accessible at **[http://localhost:8080](http://localhost:8080)**

Open your browser and navigate to `http://localhost:8080` to monitor and trigger the pipeline.
