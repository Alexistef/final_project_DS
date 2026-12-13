# Distributed Reservation Service

This project explores how to prevent overbooking in a distributed reservation
system, and how a load balancer and an autoscaler behave under concurrent load.
The example models reservations for a limited-capacity event: requests are
accepted until all places are taken, after which the service returns HTTP 409.
The shared state is stored in Redis so that multiple service replicas enforce
the same capacity.

## Architecture

```text
Browser
  | scenario configuration / live status
  v
FastAPI dashboard (host)
  | Docker SDK: builds images and manages scenario containers
  v
Docker network
  +-- Redis: shared reservation state
  +-- Dynamic load balancer: health checks, least-connections routing, retries
  +-- One or more reservation service replicas
```

- **Reservation service** (`service/`) exposes `/reserve/{user_id}`, `/remaining`,
  `/reset`, and `/health`. A Redis Lua script performs each reservation
  atomically, preventing concurrent requests from exceeding the capacity.
- **Load balancer** (`lb/`) routes requests to healthy backends, preferring the
  backend with the fewest active requests. The dynamic version supports backend
  registration and removal, health checks, and retries.
- **Dashboard** (`dashboard/`) is a FastAPI application serving a small HTML and
  JavaScript interface. Its backend creates a temporary Docker network,
  Redis container, service container(s), and load-balancer container for each
  scenario. It generates load using `httpx`, displays progress and backend
  metrics, checks the final reservation counts against Redis, and removes the
  scenario's containers and network afterward.
- **Autoscaling** is available in two forms. The dashboard has its own
  scenario-level scaling logic (one initial service, up to six replicas).
  `autoscaler/autoscaler.py` is a separate command-line autoscaler for the
  Compose setup; it is not launched by the dashboard.

## Requirements

Install the following on your computer:

- **Python 3.10 or newer** for the dashboard and test scripts.
- **Docker Desktop** (Windows/macOS) or Docker Engine (Linux), with the Docker
  daemon running. Docker Compose v2 is needed for the Compose-based setup and
  integration tests.
- Internet access the first time you run a scenario so Docker can pull the
  Redis and Python base images.
- A modern web browser to use the dashboard.

The dashboard's Python dependencies are listed in
[`dashboard/requirements.txt`](dashboard/requirements.txt). The service and
load-balancer images install their own dependencies during Docker builds.

## Run a scenario with the dashboard

From the repository root, create a Python environment and install the
dashboard dependencies. The following commands are for Windows PowerShell:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r dashboard\requirements.txt
python -m uvicorn app:app --app-dir dashboard --reload --host 127.0.0.1 --port 8080
```

Open [http://127.0.0.1:8080](http://127.0.0.1:8080). You do not need to start
the application stack separately: the dashboard builds and starts the
scenario's containers through the Docker daemon.

1. Choose **Enable autoscaler** to let the dashboard scale from one service
   (up to six), or clear it and enter a fixed service count (1–20).
2. Set the seat capacity and number of requests (each must be between 1 and
   100,000).
3. Click **Run scenario**. The page shows the run status, request counts,
   service health and activity, and any autoscaling actions.
4. Review the final result. A successful run requires the expected number of
   successful and rejected reservations, a matching Redis state, and no
   request errors.

Only one dashboard scenario can run at a time. If startup or cleanup fails,
the dashboard displays the error; check the terminal running Uvicorn and
Docker Desktop for additional details.

## Run the Compose stack and integration checks

The default Compose file starts Redis, three reservation services, and a
load balancer published on port 8000. It is separate from the dashboard's
temporary scenario environment.

```powershell
docker compose up --build -d
```

Once all three backends are healthy, run the load-distribution check:

```powershell
python tests\tests_lb\test_lb_distribution.py
```

The retry check deliberately kills `service2`, sends traffic through the load
balancer, and starts the service again when the test ends:

```powershell
python tests\tests_lb\test_lb_retries.py
```

Stop the Compose stack when finished:

```powershell
docker compose down
```

These are integration checks: they require Docker and the corresponding stack
to be running. The tests under `tests/tests_autoscaler/` also expect the
autoscaling Compose environment and, for scaling tests, a running standalone
autoscaler. The older scripts directly under `tests/` target earlier service
ports and may not match the current Compose configuration.

## Standalone autoscaler setup

To try the separate CLI autoscaler, start its one-service Compose environment:

```powershell
docker compose -f docker-compose.autoscale.yml up --build -d
```

In another terminal, with the Python environment activated, run:

```powershell
python autoscaler\autoscaler.py
```

The autoscaler monitors the load balancer and adds or removes service
containers based on backend activity. Press **Ctrl+C** to stop it; it cleans up
the containers it manages. Then remove the base Compose services:

```powershell
docker compose -f docker-compose.autoscale.yml down
```

## Repository map

```text
autoscaler/                 Standalone Docker-based autoscaler
dashboard/                  FastAPI scenario runner and browser interface
lb/                         Static and dynamic load balancer implementations
service/                    Reservation service and simulated-load variant
tests/                      Load-balancer and autoscaler integration checks
results/                    Autoscaler CSV output
docker-compose.yml          Three-service load-balancer stack
docker-compose.autoscale.yml
                            One-service stack for the standalone autoscaler
autoscale.env               Environment used by the autoscaling service
```
