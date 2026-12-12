import asyncio
import time
import uuid
from pathlib import Path
from urllib.parse import urlparse

import docker
import httpx
from docker.errors import DockerException
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

ROOT = Path(__file__).resolve().parents[1]
SERVICE_IMAGE = "reservation-service-sim:dashboard"
LB_IMAGE = "reservation-lb-dynamic:dashboard"
MAX_SERVICES = 20
REQUEST_CONCURRENCY = 50
AUTOSCALER_MAX_SERVICES = 6
AUTOSCALER_HIGH = 12
AUTOSCALER_LOW = 3

app = FastAPI(title="Reservation test dashboard")
current_run = None
run_tasks = set()


class Scenario(BaseModel):
    autoscaler: bool = True
    service_count: int = Field(default=3, ge=1, le=MAX_SERVICES)
    capacity: int = Field(default=1000, ge=1, le=100000)
    requests: int = Field(default=5000, ge=1, le=100000)


def build_and_start(client, run_id, scenario):
    client.ping()
    client.images.build(
        path=str(ROOT / "service"),
        dockerfile="Dockerfile.sim",
        tag=SERVICE_IMAGE,
        rm=True,
    )
    client.images.build(
        path=str(ROOT / "lb"),
        dockerfile="Dockerfile.dynamic",
        tag=LB_IMAGE,
        rm=True,
    )

    labels = {"reservation-dashboard": "true", "run-id": run_id}
    network_name = f"reservation-dashboard-{run_id[:8]}"
    network = client.networks.create(network_name, driver="bridge", labels=labels)

    redis = client.containers.run(
        "redis:7",
        name=f"reservation-redis-{run_id[:8]}",
        detach=True,
        labels={**labels, "component": "redis"},
    )
    network.connect(redis, aliases=["redis"])
    redis_deadline = time.monotonic() + 30
    while time.monotonic() < redis_deadline:
        result = redis.exec_run(["redis-cli", "ping"])
        if result.exit_code == 0 and b"PONG" in result.output:
            break
        time.sleep(0.25)
    else:
        raise RuntimeError("Redis did not become ready before the timeout.")

    service_name = f"reservation-service-{run_id[:8]}-1"
    service = client.containers.run(
        SERVICE_IMAGE,
        name=service_name,
        detach=True,
        network=network.name,
        environment={
            "REDIS_HOST": "redis",
            "CAPACITY": str(scenario.capacity),
            "WORK_MS": "50",
            "WORKERS": "10",
        },
        labels={**labels, "component": "service"},
    )

    lb = client.containers.run(
        LB_IMAGE,
        name=f"reservation-lb-{run_id[:8]}",
        detach=True,
        network=network.name,
        environment={
            "BACKENDS": f"http://{service_name}:8000",
            "HEALTH_INTERVAL": "0.5",
        },
        ports={"8000/tcp": ("127.0.0.1", None)},
        labels={**labels, "component": "load-balancer"},
    )
    lb.reload()
    port = lb.attrs["NetworkSettings"]["Ports"]["8000/tcp"][0]["HostPort"]

    return {
        "network": network,
        "redis": redis,
        "lb": lb,
        "url": f"http://127.0.0.1:{port}",
        "service_names": [service_name],
    }


async def wait_for_backends(client, expected, timeout=45):
    deadline = time.monotonic() + timeout
    last_error = "the load balancer is not responding"
    while time.monotonic() < deadline:
        try:
            response = await client.get("/admin/backends")
            response.raise_for_status()
            backends = response.json()["backends"]
            if len(backends) >= expected and all(
                backend["healthy"] and not backend.get("draining", False)
                for backend in backends
            ):
                return backends
            last_error = "waiting for services to become healthy"
        except (httpx.HTTPError, KeyError, ValueError) as exc:
            last_error = str(exc)
        await asyncio.sleep(0.25)
    raise RuntimeError(f"Services did not become ready within {timeout}s: {last_error}")


async def add_service(docker_client, runtime, run_id, scenario, name, http_client):
    service = await asyncio.to_thread(
        docker_client.containers.run,
        SERVICE_IMAGE,
        name=name,
        detach=True,
        network=runtime["network"].name,
        environment={
            "REDIS_HOST": "redis",
            "CAPACITY": str(scenario.capacity),
            "WORK_MS": "50",
            "WORKERS": "10",
        },
        labels={
            "reservation-dashboard": "true",
            "run-id": run_id,
            "component": "service",
        },
    )
    runtime["service_names"].append(name)
    response = await http_client.post(
        "/admin/register", json={"url": f"http://{name}:8000"}
    )
    response.raise_for_status()
    await wait_for_backends(http_client, len(runtime["service_names"]))
    return service


async def remove_service(docker_client, runtime, name, http_client):
    response = await http_client.post(
        "/admin/unregister", json={"url": f"http://{name}:8000"}, timeout=20
    )
    response.raise_for_status()
    await asyncio.to_thread(
        lambda: docker_client.containers.get(name).remove(force=True)
    )
    runtime["service_names"].remove(name)


async def read_metrics(http_client):
    response = await http_client.get("/admin/backends")
    response.raise_for_status()
    return response.json()["backends"]


async def run_load(run, http_client, scenario):
    completed = 0
    next_request = 0
    worker_count = min(REQUEST_CONCURRENCY, scenario.requests)

    async def worker():
        nonlocal completed, next_request
        while next_request < scenario.requests:
            index = next_request
            next_request += 1
            try:
                response = await http_client.post(f"/reserve/run-{run['id']}-{index}")
                if response.status_code == 200:
                    run["successful_reservations"] += 1
                elif response.status_code == 409:
                    run["rejected_reservations"] += 1
                else:
                    run["request_errors"] += 1
                    run["last_request_error"] = (
                        f"HTTP {response.status_code} for request {index + 1}"
                    )
            except httpx.HTTPError as exc:
                run["request_errors"] += 1
                run["last_request_error"] = str(exc)
            completed += 1
            run["completed_requests"] = completed

    await asyncio.gather(*(worker() for _ in range(worker_count)))


def serialize_backend(backend):
    return {
        "name": urlparse(backend["url"]).hostname or backend["url"],
        "healthy": backend["healthy"],
        "draining": backend.get("draining", False),
        "active": backend["active"],
        "total": backend["total"],
        "failures": backend["failures"],
    }


def cleanup_run(docker_client, run_id, network_name):
    errors = []
    try:
        containers = docker_client.containers.list(
            all=True, filters={"label": f"run-id={run_id}"}
        )
        for container in containers:
            try:
                container.remove(force=True)
            except DockerException as exc:
                errors.append(f"{container.name}: {exc}")
    except DockerException as exc:
        errors.append(f"Container listing: {exc}")

    try:
        docker_client.networks.get(network_name).remove()
    except docker.errors.NotFound:
        pass
    except DockerException as exc:
        errors.append(f"Network {network_name}: {exc}")
    return errors


async def execute_scenario(run, scenario):
    docker_client = None
    runtime = None
    run["status"] = "preparing"
    try:
        docker_client = await asyncio.to_thread(docker.from_env)
        runtime = await asyncio.to_thread(
            build_and_start, docker_client, run["id"], scenario
        )
        run["network_name"] = runtime["network"].name
        run["status"] = "starting"
        run["load_balancer_url"] = runtime["url"]

        async with httpx.AsyncClient(
            base_url=runtime["url"],
            timeout=httpx.Timeout(30),
            limits=httpx.Limits(max_connections=REQUEST_CONCURRENCY),
        ) as http_client:
            await wait_for_backends(http_client, 1)

            if not scenario.autoscaler:
                for index in range(2, scenario.service_count + 1):
                    name = f"reservation-service-{run['id'][:8]}-{index}"
                    await add_service(
                        docker_client, runtime, run["id"], scenario, name, http_client
                    )
            run["service_names"] = list(runtime["service_names"])
            reset_response = await http_client.post("/reset")
            reset_response.raise_for_status()

            run["status"] = "running"
            load_started = time.monotonic()
            load_task = asyncio.create_task(run_load(run, http_client, scenario))
            window = []
            last_scale_up = 0.0
            last_scale_down = 0.0
            next_auto_id = 1

            while not load_task.done():
                run["elapsed_seconds"] = round(time.monotonic() - load_started, 1)
                try:
                    backends = await read_metrics(http_client)
                    run.pop("metrics_warning", None)
                    run["services"] = [serialize_backend(item) for item in backends]
                    live = [
                        item
                        for item in backends
                        if item["healthy"] and not item.get("draining", False)
                    ]
                    if scenario.autoscaler and live:
                        average_load = sum(item["active"] for item in live) / len(live)
                        window.append(average_load)
                        window = window[-4:]
                        now = time.monotonic()
                        replicas = len(live)
                        if (
                            len(window) == 4
                            and average_load > AUTOSCALER_HIGH
                            and replicas < AUTOSCALER_MAX_SERVICES
                            and now - last_scale_up > 5
                        ):
                            count = min(2, AUTOSCALER_MAX_SERVICES - replicas)
                            for _ in range(count):
                                name = (
                                    f"reservation-auto-{run['id'][:8]}-{next_auto_id}"
                                )
                                next_auto_id += 1
                                await add_service(
                                    docker_client,
                                    runtime,
                                    run["id"],
                                    scenario,
                                    name,
                                    http_client,
                                )
                            last_scale_up = time.monotonic()
                            window.clear()
                            run["autoscaler_actions"].append(
                                f"+{count} service(s)"
                            )
                        elif (
                            len(window) == 4
                            and average_load < AUTOSCALER_LOW
                            and replicas > 1
                            and now - max(last_scale_up, last_scale_down) > 10
                        ):
                            name = next(
                                (
                                    item["name"]
                                    for item in reversed(run["services"])
                                    if item["name"].startswith("reservation-auto-")
                                ),
                                None,
                            )
                            if name:
                                await remove_service(
                                    docker_client, runtime, name, http_client
                                )
                                last_scale_down = time.monotonic()
                                window.clear()
                                run["autoscaler_actions"].append(
                                    f"-1 service ({name})"
                                )
                except (httpx.HTTPError, RuntimeError) as exc:
                    run["metrics_warning"] = str(exc)
                await asyncio.sleep(0.5)

            await load_task
            run["elapsed_seconds"] = round(time.monotonic() - load_started, 2)
            final_metrics = await read_metrics(http_client)
            run["services"] = [serialize_backend(item) for item in final_metrics]
            state_response = await http_client.get("/remaining")
            state_response.raise_for_status()
            state = state_response.json()

            expected = min(scenario.capacity, scenario.requests)
            expected_rejected = max(0, scenario.requests - scenario.capacity)
            run["result"] = {
                "duration_seconds": run["elapsed_seconds"],
                "expected_reservations": expected,
                "successful_reservations": run["successful_reservations"],
                "rejected_reservations": run["rejected_reservations"],
                "expected_rejections": expected_rejected,
                "redis_reservations": state["reservations"],
                "remaining_places": state["remaining"],
                "request_errors": run["request_errors"],
                "success": (
                    run["successful_reservations"] == expected
                    and run["rejected_reservations"] == expected_rejected
                    and state["reservations"] == expected
                    and state["remaining"] == scenario.capacity - expected
                    and run["request_errors"] == 0
                ),
            }
            run["status"] = "completed"
    except Exception as exc:
        run["status"] = "failed"
        run["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        if docker_client is not None:
            final_status = run["status"]
            run["status"] = "cleaning"
            network_name = (
                runtime["network"].name
                if runtime
                else f"reservation-dashboard-{run['id'][:8]}"
            )
            cleanup_errors = []
            try:
                cleanup_errors = await asyncio.to_thread(
                    cleanup_run, docker_client, run["id"], network_name
                )
            except Exception as exc:
                cleanup_errors.append(f"Docker cleanup: {exc}")
            if cleanup_errors:
                run["cleanup_errors"] = cleanup_errors
            try:
                await asyncio.to_thread(docker_client.close)
            except DockerException as exc:
                run.setdefault("cleanup_errors", []).append(
                    f"Closing the Docker client: {exc}"
                )
            run["status"] = final_status


@app.get("/")
async def index():
    return FileResponse(Path(__file__).with_name("index.html"))


@app.post("/api/runs", status_code=202)
async def start_run(scenario: Scenario):
    global current_run
    if current_run and current_run["status"] in {
        "preparing",
        "starting",
        "running",
        "cleaning",
    }:
        raise HTTPException(
            status_code=409, detail="A scenario is already running."
        )

    current_run = {
        "id": uuid.uuid4().hex,
        "status": "queued",
        "config": scenario.model_dump(),
        "completed_requests": 0,
        "successful_reservations": 0,
        "rejected_reservations": 0,
        "request_errors": 0,
        "elapsed_seconds": 0,
        "services": [],
        "autoscaler_actions": [],
        "result": None,
    }
    run = current_run
    response = JSONResponse(status_code=202, content=run)
    task = asyncio.create_task(execute_scenario(run, scenario))
    run_tasks.add(task)
    task.add_done_callback(run_tasks.discard)
    return response


@app.get("/api/runs/current")
async def get_current_run():
    if current_run is None:
        raise HTTPException(status_code=404, detail="No scenario has been launched.")
    return current_run
