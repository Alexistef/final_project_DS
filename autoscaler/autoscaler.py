import argparse
import csv
import os
import statistics
import time

import docker
import httpx

LABEL = "managed-by=autoscaler"


def load_env(path):
    env = {}
    if os.path.exists(path):
        with open(path) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    env[k.strip()] = v.strip()
    return env


p = argparse.ArgumentParser()
p.add_argument("--lb", default="http://localhost:8000")
p.add_argument("--image", default="reservation-service-sim:latest")
p.add_argument("--network", default="autoscale-net")
p.add_argument("--env-file", default="autoscale.env")
p.add_argument("--min", type=int, default=1, dest="min_n")
p.add_argument("--max", type=int, default=6, dest="max_n")
p.add_argument("--high", type=float, default=12, help="seuil haut: requêtes actives par backend")
p.add_argument("--low", type=float, default=3, help="seuil bas")
p.add_argument("--interval", type=float, default=1.0, help="période d'échantillonnage (s)")
p.add_argument("--window", type=int, default=4, help="nombre d'échantillons moyennés")
p.add_argument("--step-up", type=int, default=2, help="conteneurs ajoutés par décision")
p.add_argument("--cooldown-up", type=float, default=5)
p.add_argument("--cooldown-down", type=float, default=10)
p.add_argument("--log", default="results/autoscaler_log.csv")
p.add_argument("--cleanup", action="store_true", help="supprime les conteneurs de l'autoscaler et quitte")
args = p.parse_args()

SERVICE_ENV = {"REDIS_HOST": "redis", **load_env(args.env_file)}

dcli = docker.from_env()
http = httpx.Client(timeout=5)
pool: list[str] = []   # conteneurs créés par l'autoscaler, dans l'ordre de création
next_id = 1


def lb_backends():
    return http.get(f"{args.lb}/admin/backends").json()["backends"]


def cleanup():
    for c in dcli.containers.list(all=True, filters={"label": LABEL}):
        try:
            http.post(f"{args.lb}/admin/unregister", json={"url": f"http://{c.name}:8000"}, timeout=20)
        except Exception:
            pass
        c.remove(force=True)
        print(f"[cleanup] {c.name} supprimé")


def scale_up(n_new: int):
    global next_id
    t0 = time.time()
    urls = []
    for _ in range(n_new):
        name = f"auto-{next_id}"
        next_id += 1
        dcli.containers.run(args.image, name=name, detach=True, network=args.network,
                            environment=SERVICE_ENV, labels={"managed-by": "autoscaler"})
        url = f"http://{name}:8000"
        http.post(f"{args.lb}/admin/register", json={"url": url})
        pool.append(name)
        urls.append(url)
    deadline = time.time() + 30   # attend que le LB les juge prêts, pour mesurer la mise en service
    while time.time() < deadline:
        state = {b["url"]: b["healthy"] for b in lb_backends()}
        if all(state.get(u) for u in urls):
            break
        time.sleep(0.25)
    print(f"[scale-up] +{n_new} conteneur(s), opérationnel(s) en {time.time() - t0:.1f}s")


def scale_down():
    name = pool.pop()  # le plus récent
    t0 = time.time()
    http.post(f"{args.lb}/admin/unregister", json={"url": f"http://{name}:8000"}, timeout=20)
    try:
        dcli.containers.get(name).remove(force=True)
    except docker.errors.NotFound:
        print(f"[scale-down] {name} déjà absent")
    print(f"[scale-down] -1 conteneur ({name}), retiré en {time.time() - t0:.1f}s")


def main():
    cleanup()
    if args.cleanup:
        return
    os.makedirs(os.path.dirname(args.log) or ".", exist_ok=True)
    log_file = open(args.log, "w", newline="")
    log = csv.writer(log_file)
    log.writerow(["t", "replicas", "total_active", "avg_load", "action"])

    window: list[float] = []
    last_up = last_down = 0.0
    start = time.time()
    print(f"Autoscaler lancé: min={args.min_n} max={args.max_n} high={args.high} low={args.low}")

    try:
        while True:
            time.sleep(args.interval)
            try:
                live = [b for b in lb_backends() if b["healthy"] and not b["draining"]]
            except Exception as e:
                print(f"LB injoignable: {e}")
                continue
            n = len(live)
            if n == 0:
                continue
            total = sum(b["active"] for b in live)
            window.append(total / n)
            window = window[-args.window:]
            avg = statistics.mean(window)
            full = len(window) == args.window
            now = time.time()
            action = ""
            replicas = 1 + len(pool)

            if full and avg > args.high and replicas < args.max_n and now - last_up > args.cooldown_up:
                k = min(args.step_up, args.max_n - replicas)
                scale_up(k)
                last_up = time.time()
                window.clear()
                action = f"up+{k}"
            elif (full and avg < args.low and replicas > args.min_n and pool and now - max(last_up, last_down) > args.cooldown_down):
                scale_down()
                last_down = time.time()
                window.clear()
                action = "down-1"

            log.writerow([round(time.time() - start, 1), replicas, total, round(avg, 1), action])
            log_file.flush()
    except KeyboardInterrupt:
        print("\nArrêt demandé")
    finally:
        log_file.close()
        cleanup()


main()