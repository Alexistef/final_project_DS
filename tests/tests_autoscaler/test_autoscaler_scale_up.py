import asyncio
import statistics

try:
    from .test_helpers_autoscale import run_load, sample_replicas, wait_for_single_replica
except ImportError:
    from test_helpers_autoscale import run_load, sample_replicas, wait_for_single_replica

MAX_REPLICAS = 6
WORKERS = 60
DURATION = 45


async def run_scale_up_test():
    stop = asyncio.Event()

    async def load_then_stop():
        res = await run_load(WORKERS, DURATION)
        stop.set()
        return res

    results, timeline = await asyncio.gather(load_then_stop(), sample_replicas(stop))

    counts = [n for _, n in timeline if n is not None]
    peak = max(counts)
    first_up = next((t for t, n in timeline if n and n > 1), None)
    print("Réplicas dans le temps:", " ".join(f"{int(t)}s:{n}" for t, n in timeline[::3]))
    print(f"Pic: {peak} | premier ajout visible à {first_up:.0f}s" if first_up else f"Pic: {peak} | aucun ajout")

    def median_latency(a, b):
        vals = [lat for t, _, lat in results if a <= t < b]
        return statistics.median(vals) * 1000 if vals else float("nan")

    print(f"Latence médiane 0-8s: {median_latency(0, 8):.0f} ms | " f"{DURATION - 10}-{DURATION}s: {median_latency(DURATION - 10, DURATION):.0f} ms")

    errors = [c for _, c, _ in results if c != 200]
    print(f"{len(results)} requêtes, {len(errors)} erreurs")

    assert peak >= 3, "L'autoscaler n'a pas réagi (est-il lancé dans l'autre terminal ?)"
    assert peak <= MAX_REPLICAS, f"Le maximum de {MAX_REPLICAS} n'est pas respecté"
    assert not errors, f"Le client a vu des erreurs pendant la montée: {set(errors)}"
    print("TEST OK: montée en charge sans erreur")


def test_scale_up_without_errors():
    wait_for_single_replica()   # part toujours d'un état à 1 conteneur
    asyncio.run(run_scale_up_test())


if __name__ == "__main__":
    test_scale_up_without_errors()