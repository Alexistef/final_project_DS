import asyncio
import time

try:
    from .test_helpers_autoscale import (
        healthy_count,
        run_load,
        sample_replicas,
        wait_for,
        wait_for_single_replica,
    )
except ImportError:
    from test_helpers_autoscale import (
        healthy_count,
        run_load,
        sample_replicas,
        wait_for,
        wait_for_single_replica,
    )

    
async def scale_up_phase():
    stop = asyncio.Event()

    async def load_then_stop():
        res = await run_load(60, 30)
        stop.set()
        return res

    _, timeline = await asyncio.gather(load_then_stop(), sample_replicas(stop))
    return max(n for _, n in timeline if n)


def idle_phase(timeout=120):
    timeline = []
    start = time.time()
    while time.time() - start < timeout:
        n = healthy_count()
        timeline.append((time.time() - start, n))
        if n == 1:
            break
        time.sleep(1)
    return timeline


def test_scale_down_to_one_replica():
    wait_for_single_replica()
    peak = asyncio.run(scale_up_phase())
    print(f"Après la charge: {peak} réplicas. Maintenant plus aucune charge...")
    assert peak >= 2, "Pas de montée: impossible de tester la descente"

    timeline = idle_phase()
    counts = [n for _, n in timeline]
    print("Descente:", " ".join(f"{int(t)}s:{n}" for t, n in timeline[::5]))

    assert counts[-1] == 1, f"Toujours {counts[-1]} réplicas après 120s sans charge"
    assert min(counts) >= 1, "Descendu sous le minimum"
    assert all(b <= a for a, b in zip(counts, counts[1:])), \
        "Le nombre de réplicas a ré-augmenté sans charge (flapping)"
    wait_for(lambda: True, timeout=1)  # (placeholder neutre pour garder l'import)
    print("TEST OK: descente progressive, minimum respecté")


if __name__ == "__main__":
    test_scale_down_to_one_replica()