import httpx

from helpers import LB, compose, ensure_all_healthy, state_of, wait_for

ensure_all_healthy()
compose("stop", "service2")
try:
    t = wait_for(lambda: not state_of("service2")["healthy"], timeout=15,
                 what="service2 détecté en panne")
    print(f"Panne détectée en {t:.1f}s")

    total_before = state_of("service2")["total"]
    for _ in range(50):
        assert httpx.get(f"{LB}/remaining", timeout=5).status_code == 200
    assert state_of("service2")["total"] == total_before, \
        "Le LB a envoyé du trafic à un backend en panne"
    print("50 requêtes OK pendant la panne, aucune vers service2")
finally:
    compose("start", "service2")

t = wait_for(lambda: state_of("service2")["healthy"], timeout=30,
             what="service2 réintégré")
print(f"service2 réintégré après {t:.1f}s")
print("TEST OK: health checks")