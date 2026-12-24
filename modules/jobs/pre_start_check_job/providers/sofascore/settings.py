"""Política versionada de la ingesta pre-start de SofaScore.

Aquí vive todo lo que decide QUÉ se pide y QUÉ se guarda para SofaScore en
pre-start: momentos permitidos y filtrado de mercados en vivo. Se cambia
editando este archivo, no el entorno.

En el entorno (Config / .env) solo quedan la conexión, los límites de
capacidad/rate-limit, proxies y los interruptores que cambian entre entornos:

- SOFASCORE_BASE_URL, REQUEST_DELAY_SECONDS, MAX_RETRIES, proxy y circuit breaker
- ENABLE_ODDS_EXTRACTION, PRE_START_ODDS_MOMENTS (compartido con otros proveedores)
- ODDS_EXTRACTION_SOFASCORE_TRACKED_COMPETITIONS_ONLY
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SofaScorePreStartSettings:
    """Política completa de adquisición e ingesta pre-start de SofaScore."""

    # ------------------------------------------------------------------
    # 1. Momentos
    # ------------------------------------------------------------------
    # Momentos (minutos antes del kickoff) en los que se piden cuotas a
    # SofaScore. Solo afecta a SofaScore; PRE_START_ODDS_MOMENTS sigue siendo
    # la lista compartida. Vacío = sin restricción extra.
    allowed_moments: tuple[int, ...] = ()

    # ------------------------------------------------------------------
    # 2. Selección de mercados
    # ------------------------------------------------------------------
    # False: descarta mercados marcados con isLive=true en la respuesta /odds.
    ingest_live_markets: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.ingest_live_markets, bool):
            raise ValueError("ingest_live_markets must be a bool")
        for moment in self.allowed_moments:
            if isinstance(moment, bool) or not isinstance(moment, int):
                raise ValueError("allowed_moments must contain integers")


SOFASCORE_PRE_START_SETTINGS = SofaScorePreStartSettings()

__all__ = [
    "SOFASCORE_PRE_START_SETTINGS",
    "SofaScorePreStartSettings",
]
