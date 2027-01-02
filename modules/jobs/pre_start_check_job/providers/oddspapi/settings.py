"""Política versionada de la ingesta pre-start de OddsPapi.

Aquí vive todo lo que decide QUÉ se pide y QUÉ se guarda: momentos, selección
de mercados y líneas, filtrado de ticks históricos, exchange y caché de líneas
principales. Se cambia editando este archivo, no el entorno.

En el entorno (Config / .env) solo quedan los secretos, la conexión, la
capacidad y lo que cambia entre entornos:

- claves, URL base, timeouts, reintentos, retardos y cooldowns por endpoint
- interruptores de funciones con coste (ENABLE_ODDSPAPI_PRE_START_ODDS,
  ENABLE_ODDSPAPI_PRE_START_HISTORICAL, ENABLE_ODDSPAPI_EXCHANGE_HISTORICAL_REQUESTS)
- workers y máximo de eventos por ejecución
- listas de bookmakers
- inicio de la recuperación (ODDSPAPI_HISTORY_RECOVERY_FROM_UTC)
- guardado de respuestas para depuración (ENABLE_ODDSPAPI_SAVE_*)
- PRE_START_ODDS_*, compartido con los demás proveedores
"""

from __future__ import annotations

from dataclasses import dataclass
from math import isfinite
from typing import Sequence

from .constants import RESTRICTED_CAPTURE_MINUTE


@dataclass(frozen=True)
class OddspapiPreStartSettings:
    """Política completa de adquisición pre-start de OddsPapi."""

    # ------------------------------------------------------------------
    # 1. Endpoints y momentos
    # ------------------------------------------------------------------
    # Etiqueta/fallback del endpoint para llamadas antiguas; la adquisición
    # usa /odds y /historical-odds sin necesidad de este valor.
    default_endpoint: str = "odds"

    # TEMPORAL: momentos (minutos antes del kickoff) en los que se piden cuotas
    # a OddsPapi. Solo afecta a OddsPapi; PRE_START_ODDS_MOMENTS sigue siendo la
    # lista compartida. Vacío = sin restricción. El minuto (ahora T-10 en lugar de
    # T-5) se cambia en RESTRICTED_CAPTURE_MINUTE.
    allowed_moments: tuple[int, ...] = (RESTRICTED_CAPTURE_MINUTE,)

    # True: /odds solo en el minuto de cierre (T-1); los momentos anteriores se
    # saltan salvo que estén en significant_change_forced_moments.
    closing_only: bool = False

    # Momentos donde el flujo clásico (no live) pide /historical-odds para la
    # apertura. Vacío desactiva esa segunda petición. También es la lista de
    # momentos del histórico de exchange.
    opening_historical_moments: tuple[int, ...] = ()

    # Momentos no live que usan la estrategia de cambios significativos
    # (/odds para la caché + /historical-odds en la misma llamada).
    significant_change_forced_moments: tuple[int, ...] = (RESTRICTED_CAPTURE_MINUTE,)

    # ------------------------------------------------------------------
    # 2. Selección de mercados y líneas
    # ------------------------------------------------------------------
    # Solo se guarda la línea principal de cada mercado. En /historical-odds
    # (que no trae mainLine) se decide con la caché de líneas principales.
    persist_main_line_only: bool = True

    # Un único interruptor para `active` (cuota/tick) y `marketActive` (mercado).
    # False: se admiten observaciones suspendidas en el adaptador de /odds, la
    # selección de líneas, la caché de líneas principales, el lector histórico
    # y el selector de exchange. Se dejó en False porque bet365 marca
    # marketActive=false en mercados con cuotas activas (commits d05e81f,
    # bac8f7e, 4d4e12e). Aun así, al elegir la línea principal una línea
    # activa siempre gana a una suspendida; la suspendida solo se elige si no
    # hay ninguna activa.
    require_active_quotes: bool = False

    # Una línea con alguna cuota a este precio o menor no se elige como
    # principal: es relleno (bet365 publica 1.01 al suspender; betfair-ex
    # muestra 1.01-1.03 en mercados sin liquidez). Con 1.02 se aceptan algunos
    # rellenos de betfair-ex a 1.03 a cambio de no descartar favoritos reales.
    line_placeholder_max_price: float = 1.02

    # Orden de bookmakers "donantes" cuando uno no tiene filas propias en la
    # caché de líneas principales. La caché propia siempre gana.
    mainline_cache_fallback_bookmakers: tuple[str, ...] = (
        "pinnacle",
        "bet365",
        "betfair-ex",
    )

    # Listas de permitidos opcionales; vacío = sin filtro extra.
    allowed_market_keys: tuple[str, ...] = ()
    allowed_market_groups: tuple[str, ...] = ()
    allowed_market_periods: tuple[str, ...] = ()

    # ------------------------------------------------------------------
    # 3. Ticks de /historical-odds
    # ------------------------------------------------------------------
    # Los ticks posteriores al kickoff no pueden ser apertura ni cuota actual.
    filter_post_kickoff_ticks: bool = True

    # La apertura solo cuenta si su primer tick está al menos a estos minutos
    # del kickoff.
    initial_odds_min_span_minutes: float = 60.0

    # Persistir los momentos fijos (PRE_START_ODDS_MOMENTS) reconstruidos desde
    # /historical-odds.
    historical_as_of_persist: bool = True

    # Detector de cambios significativos. Activarlo también aplica la limpieza
    # de ticks (precio <= significant_change_min_price, no finitos, post-kickoff).
    significant_change_enabled: bool = True
    # Cambio relativo mínimo frente al ancla (último cambio confirmado).
    significant_change_min_magnitude_pct: float = 10.0
    # Historia mínima (horas antes del kickoff) para buscar cambios.
    significant_change_min_history_hours: float = 20.0
    # Una vuelta atrás dentro de esta ventana descarta el cambio (parpadeo).
    significant_change_flash_reversal_minutes: float = 3.0
    # Precios iguales o menores se descartan (relleno de cuota suspendida).
    significant_change_min_price: float = 1.01

    # ------------------------------------------------------------------
    # 4. Exchange (histórico por outcome)
    # ------------------------------------------------------------------
    exchange_market_keys: tuple[str, ...] = (
        "1x2_full_time",
        "over_under_full_time",
        "asian_handicap_full_time",
        "home_away_full_time",
        "home_away_full_time_including_overtime",
        "over_under_full_time_including_overtime",
        "asian_handicap_full_time_including_overtime",
        "handicap_full_time",
        "handicap_full_time_including_overtime",
        "handicap_first_to_fifth_inning",
        "home_away_first_to_fifth_inning",
        "1x2_first_to_fifth_inning",
    )
    exchange_main_line_only: bool = True
    exchange_include_player_props: bool = False
    # Hockey: 1X2 (3) más cuatro mercados de dos lados (8).
    exchange_max_outcomes_per_event: int = 11
    exchange_max_requests_per_run: int = 40

    # ------------------------------------------------------------------
    # 5. Caché de líneas principales
    # ------------------------------------------------------------------
    # True: la fase pre-start borra filas con más de
    # mainline_cache_retention_days días. Con False la retención no se aplica.
    mainline_cache_cleanup_enabled: bool = False
    mainline_cache_retention_days: int = 2

    def __post_init__(self) -> None:
        for name in (
            "significant_change_min_magnitude_pct",
            "significant_change_min_history_hours",
            "significant_change_flash_reversal_minutes",
            "significant_change_min_price",
            "line_placeholder_max_price",
        ):
            value = getattr(self, name)
            if not isfinite(value):
                raise ValueError(f"{name} must be finite")
        if self.significant_change_min_magnitude_pct <= 0:
            raise ValueError("significant_change_min_magnitude_pct must be positive")
        if self.significant_change_min_history_hours < 0:
            raise ValueError("significant_change_min_history_hours must be non-negative")
        if self.significant_change_flash_reversal_minutes < 0:
            raise ValueError("significant_change_flash_reversal_minutes must be non-negative")
        if self.significant_change_min_price < 1.01:
            raise ValueError("significant_change_min_price must be at least 1.01")
        if self.line_placeholder_max_price < 1.01:
            raise ValueError("line_placeholder_max_price must be at least 1.01")
        if self.initial_odds_min_span_minutes < 0:
            raise ValueError("initial_odds_min_span_minutes must be non-negative")
        for moment in self.significant_change_forced_moments:
            if isinstance(moment, bool) or not isinstance(moment, int) or moment < 0:
                raise ValueError(
                    "significant_change_forced_moments must contain non-negative integers"
                )
        if self.exchange_max_outcomes_per_event < 0:
            raise ValueError("exchange_max_outcomes_per_event must be non-negative")
        if self.exchange_max_requests_per_run < 0:
            raise ValueError("exchange_max_requests_per_run must be non-negative")

    def resolved_opening_historical_moments(
        self,
        moments: Sequence[int] | None = None,
    ) -> list[int]:
        """Return an explicit override, otherwise the versioned setting."""
        # ``None`` means "use the versioned setting"; an empty sequence is an
        # explicit request to disable classic opening enrichment.
        source = self.opening_historical_moments if moments is None else moments
        return [int(moment) for moment in source if moment is not None]

    def is_significant_change_forced(
        self,
        minutes_until_start: int | float | None,
    ) -> bool:
        """Return whether a key moment explicitly selects the detector lane."""
        if minutes_until_start is None:
            return False
        try:
            minute = float(minutes_until_start)
        except (TypeError, ValueError):
            return False
        return minute.is_integer() and int(minute) in set(
            self.significant_change_forced_moments
        )

    def as_list(self, values: Sequence[str] | None) -> list[str] | None:
        cleaned = [str(value).strip() for value in (values or ()) if str(value).strip()]
        return cleaned or None


ODDSPAPI_PRE_START_SETTINGS = OddspapiPreStartSettings()
