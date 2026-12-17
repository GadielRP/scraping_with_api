"""SofaScore HTTP client and endpoint facade."""

from __future__ import annotations

import hashlib
import logging
import re
import threading
import time
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, List, Literal, Optional, Tuple

from curl_cffi import requests
from curl_cffi.const import CurlECode

from infrastructure.network import ProxyIdentityManager
from infrastructure.network.json_document import JsonDocument, open_json_document
from infrastructure.settings import Config
from modules.jobs.discovery.filters import UNRESOLVED_SCOPE
from shared.shutdown import is_shutdown_requested
from shared.execution_context import (
    current_priority,
    Priority,
    check_execution_budget,
    WorkDeferred,
    wait_interruptibly,
    request_timeout,
)

from .discovery_feeds import (
    extract_events_and_odds_from_dropping_response,
    extract_events_from_high_value_streaks,
    get_dropping_odds_with_odds_and_events_response,
    get_h2h_events,
    get_high_value_streaks_events,
    get_team_streaks_events,
    get_winning_odds_events,
)
from .event_details import (
    EventResultsResponse,
    get_event_details,
    get_event_comments,
    get_event_statistics,
    get_event_lineups,
    get_event_results,
    update_event_information_from_response,
)
from .event_metadata import UNRESOLVED_ROUND
from .event_normalizer import get_gender, normalize_event_payload
from .challenge import (
    body_preview,
    build_challenge_evidence,
    get_challenge_reason,
    is_sofascore_challenge_response,
    write_challenge_evidence,
)
from .exceptions import (
    SofaScoreChallengeCircuitOpenException,
    SofaScoreChallengeException,
    SofaScoreNotFoundException,
    SofaScoreRateLimitException,
)
from .h2h import get_h2h_events_for_event
from .results_parser import extract_results_from_response
from .schedule_feeds import get_live_events_response_per_sport
from .standings import get_standings_response
from .team_history import get_nearest_event_for_team, get_team_last_results_response
from .winning_odds import get_winning_odds_response

logger = logging.getLogger(__name__)


@dataclass
class _SofaScoreRequestState:
    """HTTP session and proxy identity owned by one calling thread."""

    session: object | None
    proxy_manager: ProxyIdentityManager
    proxy_identity: object | None = None
    is_main_thread: bool = False


def _safe_token_fingerprint(token: str | None) -> str:
    if not token:
        return "none"
    digest = hashlib.sha256(str(token).encode("utf-8")).hexdigest()
    return f"sha256:{digest[:10]}"


def _safe_token_suffix(token: str | None) -> str:
    if not token:
        return "none"
    normalized_token = str(token)
    return normalized_token[-2:] if len(normalized_token) >= 2 else "**"


def _safe_token_context(token: str | None, header_sent: bool) -> dict:
    return {
        "x_requested_with_header_sent": bool(header_sent),
        "x_requested_with_value_non_empty": bool(token),
        "x_requested_with_fingerprint": _safe_token_fingerprint(token),
        "x_requested_with_suffix": _safe_token_suffix(token),
    }


def _safe_transport_error_message(error: Exception) -> str:
    """Redact credentials if a transport exception happens to include a proxy URL."""
    message = str(error)
    return re.sub(r"(?i)(https?://)[^/\s@]+@", r"\1[credentials-redacted]@", message)


def _transport_error_diagnostics(error: Exception) -> tuple[int | None, str, str]:
    """Return libcurl code, symbolic name, and a cautious transport-stage hint."""
    raw_code = getattr(error, "code", None)
    try:
        code = int(raw_code) if raw_code is not None else None
    except (TypeError, ValueError):
        code = None

    try:
        code_name = CurlECode(code).name if code is not None else "unavailable"
    except ValueError:
        code_name = "unknown"

    message = str(error).upper()
    categories = {
        5: "proxy_dns_resolution_failed",
        7: "connect_failed_to_proxy_or_destination",
        28: "connection_timed_out_proxy_or_destination",
        35: "tls_handshake_failed",
        55: "connection_send_failed",
        56: "connection_receive_failed",
        97: "proxy_handshake_or_protocol_failed",
    }
    category = categories.get(code, "transport_or_request_error")
    if code == 56 and "CONNECT" in message:
        category = "proxy_connect_tunnel_failed"
    elif code is None and "PROXY" in type(error).__name__.upper():
        category = "proxy_error_without_libcurl_code"

    return code, code_name, category


class SofaScoreAPI:
    def __init__(self):
        self.base_url = Config.SOFASCORE_BASE_URL
        self.session = None
        self.x_requested_with = getattr(Config, "SOFASCORE_X_REQUESTED_WITH", "XMLHttpRequest")
        self.last_request_time = 0
        self._rate_limit_condition = threading.Condition()
        self._priority_waiters = [0, 0, 0]
        self.proxy_manager = ProxyIdentityManager(Config, client_name="sofascore")
        self.proxy_identity = None
        self._proxy_error_streak = 0
        self._main_thread_id = threading.get_ident()
        self._thread_local = threading.local()
        self.challenge_evidence_enabled = bool(getattr(Config, "global_debug_mode", False))
        self.challenge_response_logging_enabled = bool(
            getattr(Config, "SOFASCORE_CHALLENGE_RESPONSE_LOGGING", False)
        )
        self._challenge_circuit_lock = threading.Lock()
        self._challenge_circuit_threshold = max(
            1,
            int(getattr(Config, "SOFASCORE_CHALLENGE_CIRCUIT_THRESHOLD", 2)),
        )
        self._challenge_circuit_cooldown_seconds = max(
            1,
            int(getattr(Config, "SOFASCORE_CHALLENGE_CIRCUIT_COOLDOWN_SECONDS", 900)),
        )
        self._consecutive_challenge_responses = 0
        self._challenge_circuit_open_until = 0.0
        self._setup_session(reason="initial_setup")

    def _raise_if_challenge_circuit_open(self, endpoint: str) -> None:
        with self._challenge_circuit_lock:
            now = time.monotonic()
            if self._challenge_circuit_open_until and now >= self._challenge_circuit_open_until:
                self._challenge_circuit_open_until = 0.0
                self._consecutive_challenge_responses = 0
            remaining = self._challenge_circuit_open_until - now

        if remaining > 0:
            raise SofaScoreChallengeCircuitOpenException(
                endpoint=endpoint,
                retry_after_seconds=int(remaining + 0.999),
            )

    def _record_challenge_response(self, endpoint: str) -> None:
        opened = False
        with self._challenge_circuit_lock:
            self._consecutive_challenge_responses += 1
            if (
                not self._challenge_circuit_open_until
                and self._consecutive_challenge_responses >= self._challenge_circuit_threshold
            ):
                self._challenge_circuit_open_until = (
                    time.monotonic() + self._challenge_circuit_cooldown_seconds
                )
                opened = True

        if opened:
            logger.error(
                "SofaScore challenge circuit opened for %ss after %s consecutive challenge responses; "
                "new requests will be skipped during cooldown",
                self._challenge_circuit_cooldown_seconds,
                self._consecutive_challenge_responses,
            )

    def _record_successful_response(self) -> None:
        with self._challenge_circuit_lock:
            self._consecutive_challenge_responses = 0

    @property
    def challenge_evidence_enabled(self):
        return getattr(self._thread_local, "challenge_evidence_enabled", Config.global_debug_mode)

    @challenge_evidence_enabled.setter
    def challenge_evidence_enabled(self, enabled):
        self._thread_local.challenge_evidence_enabled = bool(enabled)

    def set_challenge_evidence_enabled(self, enabled: bool) -> None:
        self._thread_local.challenge_evidence_enabled = bool(enabled)

    def _should_capture_challenge_evidence(self) -> bool:
        return bool(self.challenge_evidence_enabled)

    def _should_log_full_challenge_response(self) -> bool:
        return bool(self.challenge_response_logging_enabled)

    def _build_headers(self) -> Dict[str, str]:
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/154.0.0.0 Safari/537.36",
            "Accept": "*/*",
            "Accept-Language": "es-MX,es-419;q=0.9,es;q=0.8,en;q=0.7",
            "Accept-Encoding": "gzip, deflate, br, zstd",
            "Connection": "keep-alive",
            "Origin": "https://www.sofascore.com",
            "Referer": "https://www.sofascore.com/",
            "Sec-Ch-Ua": '"Chromium";v="154", "Google Chrome";v="154", "Not A(Brand";v="99"',
            "Sec-Ch-Ua-Mobile": "?0",
            "Sec-Ch-Ua-Platform": '"Windows"',
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-origin",
            "Cache-Control": "no-cache",
            "Pragma": "no-cache",
        }

        if self.x_requested_with is not None:
            headers["X-Requested-With"] = self.x_requested_with

        return headers

    def _setup_session(self, rotate_proxy_identity: bool = False, reason: str = "runtime"):
        state = _SofaScoreRequestState(
            session=self.session,
            proxy_manager=self.proxy_manager,
            proxy_identity=self.proxy_identity,
            is_main_thread=True,
        )
        self._configure_request_state(
            state,
            rotate_proxy_identity=rotate_proxy_identity,
            reason=reason,
        )

    def _configure_request_state(
        self,
        state: _SofaScoreRequestState,
        *,
        rotate_proxy_identity: bool,
        reason: str,
    ) -> None:
        state.session = requests.Session(impersonate="chrome136")

        if not state.proxy_manager.proxy_enabled:
            logger.info("Proxy disabled - using direct connection")
            state.proxy_identity = None
            self._publish_main_thread_state(state)
            return

        state.proxy_identity = state.proxy_manager.get_identity(
            rotate_session=rotate_proxy_identity,
            reason=reason,
        )

        proxies = state.proxy_manager.build_requests_proxies(state.proxy_identity)
        if not proxies:
            logger.warning(
                "Proxy is enabled but proxy identity is not valid; using direct connection"
            )
            state.proxy_identity = None
            self._publish_main_thread_state(state)
            return

        state.session.proxies = proxies
        self._publish_main_thread_state(state)
        logger.info(
            "SofaScore proxy ready (thread=%s, gen=%s, %s)",
            threading.current_thread().name,
            state.proxy_identity.generation,
            state.proxy_manager.describe_identity(state.proxy_identity),
        )

    def _publish_main_thread_state(self, state: _SofaScoreRequestState) -> None:
        if state.is_main_thread:
            self.session = state.session
            self.proxy_identity = state.proxy_identity

    def _get_request_state(self) -> _SofaScoreRequestState:
        if threading.get_ident() == self._main_thread_id:
            return _SofaScoreRequestState(
                session=self.session,
                proxy_manager=self.proxy_manager,
                proxy_identity=self.proxy_identity,
                is_main_thread=True,
            )

        state = getattr(self._thread_local, "sofascore_request_state", None)
        if state is None:
            state = _SofaScoreRequestState(
                session=None,
                proxy_manager=ProxyIdentityManager(Config, client_name="sofascore"),
            )
            self._configure_request_state(
                state,
                rotate_proxy_identity=False,
                reason="thread_setup",
            )
            self._thread_local.sofascore_request_state = state
        return state

    def _rotate_proxy_identity(
        self,
        reason: str,
        state: _SofaScoreRequestState | None = None,
    ):
        state = state or self._get_request_state()
        if not state.proxy_manager.proxy_enabled:
            return
        old_gen = state.proxy_identity.generation if state.proxy_identity else 0
        self._configure_request_state(
            state,
            rotate_proxy_identity=True,
            reason=reason,
        )
        new_gen = state.proxy_identity.generation if state.proxy_identity else 0
        logger.info(
            "Proxy session rotated: reason=%s, gen %s -> %s "
            "(new curl_cffi session created, thread=%s)",
            reason,
            old_gen,
            new_gen,
            threading.current_thread().name,
        )
        if state.is_main_thread:
            self._proxy_error_streak = 0

    def _rate_limit(self):
        priority = int(current_priority())
        with self._rate_limit_condition:
            self._priority_waiters[priority] += 1
            try:
                while True:
                    check_execution_budget()
                    remaining = Config.REQUEST_DELAY_SECONDS - (
                        time.monotonic() - self.last_request_time
                    )
                    if remaining <= 0 and not any(self._priority_waiters[:priority]):
                        self.last_request_time = time.monotonic()
                        return
                    self._rate_limit_condition.wait(min(max(remaining, 0.01), 0.1))
            finally:
                self._priority_waiters[priority] -= 1
                self._rate_limit_condition.notify_all()

    def _extract_endpoint_event_id(self, endpoint: str) -> int:
        parts = endpoint.split("/")
        if len(parts) >= 3 and parts[1] == "event" and parts[2].isdigit():
            return int(parts[2])
        return 0

    def request_json(
        self,
        endpoint: str,
        params: Optional[Dict] = None,
    ) -> Optional[Dict]:
        """Decode a response while preserving structured provider exceptions."""
        response = self._request(endpoint, params=params)
        if response is None:
            return None
        try:
            return response.json()
        except ValueError:
            logger.exception("Invalid SofaScore JSON endpoint=%s", endpoint)
            return None

    def download_json(
        self, endpoint: str, document: JsonDocument, params: Optional[Dict] = None
    ) -> None:
        """Download to a bounded document without constructing a Python payload."""
        if self._request(endpoint, params=params, document=document) is None:
            raise RuntimeError(f"Incomplete provider response: {endpoint}")

    def _request(
        self, endpoint: str, params: Optional[Dict] = None, *, document: JsonDocument | None = None
    ) -> requests.Response | None:
        """One HTTP/retry implementation for decoded and disk-backed responses."""
        url = f"{self.base_url}{endpoint}"
        headers = self._build_headers()
        x_requested_with_token = headers.get("X-Requested-With")
        request_state = self._get_request_state()

        self._raise_if_challenge_circuit_open(endpoint)
        for attempt in range(Config.MAX_RETRIES):
            request_started_at = None
            response = None
            callback_error = None
            try:
                if is_shutdown_requested():
                    raise KeyboardInterrupt()

                self._raise_if_challenge_circuit_open(endpoint)
                self._rate_limit()
                if is_shutdown_requested():
                    raise KeyboardInterrupt()

                logger.info("✈️ SofaScore GET %s attempt=%s/%s", url, attempt + 1, Config.MAX_RETRIES)
                request_started_at = time.perf_counter()
                transfer_options = {}
                if document is not None:
                    document.reset()

                    def write_chunk(data):
                        nonlocal callback_error
                        try:
                            return document.write(data)
                        except BaseException as exc:
                            callback_error = exc
                            return 0  # libcurl requires a short write to abort.

                    transfer_options["content_callback"] = write_chunk
                response = request_state.session.get(
                    url,
                    headers=headers,
                    params=params,
                    timeout=request_timeout(30),
                    **transfer_options,
                )
                if callback_error is not None:
                    raise callback_error

                if response.status_code == 200:
                    self._proxy_error_streak = 0
                    self._record_successful_response()
                    return response

                if document is not None:
                    document.seek(0)
                    response.content = document.read(65536)
                if is_sofascore_challenge_response(response):
                    self._record_challenge_response(endpoint)
                    reason = get_challenge_reason(response)
                    token_context = _safe_token_context(
                        x_requested_with_token,
                        "X-Requested-With" in headers,
                    )
                    evidence = {"request_token_context": token_context}

                    logger.info(
                        "SofaScore challenge token context: "
                        "token_fingerprint=%s token_suffix=%s endpoint=%s",
                        token_context["x_requested_with_fingerprint"],
                        token_context["x_requested_with_suffix"],
                        endpoint,
                    )

                    capture_full_response = self._should_log_full_challenge_response()
                    if self._should_capture_challenge_evidence() or capture_full_response:
                        challenge_evidence = build_challenge_evidence(
                            response=response,
                            endpoint=endpoint,
                            base_url=self.base_url,
                            attempt=attempt + 1,
                            max_retries=Config.MAX_RETRIES,
                            params=params,
                            proxy_identity=request_state.proxy_identity,
                            request_url=url,
                            include_full_response=capture_full_response,
                        )
                        challenge_evidence["request_token_context"] = token_context
                        challenge_evidence["request_thread"] = threading.current_thread().name
                        evidence = challenge_evidence
                        evidence_written = write_challenge_evidence(evidence)
                        if capture_full_response and evidence_written:
                            logger.error(
                                "Full SofaScore challenge response saved: endpoint=%s "
                                "status=%s attempt=%s body_bytes=%s body_sha256=%s file=%s",
                                endpoint,
                                response.status_code,
                                attempt + 1,
                                challenge_evidence["response_body_bytes"],
                                challenge_evidence["response_body_sha256"],
                                "logs/sofascore_challenge_evidence.jsonl",
                            )
                    else:
                        logger.debug(
                            "SofaScore challenge response capture disabled for %s "
                            "(debug_evidence=%s full_response_logging=%s)",
                            endpoint,
                            self.challenge_evidence_enabled,
                            self.challenge_response_logging_enabled,
                        )

                    logger.error(
                        "SofaScore challenge detected for %s, reason=%s, attempt %s/%s",
                        endpoint,
                        reason,
                        attempt + 1,
                        Config.MAX_RETRIES,
                    )

                    if (
                        attempt == 0
                        and request_state.proxy_manager.should_rotate_on_sofascore_error()
                        and Config.MAX_RETRIES > 1
                    ):
                        self._rotate_proxy_identity(
                            reason=f"http_403_challenge_attempt_{attempt + 1}_{endpoint}",
                            state=request_state,
                        )
                        continue

                    raise SofaScoreChallengeException(
                        self._extract_endpoint_event_id(endpoint),
                        endpoint=endpoint,
                        reason=reason,
                        evidence=evidence,
                    )

                if response.status_code == 407:
                    wait_time = min(30 * (2**attempt), 300)
                    logger.warning(
                        "Proxy returned HTTP 407 (authentication rejected before target response) "
                        "for %s, provider=%s mode=%s endpoint=%s gen=%s waiting=%ss attempt=%s/%s",
                        endpoint,
                        request_state.proxy_manager.provider,
                        request_state.proxy_manager.mode,
                        request_state.proxy_manager.endpoint,
                        (
                            request_state.proxy_identity.generation
                            if request_state.proxy_identity
                            else 0
                        ),
                        wait_time,
                        attempt + 1,
                        Config.MAX_RETRIES,
                    )
                    if request_state.proxy_manager.should_rotate_on_sofascore_error():
                        self._rotate_proxy_identity(
                            reason=f"http_407_attempt_{attempt + 1}_{endpoint}",
                            state=request_state,
                        )
                    if attempt < Config.MAX_RETRIES - 1:
                        wait_interruptibly(wait_time)
                        continue
                    break

                if response.status_code == 429:
                    wait_time = min(60 * (2**attempt), 600)
                    logger.warning(
                        "Rate limited (429) for %s, waiting %ss, attempt %s/%s",
                        endpoint,
                        wait_time,
                        attempt + 1,
                        Config.MAX_RETRIES,
                    )
                    if request_state.proxy_manager.should_rotate_on_sofascore_error():
                        self._rotate_proxy_identity(
                            reason=f"http_429_attempt_{attempt + 1}_{endpoint}",
                            state=request_state,
                        )
                    if attempt < Config.MAX_RETRIES - 1:
                        wait_interruptibly(wait_time)
                        continue
                    raise SofaScoreRateLimitException(
                        self._extract_endpoint_event_id(endpoint),
                        endpoint=endpoint,
                        status_code=response.status_code,
                    )

                if response.status_code == 404:
                    logger.debug("HTTP 404 for %s - skipping retries", endpoint)
                    raise SofaScoreNotFoundException(
                        self._extract_endpoint_event_id(endpoint),
                        endpoint=endpoint,
                    )

                if response.status_code == 403:
                    wait_time = min(30 * (2**attempt), 300)
                    logger.warning(
                        "HTTP 403 for %s, waiting %ss, attempt %s/%s, body=%s",
                        endpoint,
                        wait_time,
                        attempt + 1,
                        Config.MAX_RETRIES,
                        body_preview(getattr(response, "text", "") or ""),
                    )
                    if request_state.proxy_manager.should_rotate_on_sofascore_error():
                        self._rotate_proxy_identity(
                            reason=f"http_403_attempt_{attempt + 1}_{endpoint}",
                            state=request_state,
                        )
                    if attempt < Config.MAX_RETRIES - 1:
                        wait_interruptibly(wait_time)
                        continue
                    raise SofaScoreRateLimitException(
                        self._extract_endpoint_event_id(endpoint),
                        endpoint=endpoint,
                        status_code=response.status_code,
                    )

                if response.status_code in [500, 502, 503, 504, 522, 525]:
                    wait_time = min(5 * (2**attempt), 60)
                    logger.warning(
                        "HTTP %s for %s, waiting %ss, attempt %s/%s",
                        response.status_code,
                        endpoint,
                        wait_time,
                        attempt + 1,
                        Config.MAX_RETRIES,
                    )
                    if attempt < Config.MAX_RETRIES - 1:
                        wait_interruptibly(wait_time)
                        continue
                    break

                logger.error(
                    "HTTP %s for %s: %s",
                    response.status_code,
                    endpoint,
                    response.text,
                )
                break
            except (
                SofaScoreChallengeException,
                SofaScoreNotFoundException,
                SofaScoreRateLimitException,
            ):
                raise
            except (KeyboardInterrupt, WorkDeferred):
                raise
            except Exception as exc:
                if callback_error is not None:
                    raise callback_error
                if is_shutdown_requested():
                    logger.info("Shutdown requested while requesting %s", endpoint)
                    raise KeyboardInterrupt() from exc
                curl_code, curl_code_name, transport_category = _transport_error_diagnostics(exc)
                elapsed_ms = (
                    round((time.perf_counter() - request_started_at) * 1000)
                    if request_started_at is not None
                    else None
                )
                proxy_identity = request_state.proxy_identity
                retrying = isinstance(exc, requests.exceptions.Timeout) and attempt < Config.MAX_RETRIES - 1
                logger.error(
                    "SofaScore request failed before completion: endpoint=%s attempt=%s/%s "
                    "response_received=%s http_status=%s elapsed_ms=%s exception_type=%s "
                    "curl_code=%s curl_code_name=%s diagnosis=%s proxy_configured=%s "
                    "proxy_active=%s proxy_provider=%s proxy_mode=%s proxy_endpoint=%s "
                    "proxy_generation=%s sticky_session_present=%s retrying=%s error=%s",
                    endpoint,
                    attempt + 1,
                    Config.MAX_RETRIES,
                    response is not None,
                    getattr(response, "status_code", None),
                    elapsed_ms,
                    f"{type(exc).__module__}.{type(exc).__qualname__}",
                    curl_code,
                    curl_code_name,
                    transport_category,
                    request_state.proxy_manager.proxy_enabled,
                    bool(proxy_identity and proxy_identity.enabled),
                    request_state.proxy_manager.provider,
                    request_state.proxy_manager.mode,
                    request_state.proxy_manager.endpoint,
                    proxy_identity.generation if proxy_identity else 0,
                    bool(proxy_identity and proxy_identity.session_token),
                    str(retrying).lower(),
                    _safe_transport_error_message(exc),
                )
                if retrying:
                    wait_interruptibly(min(5 * (2**attempt), 60))
                    continue
                break

        return None

    def request_json_or_none(
        self,
        endpoint: str,
        params: Optional[Dict] = None,
    ) -> Optional[Dict]:
        """Execute a tolerant JSON request and return None for expected failures."""
        try:
            return self.request_json(endpoint, params=params)
        except SofaScoreChallengeCircuitOpenException as exc:
            logger.debug(
                "Skipping SofaScore request while challenge circuit is open: %s; retry_after=%ss",
                endpoint,
                exc.retry_after_seconds,
            )
            return None
        except SofaScoreChallengeException as exc:
            logger.error("%s", exc)
            return None
        except SofaScoreNotFoundException as exc:
            logger.warning("%s", exc)
            return None
        except SofaScoreRateLimitException as exc:
            logger.warning("%s", exc)
            return None

    def get_gender(self, home_team: Dict, away_team: Dict) -> str:
        return get_gender(home_team, away_team)

    def normalize_event_payload(
        self, event: Dict, discovery_source: str = "dropping_odds", *, resolved_round=UNRESOLVED_ROUND,
    ) -> Dict:
        return normalize_event_payload(event, discovery_source, resolved_round=resolved_round)

    def get_dropping_odds_with_odds_and_events_response(self, sport: str) -> Optional[Dict]:
        return get_dropping_odds_with_odds_and_events_response(self, sport=sport)

    def get_high_value_streaks_events(self):
        return get_high_value_streaks_events(self)

    def get_team_streaks_events(self):
        return get_team_streaks_events(self)

    def get_h2h_events(self):
        return get_h2h_events(self)

    def get_winning_odds_events(self):
        return get_winning_odds_events(self)

    def get_nearest_event_for_team(self, team_id: int) -> Optional[Dict]:
        return get_nearest_event_for_team(self, team_id)

    def get_event_details(self, event_id: int) -> Optional[Dict]:
        return get_event_details(self, event_id)

    def get_event_comments(self, event_id: int) -> Optional[Dict]:
        return get_event_comments(self, event_id)

    def open_event_comments(self, sofascore_event_id: int | str) -> AbstractContextManager[JsonDocument]:
        return open_json_document(self, f"/event/{sofascore_event_id}/comments")

    def get_event_statistics(self, event_id: int) -> Optional[Dict]:
        return get_event_statistics(self, event_id)

    def open_event_statistics(self, sofascore_event_id: int | str) -> AbstractContextManager[JsonDocument]:
        return open_json_document(self, f"/event/{sofascore_event_id}/statistics")

    def get_event_lineups(self, event_id: int) -> Optional[Dict]:
        return get_event_lineups(self, event_id)

    def get_live_events_response_per_sport(self, sport: str) -> Optional[Dict]:
        return get_live_events_response_per_sport(self, sport)

    def get_team_last_results_response(
        self,
        team_id: int,
        is_tennis_singles: bool = False,
        is_tennis_doubles: bool = False,
        fetch_index: int = 0,
    ) -> Optional[Dict]:
        return get_team_last_results_response(
            self,
            team_id,
            is_tennis_singles=is_tennis_singles,
            is_tennis_doubles=is_tennis_doubles,
            fetch_index=fetch_index,
        )

    def get_winning_odds_response(self, event_id: int) -> Optional[Dict]:
        return get_winning_odds_response(self, event_id)

    def get_standings_response(self, season_id: int, unique_tournament_id: int) -> list[dict] | None:
        return get_standings_response(self, season_id, unique_tournament_id)

    def extract_events_from_high_value_streaks(
        self,
        response: Dict,
        *,
        tracked_competitions=UNRESOLVED_SCOPE,
    ) -> Tuple[List[Dict], List[Dict]]:
        return extract_events_from_high_value_streaks(
            response,
            tracked_competitions=tracked_competitions,
        )

    def get_h2h_events_for_event(self, custom_id: str) -> Optional[Dict]:
        return get_h2h_events_for_event(self, custom_id)

    def get_today_sport_events_response(self, date: str, sport: str, page: int = 1):
        return self.request_json_or_none(f"/sport/{sport}/scheduled-tournaments/{date}/page/{page}")

    def get_unique_tournament_scheduled_events(self, unique_tournament_id: int | str, date: str):
        return self.request_json_or_none(
            f"/unique-tournament/{unique_tournament_id}/scheduled-events/{date}"
        )

    def get_today_sport_events_odds_response(self, date: str, sport: str):
        return self.request_json_or_none(f"/sport/{sport}/odds/1/{date}")

    def open_scheduled_tournaments(
        self, date: str, sport: str, page: int = 1
    ) -> AbstractContextManager[JsonDocument]:
        return open_json_document(self, f"/sport/{sport}/scheduled-tournaments/{date}/page/{page}")

    def open_scheduled_events(
        self, unique_tournament_id: int | str, date: str
    ) -> AbstractContextManager[JsonDocument]:
        return open_json_document(self, f"/unique-tournament/{unique_tournament_id}/scheduled-events/{date}")

    def open_tournament_seasons(self, unique_tournament_id: int | str) -> AbstractContextManager[JsonDocument]:
        return open_json_document(self, f"/unique-tournament/{unique_tournament_id}/seasons")

    def open_season_events(
        self, unique_tournament_id: int | str, season_id: int | str,
        direction: Literal["next", "last"], page: int = 0,
    ) -> AbstractContextManager[JsonDocument]:
        """Nearest upcoming (``next``) or latest played (``last``) events; pages start at zero."""
        return open_json_document(
            self, f"/unique-tournament/{unique_tournament_id}/season/{season_id}/events/{direction}/{page}"
        )

    def open_scheduled_odds(self, date: str, sport: str) -> AbstractContextManager[JsonDocument]:
        return open_json_document(self, f"/sport/{sport}/odds/1/{date}")

    def update_event_information_from_response(self, response: Dict) -> bool:
        return update_event_information_from_response(response)

    def extract_observations_from_response(self, response: Dict):
        from .event_details import extract_observations_from_response as _extract

        return _extract(response)

    def _extract_metadata_snapshot(self, response: Dict):
        from .event_details import _extract_metadata_snapshot

        return _extract_metadata_snapshot(response)

    def get_event_results(
        self,
        event_id: int,
        update_time: bool = False,
        update_court_type: bool = False,
        minutes_until_start: int = 0,
        update_event_info: bool = True,
        return_snapshot: bool = False,
        current_start_time: Optional[datetime] = None,
        canonical_event_id: int | None = None,
        deferred_deletion_event_ids: set[int] | None = None,
        on_not_started: str = "ignore",
        also_parse_result: bool = False,
        log_result_diagnostics: bool = False,
    ) -> EventResultsResponse:
        return get_event_results(
            self,
            event_id,
            canonical_event_id=canonical_event_id,
            update_time=update_time,
            update_court_type=update_court_type,
            minutes_until_start=minutes_until_start,
            update_event_info=update_event_info,
            return_snapshot=return_snapshot,
            current_start_time=current_start_time,
            deferred_deletion_event_ids=deferred_deletion_event_ids,
            on_not_started=on_not_started,
            also_parse_result=also_parse_result,
            log_result_diagnostics=log_result_diagnostics,
        )

    def extract_results_from_response(
        self,
        response: Dict,
        extract_tennis_points: bool = False,
        for_streaks: bool = False,
    ) -> Optional[Dict]:
        return extract_results_from_response(
            response,
            extract_tennis_points=extract_tennis_points,
            for_streaks=for_streaks,
        )

    def extract_events_and_odds_from_dropping_response(
        self,
        response: Dict,
        odds_extraction: bool = True,
        discovery_source: str = "dropping_odds",
        *,
        tracked_competitions=UNRESOLVED_SCOPE,
    ) -> Tuple[List[Dict], Dict]:
        return extract_events_and_odds_from_dropping_response(
            response,
            odds_extraction=odds_extraction,
            discovery_source=discovery_source,
            tracked_competitions=tracked_competitions,
        )

    def check_and_update_starting_time(
        self,
        event_id: int,
        startTimeStamp: int,
        send_alert: bool = False,
        current_starting_time: Optional[datetime] = None,
    ) -> bool | None:
        from modules.jobs.pre_start_check_job.timestamp_corrections import (
            check_and_update_starting_time as _check,
        )

        return _check(
            event_id,
            startTimeStamp,
            send_alert=send_alert,
            current_starting_time=current_starting_time,
        )


api_client = SofaScoreAPI()
