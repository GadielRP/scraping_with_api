"""Application composition. Manual commands do not construct scheduler workers."""

from functools import partial
from datetime import timedelta
import logging
from time import monotonic
from infrastructure.persistence.repositories import EventRepository
from infrastructure.scheduler.slot_recovery import JsonFileSlotWatermarkStore, PreStartSlotGuard
from infrastructure.settings import Config
from infrastructure.settings.job_execution import JobExecutionSettings
from modules.jobs.pre_start_check_job.runtime import PreStartRuntime
from modules.jobs.pre_start_check_job.run_pre_start_check_job import run_pre_start_check_job
from modules.jobs.pre_start_check_job.run_t_minus_one_odds_job import run_t_minus_one_odds_job
from modules.jobs.oddspapi.fixture_discovery.recovery import FixtureDiscoveryService
from shared.execution_context import ExecutionContext, Priority, execution_scope
from shared.runtime_observability import observe_operation

logger = logging.getLogger(__name__)


class ApplicationRuntime:
    def __init__(self):
        self.settings = JobExecutionSettings()
        self.pre_start_slots = PreStartSlotGuard(
            watermark_store=JsonFileSlotWatermarkStore(),
            interval_minutes=Config.POLL_INTERVAL_MINUTES,
            grace_seconds=self.settings.pre_start_startup_grace_seconds,
        )
        from infrastructure.settings.discipline import DisciplineSettings

        self.discipline_settings = DisciplineSettings()
        self.pre_start = PreStartRuntime(EventRepository(), self.settings)
        self.fixtures = FixtureDiscoveryService()
        self.scheduler = None
        from modules.jobs.clean_league_cache import run_clean_league_cache_job
        from modules.jobs.discover_dropping_odds import run_discover_dropping_odds
        from modules.jobs.discover_secondary_sources import run_discover_secondary_sources
        from modules.jobs.midnight_sync_job import run_midnight_sync_job
        from modules.jobs.oddspapi.prematch_odds_recovery import (
            recover_prematch_odds_for_finished_fixtures,
        )
        from modules.jobs.tracked_discovery import run_tracked_discovery_job
        from modules.jobs.tracked_recovery import run_tracked_recovery_job
        from modules.jobs.view_refresh.run_view_refresh import run_view_refresh
        from modules.jobs.results_collection_job import run_results_collection

        self.jobs = dict(
            discipline=self._run_discipline,
            discovery=run_discover_dropping_odds,
            discovery2=run_discover_secondary_sources,
            midnight=run_midnight_sync_job,
            oddspapi_prematch_odds_recovery=recover_prematch_odds_for_finished_fixtures,
            daily=self._run_daily_discovery,
            tracked_discovery=run_tracked_discovery_job,
            tracked_recovery=run_tracked_recovery_job,
            results=run_results_collection,
            results_all=run_results_collection,
            results_date=run_results_collection,
            view_refresh=run_view_refresh,
            fixtures=self.fixtures.run,
            account_usage=self.fixtures.refresh_usage,
            league_cache=run_clean_league_cache_job,
            pre_start=partial(run_pre_start_check_job, self.pre_start, Config.global_debug_mode),
            closing=partial(
                run_t_minus_one_odds_job, self.pre_start, debug_mode=Config.global_debug_mode
            ),
        )

    def _run_discipline(self, **kwargs):
        if kwargs.get("commit") and not self.discipline_settings.full_feed_verified:
            raise ValueError("Verify the full-match comments contract, then set DisciplineSettings.full_feed_verified=True before --commit")
        from modules.jobs.discipline_collection_job.composition import build_discipline_runner

        return build_discipline_runner(self.discipline_settings)(**kwargs)

    def _run_daily_discovery(self):
        from modules.jobs.daily_discovery import run_daily_discovery_job

        result = run_daily_discovery_job(on_pass_finished=self._queue_tracked_discovery)
        self.fixtures.retry_due()
        return result

    def _queue_tracked_discovery(self, daily_pass, day):
        """Follow a daily pass as a separate job; manual commands run without a scheduler."""
        from infrastructure.settings.discovery import TRACKED_DISCOVERY
        from infrastructure.scheduler.contracts import JobRequest
        from shared.temporal import utc_now

        if self.scheduler is None or not TRACKED_DISCOVERY.runs_after(daily_pass, day):
            return
        self.scheduler.dispatch(JobRequest(
            "tracked_discovery", self.jobs["tracked_discovery"], utc_now(), Priority.MAINTENANCE,
        ))

    def run(self, name, **kwargs):
        if name == "fixtures":
            kwargs.setdefault("_trigger", "manual")
        elif name == "results":
            from shared.temporal import now_in_timezone

            kwargs.setdefault(
                "target_date", now_in_timezone(Config.TIMEZONE).date() - timedelta(days=1)
            )
        priority = {
            "pre_start": Priority.PRE_START,
            "closing": Priority.CLOSING,
        }.get(name, Priority.MAINTENANCE)
        deadline = (
            monotonic() + self.settings.pre_start_budget_seconds
            if priority == Priority.PRE_START
            else None
        )
        try:
            with execution_scope(
                ExecutionContext(name, priority, deadline=deadline)
            ), observe_operation(name):
                return self.jobs[name](**kwargs)
        finally:
            if self.scheduler is None:
                self.close()

    def dispatch_scheduled(self, name, scheduled_at, priority, closing=False):
        """Bind occurrence identity and deadline before submitting to the assigned worker."""
        from infrastructure.scheduler.contracts import Admission, JobRequest
        from shared.temporal import in_timezone, utc_now

        local = in_timezone(scheduled_at, Config.TIMEZONE)
        action = self.jobs[name]
        key = name
        expires_at = None
        if closing:
            action = partial(action, scheduled_at=scheduled_at)
            key = f"{name}:{scheduled_at.isoformat()}"
            expires_at = scheduled_at + timedelta(minutes=Config.PRE_START_CLOSING_ODDS_MINUTE)
        elif name == "pre_start":
            slot_guard = getattr(self, "pre_start_slots", None)
            if slot_guard is not None and not slot_guard.claim_slot(scheduled_at):
                logger.info(
                    "Skipping duplicate pre_start slot scheduled_at=%s",
                    scheduled_at.isoformat(),
                )
                return Admission.COALESCED
            # Key moments are measured from the slot, so a late start keeps them.
            slot_action = partial(action, scheduled_at=scheduled_at)
            if slot_guard is not None:
                def run_and_record(job=slot_action, slot=scheduled_at, guard=slot_guard):
                    result = job()
                    guard.mark_completed(slot)
                    return result

                action = run_and_record
            else:
                action = slot_action
        elif name == "midnight":
            target = local.date() - timedelta(days=1)
            action, key = partial(action, target_date=target), f"midnight:{target}"
            from infrastructure.settings.discovery import TRACKED_RECOVERY

            if TRACKED_RECOVERY.runs_after_midnight(local.date()):
                # Follow the sync itself: its duration varies and it can be deferred.
                def sync_then_enqueue_recovery(sync=action):
                    sync()
                    self.scheduler.dispatch(JobRequest(
                        "tracked_recovery", self.jobs["tracked_recovery"], utc_now(), Priority.MAINTENANCE,
                    ))

                action = sync_then_enqueue_recovery
            if not Config.ENABLE_ODDSPAPI_PRE_START_HISTORICAL and Config.ODDSPAPI_HISTORY_RECOVERY_FROM_UTC:
                def sync_then_enqueue_odds_recovery(sync=action):
                    sync()
                    self.scheduler.dispatch(JobRequest(
                        f"oddspapi_prematch_odds_recovery:{target}",
                        partial(
                            self.jobs["oddspapi_prematch_odds_recovery"], target,
                            self.scheduler.critical_work_pending,
                        ),
                        utc_now(), Priority.MAINTENANCE,
                    ))

                action = sync_then_enqueue_odds_recovery
        elif name == "fixtures":
            target = self.fixtures.target_date_for_slot(local)
            action = partial(
                action,
                target_date=target,
                _scheduled_local_date=local.date().isoformat(),
                _scheduled_time=local.strftime("%H:%M"),
            )
            key = f"fixtures:{target}"
        return self.scheduler.dispatch(
            JobRequest(
                key,
                action,
                scheduled_at,
                priority,
                expires_at,
                self.settings.pre_start_budget_seconds if priority == Priority.PRE_START else None,
            )
        )

    def start(self):
        if self.scheduler is not None:
            raise RuntimeError("Application runtime has already started")
        from infrastructure.scheduler import JobScheduler
        from infrastructure.scheduler.serial_executor import SerialExecutor
        from infrastructure.scheduler.schedules import configure_calendar
        from infrastructure.scheduler.contracts import JobRequest
        from shared.temporal import utc_now

        self.scheduler = JobScheduler(
            {
                Priority.PRE_START: SerialExecutor("pre-start", 2, coalesce_active=True),
                Priority.CLOSING: SerialExecutor("closing", 2),
                Priority.MAINTENANCE: SerialExecutor(
                    "maintenance", self.settings.maintenance_capacity
                ),
            }
        )
        configure_calendar(self.scheduler.clock, self.settings, self.dispatch_scheduled)
        slot_guard = getattr(self, "pre_start_slots", None)
        if slot_guard is not None:
            catchup_slot = slot_guard.startup_catchup_slot(utc_now())
            if catchup_slot is not None:
                logger.info(
                    "Recovering missed pre_start slot on startup scheduled_at=%s",
                    catchup_slot.isoformat(),
                )
                self.dispatch_scheduled("pre_start", catchup_slot, Priority.PRE_START)
        self.jobs["view_refresh"] = partial(
            self.jobs["view_refresh"], critical_pending=self.scheduler.critical_work_pending
        )
        from infrastructure.persistence.transient.run_directory import clean_abandoned_runs

        self.scheduler.dispatch(
            JobRequest("temporary_cleanup", clean_abandoned_runs, utc_now(), Priority.MAINTENANCE)
        )
        self.scheduler.dispatch(
            JobRequest("fixture_recovery", self.fixtures.recover_interrupted, utc_now(), Priority.MAINTENANCE)
        )
        self.scheduler.dispatch(
            JobRequest("daily", self.jobs["daily"], utc_now(), Priority.MAINTENANCE)
        )
        self.scheduler.start()

    def close(self):
        deadline = monotonic() + self.settings.shutdown_grace_seconds
        self.pre_start.oddsportal.stop_admission()
        if self.scheduler:
            self.scheduler.stop(timeout=max(0, deadline - monotonic()))
        self.pre_start.oddsportal.close(timeout=max(0, deadline - monotonic()))
