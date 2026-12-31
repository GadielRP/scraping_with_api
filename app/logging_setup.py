import logging
import os
import re
import shutil
import sys
from datetime import datetime, timezone

from infrastructure.settings import Config
from shared.temporal import now_in_timezone


_MONTH_NAMES = [
    "",
    "01_January",
    "02_February",
    "03_March",
    "04_April",
    "05_May",
    "06_June",
    "07_July",
    "08_August",
    "09_September",
    "10_October",
    "11_November",
    "12_December",
]

_ODDSPORTAL_LOGGER_PREFIXES = (
    "oddsportal_scraper",  # Legacy compatibility.
    "modules.oddsportal",
    "modules.jobs.pre_start_check_job.oddsportal_worker",
    "modules.jobs.clean_league_cache",
    "infrastructure.persistence.repositories.oddsportal_cache_repository",
)


_YEAR_PREFIX_RE = re.compile(r"^(\d{4})-\d{2}-\d{2}\b")


def _detect_legacy_month_year(month_dir: str) -> str:
    """Infer the 4-digit year for a legacy logs/<NN_Month> directory."""
    newest_mtime = None
    for root, _dirs, files in os.walk(month_dir):
        for name in sorted(files):
            file_path = os.path.join(root, name)
            try:
                with open(file_path, "r", encoding="utf-8", errors="replace") as handle:
                    for _ in range(5):
                        line = handle.readline()
                        if not line:
                            break
                        match = _YEAR_PREFIX_RE.match(line.strip())
                        if match:
                            return match.group(1)
            except OSError:
                pass
            try:
                mtime = os.path.getmtime(file_path)
                if newest_mtime is None or mtime > newest_mtime:
                    newest_mtime = mtime
            except OSError:
                pass

    if newest_mtime is not None:
        return str(datetime.fromtimestamp(newest_mtime, tz=timezone.utc).year)
    return str(now_in_timezone(Config.TIMEZONE).year)


def _merge_legacy_log_file(src_path: str, dst_path: str) -> None:
    """Move legacy log file to dst_path, preserving older entries before newer ones."""
    os.makedirs(os.path.dirname(dst_path), exist_ok=True)
    if not os.path.exists(dst_path):
        os.replace(src_path, dst_path)
        return

    src_size = os.path.getsize(src_path)
    dst_size = os.path.getsize(dst_path)
    if src_size == 0:
        os.remove(src_path)
        return
    if dst_size == 0:
        os.replace(src_path, dst_path)
        return

    # Append the newer destination contents onto the older legacy file, then replace.
    needs_newline = False
    with open(src_path, "rb") as src_read:
        src_read.seek(-1, os.SEEK_END)
        needs_newline = src_read.read(1) != b"\n"

    with open(src_path, "ab") as src_append, open(dst_path, "rb") as dst_read:
        if needs_newline:
            src_append.write(b"\n")
        shutil.copyfileobj(dst_read, src_append)

    os.replace(src_path, dst_path)


def _migrate_legacy_month_dirs(base_dirs=("logs", os.path.join("logs", "oddsportal"))) -> None:
    """Move legacy <base>/<NN_Month>/... log directories under <base>/<YYYY>/<NN_Month>/..."""
    for base_dir in base_dirs:
        if not os.path.isdir(base_dir):
            continue
        for month_name in _MONTH_NAMES[1:]:
            legacy_month_dir = os.path.join(base_dir, month_name)
            if not os.path.isdir(legacy_month_dir):
                continue

            year_folder = _detect_legacy_month_year(legacy_month_dir)
            target_month_dir = os.path.join(base_dir, year_folder, month_name)

            for root, _dirs, files in os.walk(legacy_month_dir):
                rel_root = os.path.relpath(root, legacy_month_dir)
                dst_root = (
                    target_month_dir
                    if rel_root == "."
                    else os.path.join(target_month_dir, rel_root)
                )
                for filename in files:
                    _merge_legacy_log_file(
                        os.path.join(root, filename),
                        os.path.join(dst_root, filename),
                    )

            for root, dirs, files in os.walk(legacy_month_dir, topdown=False):
                if not dirs and not files:
                    try:
                        os.rmdir(root)
                    except OSError:
                        pass
            try:
                os.rmdir(legacy_month_dir)
            except OSError:
                pass


def _get_log_path() -> str:
    """Build the dynamic log file path based on current local date."""
    now = now_in_timezone(Config.TIMEZONE)
    month_folder = _MONTH_NAMES[now.month]
    week_number = min((now.day - 1) // 7 + 1, 4)

    log_dir = os.path.join("logs", str(now.year), month_folder, f"week_{week_number}")
    os.makedirs(log_dir, exist_ok=True)
    return os.path.join(log_dir, "sofascore_odds.log")


def _get_oddsportal_log_path() -> str:
    """Build the OddsPortal-specific log file path."""
    now = now_in_timezone(Config.TIMEZONE)
    month_folder = _MONTH_NAMES[now.month]
    week_number = min((now.day - 1) // 7 + 1, 4)

    log_dir = os.path.join("logs", "oddsportal", str(now.year), month_folder, f"week_{week_number}")
    os.makedirs(log_dir, exist_ok=True)
    return os.path.join(log_dir, "oddsportal.log")


class _WeeklyRotatingFileHandler(logging.FileHandler):
    """File handler that rotates to a new yearly/monthly/weekly path when needed."""

    def __init__(self, path_fn=None, **kwargs):
        self._path_fn = path_fn or _get_log_path
        self._current_path = self._path_fn()
        super().__init__(self._current_path, **kwargs)

    def emit(self, record):
        new_path = self._path_fn()
        if new_path != self._current_path:
            self.close()
            self._current_path = new_path
            self.baseFilename = os.path.abspath(new_path)
            self.stream = self._open()
        super().emit(record)


class _OddsPortalOnlyFilter(logging.Filter):
    """Accept only records owned by, or explicitly tagged for, OddsPortal."""

    def filter(self, record: logging.LogRecord) -> bool:
        if getattr(record, "oddsportal", False):
            return True
        return any(
            record.name == prefix or record.name.startswith(f"{prefix}.")
            for prefix in _ODDSPORTAL_LOGGER_PREFIXES
        )


def setup_logging():
    """Setup logging configuration with weekly-rotated log files."""
    _migrate_legacy_month_dirs()

    root_logger = logging.getLogger()
    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)
        try:
            handler.close()
        except Exception:
            pass

    formatter = logging.Formatter(Config.LOG_FORMAT)
    level = getattr(logging, Config.LOG_LEVEL)

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(level)
    console_handler.setFormatter(formatter)

    file_handler = _WeeklyRotatingFileHandler(mode="a", encoding="utf-8")
    file_handler.setLevel(level)
    file_handler.setFormatter(formatter)

    root_logger.setLevel(level)
    root_logger.addHandler(console_handler)
    root_logger.addHandler(file_handler)

    legacy_op_logger = logging.getLogger("oddsportal_scraper")
    for handler in legacy_op_logger.handlers[:]:
        legacy_op_logger.removeHandler(handler)
        try:
            handler.close()
        except Exception:
            pass
    legacy_op_logger.propagate = True

    op_file_handler = _WeeklyRotatingFileHandler(
        path_fn=_get_oddsportal_log_path,
        mode="a",
        encoding="utf-8",
    )
    op_file_handler.setLevel(level)
    op_file_handler.setFormatter(formatter)
    op_file_handler.addFilter(_OddsPortalOnlyFilter())
    root_logger.addHandler(op_file_handler)

    console_handler.flush()
    file_handler.flush()
    op_file_handler.flush()

    logging.info("Logging system initialized successfully")
    logging.getLogger(__name__).info(
        "OddsPortal dedicated logging initialized with namespace filtering",
        extra={"oddsportal": True},
    )


__all__ = ["setup_logging"]

