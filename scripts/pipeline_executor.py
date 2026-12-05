import os
import sys
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
import subprocess
import platform
import shutil
import argparse
import logging
import threading
from db.queries import get_next_code
from utils.utils import set_batch_status
from utils.logger import setup_logger
from constants import LOG_PATH, APPLE_PHOTOS_DB_COPY_PATH, APPLE_PHOTOS_DB_LOCK_PATH, MEDIA_ORGANIZER_DB_PATH, STAGING_ROOT, is_in_backup_window
import json
import re
import socket
import errno
import fcntl
import signal
from contextlib import contextmanager
import sqlite3
from uuid import uuid4
import time
from datetime import datetime, timedelta
import tzlocal
from datetime import timezone
from dataclasses import dataclass
from typing import List
import atexit
from db.connections import get_connection, get_cursor, commit, close as close_conn

LOCK_FILE = os.path.abspath(os.path.join(os.path.dirname(__file__), "../db/executor.lock"))
BACKUP_LOCK_FILE = os.path.abspath(os.path.join(os.path.dirname(__file__), "../db/backup.lock"))
PAUSED_FILE = os.path.abspath(os.path.join(os.path.dirname(__file__), "../db/executor.paused"))
STOP_AFTER_STEP_FILE = os.path.abspath(os.path.join(os.path.dirname(__file__), "../db/executor.stop_after_step"))


class GracefulShutdownInterrupt(Exception):
    """Raised when SIGTERM/SIGINT or stop-after-step requests a clean shutdown."""


_shutdown_event = threading.Event()
_active_child_lock = threading.Lock()
_active_child_proc = None


def _handle_shutdown_signal(signum, _frame):
    if not _shutdown_event.is_set():
        try:
            sig_name = signal.Signals(signum).name
        except Exception:
            sig_name = str(signum)
        print(f"\n🛑 Received {sig_name} — initiating graceful executor shutdown...", flush=True)
        _shutdown_event.set()


def _terminate_active_child():
    """Forward SIGINT -> SIGTERM -> SIGKILL gracefully to any active child subprocess."""
    with _active_child_lock:
        proc = _active_child_proc
    if not proc or proc.poll() is not None:
        return
    for sig, wait_s in ((signal.SIGINT, 8.0), (signal.SIGTERM, 5.0)):
        try:
            proc.send_signal(sig)
        except OSError:
            return
        deadline = time.time() + wait_s
        while time.time() < deadline:
            if proc.poll() is not None:
                return
            time.sleep(0.2)
    try:
        proc.kill()
        proc.wait(timeout=2.0)
    except Exception:
        pass


def _sleep_interruptible(seconds: float) -> None:
    """Sleep in short slices and raise GracefulShutdownInterrupt if shutdown is signaled."""
    deadline = time.time() + seconds
    while time.time() < deadline:
        if _shutdown_event.is_set():
            raise GracefulShutdownInterrupt("Interrupted during wait loop")
        time.sleep(min(0.5, max(0.0, deadline - time.time())))


def _check_stop_after_step(context_label: str) -> None:
    """Stop cleanly between steps/batches if executor.stop_after_step sentinel exists."""
    if _shutdown_event.is_set():
        raise GracefulShutdownInterrupt(f"Shutdown signaled after {context_label}")
    if os.path.exists(STOP_AFTER_STEP_FILE):
        try:
            os.remove(STOP_AFTER_STEP_FILE)
        except OSError:
            pass
        try:
            os.makedirs(os.path.dirname(PAUSED_FILE), exist_ok=True)
            with open(PAUSED_FILE, "w", encoding="utf-8") as pf:
                json.dump(
                    {
                        "paused_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
                        "reason": "stop_after_step",
                        "completed_step": context_label,
                    },
                    pf,
                    indent=2,
                )
        except OSError:
            pass
        logger.info(f"⏸️ Graceful stop-after-step requested; stopping cleanly after '{context_label}' and pausing auto-cron.")
        raise GracefulShutdownInterrupt(f"Stop after step '{context_label}'")

class ExecutorState:
    def __init__(self):
        self.lock = threading.Lock()
        self.current_month = None
        self.current_plan_id = None
        self.current_step_label = None
        self.current_step_start_time = None
        self.batch_start_time = None
        self.executed_count = 0
        self.running = True

executor_state = ExecutorState()

def format_duration(seconds):
    if seconds is None or seconds < 0:
        return "0s"
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    if h > 0:
        return f"{h}h {m}m {s}s"
    elif m > 0:
        return f"{m}m {s}s"
    else:
        return f"{s}s"

def report_status(c_month, c_plan_id, c_step, step_start, b_start, executed_count):
    active_plans = []
    total_assets = 0
    uploaded_assets = 0
    batch_status_code = "—"
    batch_status_desc = "—"
    staged_count = 0

    try:
        conn = sqlite3.connect(f"file:{MEDIA_ORGANIZER_DB_PATH}?mode=ro", uri=True, timeout=5.0)
        cursor = conn.cursor()
        
        # Query active queue
        cursor.execute("SELECT id, planned_month FROM planned_execution WHERE active = 1 ORDER BY id ASC")
        active_plans = cursor.fetchall()

        if c_month:
            # Query batch status
            cursor.execute("SELECT status_code FROM month_batches WHERE month = ?", (c_month,))
            s_row = cursor.fetchone()
            if s_row and s_row[0]:
                batch_status_code = s_row[0]
                cursor.execute("SELECT pipeline_stage, full_description FROM batch_status WHERE code = ?", (batch_status_code,))
                desc_row = cursor.fetchone()
                if desc_row:
                    batch_status_desc = f"{desc_row[0]} {desc_row[1]}"

            # Query asset progress
            cursor.execute("SELECT COUNT(*) FROM assets WHERE month = ? AND (ignore_continuity_check = 0 OR ignore_continuity_check IS NULL)", (c_month,))
            tot_row = cursor.fetchone()
            total_assets = tot_row[0] if tot_row else 0

            cursor.execute("SELECT COUNT(*) FROM assets WHERE month = ? AND uploaded_to_google = 1", (c_month,))
            up_row = cursor.fetchone()
            uploaded_assets = up_row[0] if up_row else 0

        conn.close()
    except Exception as e:
        logger.warning(f"Status heartbeat database read warning: {e}")

    if c_month:
        staging_dir = os.path.join(STAGING_ROOT, c_month)
        if os.path.isdir(staging_dir):
            try:
                staged_count = len([f for f in os.listdir(staging_dir) if os.path.isfile(os.path.join(staging_dir, f)) and not f.startswith('.')])
            except Exception:
                pass

    display_step = c_step
    if display_step == "2.4 Partial upload to Google Photos due to insufficient space":
        display_step = "2.4 Upload to Google Account from Staging Folder"

    # Check live upload progress from log tail if an upload is actively running
    live_uploaded = None
    live_total = None
    live_eta = None
    if c_month and display_step and "2.4" in display_step and os.path.exists(LOG_PATH):
        try:
            with open(LOG_PATH, "r", encoding="utf-8", errors="replace") as lf:
                recent_lines = lf.readlines()[-40:]
            for rline in reversed(recent_lines):
                if "[upload_to_google_photos:" in rline:
                    m_up = re.search(r'\[(\d+)/(\d+)\]\s+(Uploaded|Uploading):.*Est\.\s+Completion:\s+([^\s]+)\s+\(([^)]+)\)', rline)
                    if m_up:
                        idx_num = int(m_up.group(1))
                        tot_num = int(m_up.group(2))
                        action_type = m_up.group(3)
                        live_uploaded = idx_num if action_type == "Uploaded" else max(0, idx_num - 1)
                        live_total = tot_num
                        live_eta = f"{m_up.group(4)} ({m_up.group(5)})"
                        break
        except Exception:
            pass

    eff_uploaded = max(uploaded_assets, live_uploaded) if live_uploaded is not None else uploaded_assets
    eff_total = live_total if (live_total is not None and live_total > 0) else total_assets
    if eff_total > 0 and eff_uploaded > eff_total:
        eff_total = total_assets

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    lines = []
    lines.append("\n" + "=" * 90)
    lines.append(f"⏱️  [Status Heartbeat] Pipeline Executor Progress ({now_str})")
    lines.append("-" * 90)
    if c_month:
        b_elapsed = format_duration(time.time() - b_start) if b_start else "0s"
        s_elapsed = format_duration(time.time() - step_start) if step_start else "0s"
        lines.append(f" • Active Batch:      {c_month} (Queue ID: {c_plan_id}, batch elapsed: {b_elapsed})")
        if display_step:
            lines.append(f" • Current Step:      {display_step} (step elapsed: {s_elapsed})")
        lines.append(f" • Batch Status:      {batch_status_code} ({batch_status_desc})")
        if eff_total > 0:
            pct = (eff_uploaded / eff_total) * 100.0
            eta_line_str = f" | ETA: {live_eta}" if live_eta else ""
            lines.append(f" • Asset Progress:    {eff_uploaded} / {eff_total} uploaded ({pct:.1f}%){eta_line_str} | {staged_count} staged export file(s)")
        else:
            lines.append(f" • Asset Progress:    {staged_count} staged export file(s)")
    else:
        lines.append(" • Active Batch:      None (Waiting / Idle)")

    pending_queue_count = len(active_plans)
    if active_plans:
        queue_str = ", ".join([r[1] for r in active_plans])
        lines.append(f" • Remaining Queue:   {pending_queue_count} batch(es) pending [{queue_str}] (Completed so far: {executed_count})")
    else:
        lines.append(f" • Remaining Queue:   0 batches pending (Completed so far: {executed_count})")
    lines.append("=" * 90 + "\n")

    report_text = "\n".join(lines)
    print(report_text, flush=True)
    pct_str = f" ({(eff_uploaded / eff_total) * 100.0:.1f}%)" if eff_total > 0 else ""
    eta_hb_str = f" | ETA: {live_eta}" if live_eta else ""
    logger.info(f"⏱️ Heartbeat: Batch {c_month or 'None'} | Step: {display_step or 'None'} | Assets: {eff_uploaded}/{eff_total}{pct_str}{eta_hb_str} | Queue pending: {pending_queue_count}")

def status_reporter_worker(interval_sec=180):
    while True:
        elapsed = 0
        while elapsed < interval_sec:
            time.sleep(5)
            elapsed += 5
            with executor_state.lock:
                if not executor_state.running:
                    return

        with executor_state.lock:
            if not executor_state.running:
                return
            c_month = executor_state.current_month
            c_plan_id = executor_state.current_plan_id
            c_step = executor_state.current_step_label
            step_start = executor_state.current_step_start_time
            b_start = executor_state.batch_start_time
            ex_count = executor_state.executed_count

        try:
            report_status(c_month, c_plan_id, c_step, step_start, b_start, ex_count)
        except Exception as e:
            logger.warning(f"Error in status reporter heartbeat: {e}")


def is_pid_alive(pid):
    if pid is None:
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError as err:
        if err.errno == errno.ESRCH:
            return False
        return True

def acquire_lock(is_cron=False):
    if os.path.exists(LOCK_FILE):
        try:
            with open(LOCK_FILE, "r") as f:
                pid = int(f.read().strip())
            if is_pid_alive(pid):
                logger.info(f"⏭️ Executor is already running (PID: {pid}). Exiting.")
                sys.exit(0)
            else:
                logger.warning(f"⚠️ Found stale executor lock file from dead PID {pid}. Overriding lock.")
        except (ValueError, OSError):
            pass

    # Check if we are inside the nightly backup window (02:55 - 06:15)
    if is_in_backup_window():
        if is_cron:
            logger.info("⏸️ Current time is inside nightly backup window (02:55 - 06:15). Skipping execution for now.")
            sys.exit(0)
        else:
            logger.info(f"⏸️ Current time ({datetime.now().strftime('%H:%M:%S')}) is inside nightly backup window (02:55 - 06:15).")
            logger.info("Pausing executor until 06:15 to allow nightly backups to run undisturbed...")
            while is_in_backup_window():
                time.sleep(30)
            logger.info(f"🌅 Outside backup window ({datetime.now().strftime('%H:%M:%S')}). Proceeding with executor startup!")

    try:
        os.makedirs(os.path.dirname(LOCK_FILE), exist_ok=True)
        with open(LOCK_FILE, "w") as f:
            f.write(str(os.getpid()))
        atexit.register(release_lock)
        logger.info(f"🔒 Acquired execution lock file (PID: {os.getpid()}).")
    except Exception as e:
        logger.error(f"Failed to create lock file: {e}")
        sys.exit(1)

def release_lock():
    try:
        if os.path.exists(LOCK_FILE):
            os.remove(LOCK_FILE)
            logger.info("🔓 Released execution lock file.")
    except Exception as e:
        logger.warning(f"Failed to release lock file: {e}")

@contextmanager
def _flock_lock_file():
    flock_path = f"{APPLE_PHOTOS_DB_LOCK_PATH}.flock"
    os.makedirs(os.path.dirname(flock_path), exist_ok=True)
    with open(flock_path, "a+") as f:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(f.fileno(), fcntl.LOCK_UN)

def read_lock_file():
    if not os.path.exists(APPLE_PHOTOS_DB_LOCK_PATH):
        return None
    try:
        with open(APPLE_PHOTOS_DB_LOCK_PATH, "r") as f:
            return json.load(f)
    except Exception:
        return None

def write_lock_file(status, pid, started_at_utc=None, latest_successful_refresh_utc="—", operation=None):
    try:
        if started_at_utc and not started_at_utc.endswith(" UTC"):
            started_at_utc = f"{started_at_utc} UTC"
        lock_data = {
            "status": status,
            "pid": pid,
            "started_at_utc": started_at_utc,
            "host": socket.gethostname(),
            "latest_successful_refresh_utc": latest_successful_refresh_utc
        }
        if operation:
            lock_data["operation"] = operation
        with open(APPLE_PHOTOS_DB_LOCK_PATH, "w") as f:
            json.dump(lock_data, f, indent=2)
    except Exception as e:
        logger.warning(f"Failed to write lock file: {e}")

def acquire_db_lock():
    while True:
        if os.path.exists(BACKUP_LOCK_FILE):
            logger.info("ℹ️ Database backup is currently in progress (db/backup.lock). Waiting for backup completion...")
            _sleep_interruptible(3)
            continue

        wait_msg = None
        acquired = False
        with _flock_lock_file():
            lock = read_lock_file()
            last_refresh = "—"

            if lock:
                last_refresh = lock.get("latest_successful_refresh_utc", "—")
                status = lock.get("status")
                lock_pid = lock.get("pid")

                if status in ["refreshing", "planner_active"]:
                    if is_pid_alive(lock_pid):
                        wait_msg = f"ℹ️ Database copy is currently locked by {status} (PID: {lock_pid}). Waiting for lock release..."
                    else:
                        logger.warning(f"⚠️ Found stale {status} lock file from dead PID {lock_pid}. Overriding lock.")
                        acquired = True
                elif status == "executor_active" and lock_pid == os.getpid():
                    # Already own the lock
                    return
                elif status == "executor_active" and is_pid_alive(lock_pid):
                    wait_msg = f"ℹ️ Another executor holds the DB lock (PID: {lock_pid}). Waiting for lock release..."
                else:
                    acquired = True
            else:
                acquired = True

            if acquired:
                logger.info(f"🔐 Acquiring executor database lock (PID: {os.getpid()}).")
                write_lock_file(
                    status="executor_active",
                    pid=os.getpid(),
                    started_at_utc=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                    latest_successful_refresh_utc=last_refresh,
                    operation="Pipeline Executor"
                )
                return

        if wait_msg:
            logger.info(wait_msg)
        _sleep_interruptible(10)

def release_db_lock():
    with _flock_lock_file():
        lock = read_lock_file()
        if lock and lock.get("pid") == os.getpid() and lock.get("status") == "executor_active":
            logger.info("🔓 Releasing executor database lock.")
            write_lock_file(
                status="available",
                pid=None,
                latest_successful_refresh_utc=lock.get("latest_successful_refresh_utc", "—")
            )



@dataclass
class PipelineStep:
    # description: str
    label: str
    code: str
    command: List[str]

def interactive_mode(all_steps, bootstrap_count):
    print("\n📋 Pipeline Step Selection (interactive mode)")
    print("============================================")
    print(" Bootstrap Steps")
    for idx, step in enumerate(all_steps[:bootstrap_count]):
        print(f"  {idx:>2}: {step.label}")
    print("\n Regular Steps")
    for idx, step in enumerate(all_steps[bootstrap_count:], start=bootstrap_count):
        print(f"  {idx:>2}: {step.label}")
    print("============================================")

    default_from = 0
    from_input = input(f"\n🔢 Enter START step index [default: {default_from}]: ").strip()
    from_index = int(from_input) if from_input else default_from

    default_to = len(all_steps) - 1
    to_input = input(f"🔢 Enter END step index (inclusive) [default: {default_to}]: ").strip()
    to_index = int(to_input) + 1 if to_input else default_to + 1

    return from_index, to_index


MODULE_TAG = "run_pipeline"

# Generate a unique session ID
session_id = str(uuid4())
logger = setup_logger(LOG_PATH, MODULE_TAG, extra_fields={"session_id": session_id})
logger.info(f"🆔 Session ID: {session_id}")
for handler in logger.handlers:
    handler.setFormatter(logging.Formatter('%(asctime)s [%(name)s:%(lineno)d] - %(levelname)s - %(message)s'))


def run_bootstrap_steps(bootstrap_steps, from_index, to_index, dry_run, sync_metadata_label, month):
    for i, step in enumerate(bootstrap_steps):
        if i < from_index or (to_index is not None and i >= to_index):
            continue
        if not run_step(step, dry_run, month):
            logger.error(f"❌ Pipeline execution halted. Session ID: {session_id}")
            sys.exit(1)

def run_regular_steps(bootstrap_steps, steps, from_index, to_index, dry_run, month):
    for i, step in enumerate(steps, start=len(bootstrap_steps)):
        if i < from_index or (to_index is not None and i >= to_index):
            continue

        if step.code and not month: # A step with a code requires a month batch
            logger.warning(f"⚠️ No batch found in status {step.code} — skipping step {step.label}")
            continue

        # --- Begin status check logic ---
        # For a planned month, we check its current status against what the step expects.
        if month and step.code:
            acquire_db_lock()
            conn = get_connection()
            cur_status = conn.cursor()
            # Find the status of the month we are supposed to process
            cur_status.execute("SELECT status_code FROM month_batches WHERE month = ?", (month,))
            row = cur_status.fetchone()
            batch_status_code = row[0] if row else None
            
            expected_prev_code = None
            if batch_status_code:
                cur_status.execute("SELECT preceding_code FROM batch_status WHERE code = ? AND transition_type IN ('pipeline', 'retryable')", (step.code,))
                expected_prev = cur_status.fetchone()
                expected_prev_code = expected_prev[0] if expected_prev else None
                
            close_conn()
            release_db_lock()
            
            if batch_status_code and expected_prev_code and batch_status_code != expected_prev_code:
                # Allow retry if the batch is in the error state of the CURRENT step
                if batch_status_code == str(step.code) + 'E':
                    logger.info(f"🔄 Retrying failed step '{step.label}' for month {month} (Current status: {batch_status_code}).")
                else:
                    logger.info(f"⏭️ Skipping step '{step.label}' for month {month}. Its status '{batch_status_code}' doesn't match the expected preceding status '{expected_prev_code}'.")
                    continue
        # --- End status check logic ---

        # Step 550 and 650 cloud archive retention handling
        if step.code == '550' and not dry_run:
            logger.info(f"⭐️ Pulling Google Photos favorites for {month}...")

        if step.code == '650' and not dry_run:
            logger.info(f"🏁 Finalizing {month} completion (Retaining Google Photos cloud archive & ensuring local staging cleanup)...")

        # Prepare command with current_month replaced if available
        command = [arg.replace("{month}", month) if month else arg for arg in step.command]

        # Check if we are inside the nightly backup window (02:55 - 06:15)
        if is_in_backup_window():
            logger.info(f"⏸️ Current time ({datetime.now().strftime('%H:%M:%S')}) is inside nightly backup window (02:55 - 06:15). Pausing before next step '{step.label}'...")
            while is_in_backup_window():
                _sleep_interruptible(30)
            logger.info(f"🌅 Outside backup window ({datetime.now().strftime('%H:%M:%S')}). Resuming step '{step.label}'!")

        if not run_step(step, dry_run, month, command):
            logger.error(f"❌ Pipeline execution halted. Session ID: {session_id}")
            sys.exit(1)

        _check_stop_after_step(step.label)

def log_execution(conn, label, status, batch_month_id=None):
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO pipeline_executions (session_id, label, status, batch_month_id) VALUES (?, ?, ?, ?)
    """, (session_id, label, status, batch_month_id))
    conn.commit()

def run_step(step: PipelineStep, dry_run=False, month=None, command=None):
    logger.info(f"▶️ Starting: {step.label}")
    with executor_state.lock:
        executor_state.current_step_label = step.label
        executor_state.current_step_start_time = time.time()
        c_month = executor_state.current_month
        c_plan_id = executor_state.current_plan_id
        step_start = executor_state.current_step_start_time
        b_start = executor_state.batch_start_time
        ex_count = executor_state.executed_count
    try:
        report_status(c_month, c_plan_id, step.label, step_start, b_start, ex_count)
    except Exception:
        pass
    batch_month_id = None
    if month is not None:
        acquire_db_lock()
        conn = get_connection()
        cur_lookup = conn.cursor()
        cur_lookup.execute("SELECT id FROM month_batches WHERE month = ?", (month,))
        row = cur_lookup.fetchone()
        if row:
            batch_month_id = row[0]
        close_conn()
        release_db_lock()
        
    if dry_run:
        cmd_str = ' '.join(command if command else step.command)
        logger.info(f"[Dry Run] Would run: {cmd_str}")
        acquire_db_lock()
        conn = get_connection()
        log_execution(conn, step.label, "dry-run", batch_month_id)
        close_conn()
        release_db_lock()
        return True
        
    try:
        global _active_child_proc
        cmd_to_run = command if command else step.command
        proc = subprocess.Popen(cmd_to_run)
        with _active_child_lock:
            _active_child_proc = proc
        try:
            while proc.poll() is None:
                if _shutdown_event.is_set():
                    _terminate_active_child()
                    raise GracefulShutdownInterrupt(f"Gracefully interrupted step '{step.label}'")
                time.sleep(0.25)
            if _shutdown_event.is_set():
                raise GracefulShutdownInterrupt(f"Gracefully interrupted step '{step.label}'")
            if proc.returncode != 0:
                raise subprocess.CalledProcessError(proc.returncode, cmd_to_run)
        finally:
            with _active_child_lock:
                if _active_child_proc is proc:
                    _active_child_proc = None
        logger.info(f"✅ Completed: {step.label}")
        
        acquire_db_lock()
        conn = get_connection()
        cursor = conn.cursor()
        log_execution(conn, step.label, "success", batch_month_id)
        
        # Always update batch status centrally after a successful step with a valid code
        if step.code and month is not None:
            # For upload steps, the script itself determines the final status (399 or 400).
            # We read the actual status from the database instead of blindly setting it to step.code.
            if step.code in ['399', '400']:
                cursor.execute("SELECT status_code FROM month_batches WHERE month = ?", (month,))
                actual_status_row = cursor.fetchone()
                resolved_code = actual_status_row[0] if actual_status_row else step.code
            else:
                resolved_code = step.code

            next_code = get_next_code(cursor, resolved_code)

            if not next_code:
                # Look for any pipeline step that has current step as preceding_code (even if added later)
                cursor.execute("""
                    SELECT code FROM batch_status
                    WHERE preceding_code = ? AND transition_type = 'pipeline'
                    ORDER BY code ASC
                    LIMIT 1
                """, (resolved_code,))
                row = cursor.fetchone()
                if row:
                    next_code = row[0]

            if next_code:
                cursor.execute("SELECT transition_type FROM batch_status WHERE code = ?", (next_code,))
                row = cursor.fetchone()
                transition_type = row[0] if row else None

                # Update the batch to the resolved step's code regardless of the next transition type
                set_batch_status(cursor, month, resolved_code, session_id=session_id)
                logger.info(f"✅ Batch {month} status updated to {resolved_code}")

                # Log and update associated import records
                cursor.execute("""
                    SELECT DISTINCT a.import_id
                    FROM assets a
                    JOIN month_batches mb ON a.month = mb.month
                    WHERE mb.month = ?
                """, (month,))
                import_uuids = [row[0] for row in cursor.fetchall()]
                logger.info(f"🔎 Imports to update for month {month}: {import_uuids}")
                cursor.execute("""
                    UPDATE imports
                    SET execution_id = ?, status_code = ?
                    WHERE import_uuid IN (
                        SELECT DISTINCT a.import_id
                        FROM assets a
                        JOIN month_batches mb ON a.month = mb.month
                        WHERE mb.month = ?
                    )
                """, (session_id, resolved_code, month))
                logger.info(f"📌 Updated imports for month {month} with execution_id={session_id}, status_code={resolved_code}")
                
                if transition_type == 'manual':
                    logger.info(f"⏸️ Next transition from {resolved_code} is manual. Halting automated execution.")

                conn.commit()
            else:
                # Final step reached for this month, set batch status and update imports
                set_batch_status(cursor, month, resolved_code, session_id=session_id)
                # Log which import_uuids will be updated
                cursor.execute("""
                    SELECT DISTINCT a.import_id
                    FROM assets a
                    JOIN month_batches mb ON a.month = mb.month
                    WHERE mb.month = ?
                """, (month,))
                import_uuids = [row[0] for row in cursor.fetchall()]
                logger.info(f"🔎 Imports to update for month {month}: {import_uuids}")
                # Update imports table with execution_id and status_code
                cursor.execute("""
                    UPDATE imports
                    SET execution_id = ?, status_code = ?
                    WHERE import_uuid IN (
                        SELECT DISTINCT a.import_id
                        FROM assets a
                        JOIN month_batches mb ON a.month = mb.month
                        WHERE mb.month = ?
                    )
                """, (session_id, resolved_code, month))
                conn.commit()
                logger.info(f"🏁 Final step reached for month {month}; batch status set and imports updated with execution_id={session_id}, status_code={resolved_code}")
                
        close_conn()
        release_db_lock()
        return True
    except GracefulShutdownInterrupt:
        logger.info(f"🛑 Gracefully stopped during step '{step.label}' (batch status preserved for clean resume).")
        raise
    except subprocess.CalledProcessError as e:
        logger.error(f"❌ Failed: {step.label} with error: {e}")
        
        acquire_db_lock()
        conn = get_connection()
        cursor = conn.cursor()
        log_execution(conn, step.label, "failed", batch_month_id)
        if step.code is not None and month is not None:
            error_code = None
            cursor.execute("SELECT code FROM batch_status WHERE code = ?", (step.code + 'E',))
            row = cursor.fetchone()
            if row:
                error_code = row[0]
            if error_code:
                set_batch_status(cursor, month, error_code, session_id=session_id)
                conn.commit()
                logger.info(f"⚠️ Batch {month} moved to error state {error_code} due to failure in step {step.label}.")
        close_conn()
        release_db_lock()
        return False

def is_applescript_available():
    return platform.system() == "Darwin" and shutil.which("osascript") is not None

def get_batch_status_metadata(cursor, code):
    cursor.execute("""
        SELECT short_label, full_description, script_name
        FROM batch_status WHERE code = ?
    """, (code,))
    return cursor.fetchone()

def get_current_quarter_start(dt):
    minute = (dt.minute // 15) * 15
    return dt.replace(minute=minute, second=0, microsecond=0)

def get_pipeline_steps(script_dir, use_mock_data=False):
    """
    Fetches and constructs the pipeline steps from the batch_status table.
    If use_mock_data is True, returns a hardcoded list of steps for testing.
    """
    if use_mock_data:
        logger.info("Using mocked pipeline steps data.")
        
        return [
            PipelineStep("2.1 Verify Smart Album", "100", [sys.executable, os.path.join(script_dir, "verify_smart_album.py"), "{month}"]),
            PipelineStep("2.2 Export Assets", "200", [sys.executable, os.path.join(script_dir, "export_photos_applescript.py"), "{month}"]),
            PipelineStep("2.2.5 Remove duplicate assets based on extension and size", "210", [sys.executable, os.path.join(script_dir, "deduplicate_assets.py"), "{month}"]),
            PipelineStep("2.4 Upload to Google Account from Staging Folder", "399", [sys.executable, os.path.join(script_dir, "upload_to_google_photos.py"), "{month}"]),
            PipelineStep("3.2 Pull Google Photos Favorites and update asset flags", "550", [sys.executable, os.path.join(script_dir, "pull_google_favorites.py"), "{month}"]),
            PipelineStep("3.4 Rank Assets by Score", "600", [sys.executable, os.path.join(script_dir, "rank_assets_by_score.py"), "{month}"]),
        ]

    steps = []
    logger.info("Fetching pipeline steps from the database.")
    acquire_db_lock()
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("""
        SELECT pipeline_stage, full_description, code, script_name, transition_type
        FROM batch_status
        WHERE code GLOB '[0-9][0-9][0-9]'
          AND script_name NOT LIKE '%generate_month_batches.py%'
        ORDER BY code
    """)
    rows = cursor.fetchall()
    for pipeline_stage, full_description, code, script_name, transition_type in rows:
        if code == "399":
            label = f"{pipeline_stage} Upload to Google Account from Staging Folder"
        else:
            label = f"{pipeline_stage} {full_description}"
        cmd = []
        if script_name:
            script_path = os.path.join(script_dir, script_name.split()[0])
            cmd = [sys.executable, script_path]
            if "{month}" in script_name:
                cmd.append("{month}")
        steps.append(PipelineStep(label, code, cmd))
    close_conn()
    release_db_lock()
    return [step for step, (_, _, _, _, ttype) in zip(steps, rows) if ttype in ['pipeline', 'retryable']]


def main(args):
    signal.signal(signal.SIGTERM, _handle_shutdown_signal)
    signal.signal(signal.SIGINT, _handle_shutdown_signal)

    if args.cron and os.path.exists(PAUSED_FILE):
        logger.info("⏸️ Executor auto-cron is paused (db/executor.paused present). Skipping cron launch.")
        return

    acquire_lock(is_cron=args.cron)
    SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

    # Bootstrap: run initial steps before determining which batch to process
    bootstrap_steps = [
        #PipelineStep("0.0.5 Pipeline Status Overview", "", ["python3", os.path.join(SCRIPT_DIR, "pipeline_planner.py")]),
        #PipelineStep("0.1 Storage Status", "", ["python3", os.path.join(SCRIPT_DIR, "storage_status.py"), "--migrate"]),
        # PipelineStep("0.4 Sync Assets from Photos DB", "", ["python3", os.path.join(SCRIPT_DIR, "sync_photos_assets.py")]),
        # PipelineStep("1.1 Detect Gaps", "000", ["python3", os.path.join(SCRIPT_DIR, "generate_month_batches.py")]),
    ]

    try:
        steps = get_pipeline_steps(SCRIPT_DIR, use_mock_data=args.mock_steps)

        all_steps = bootstrap_steps.copy()
        all_steps.extend(steps)

        from_index, to_index = 0, len(all_steps)
        executed_count = 0
        processed_dry_run_ids = set()

        # Start background status heartbeat thread (reports every 60 seconds / 1 minute)
        status_thread = threading.Thread(target=status_reporter_worker, args=(60,), daemon=True)
        status_thread.start()

        while True:
            _check_stop_after_step("queue_loop")

            # Check if we are inside the nightly backup window (02:55 - 06:15)
            if is_in_backup_window():
                logger.info(f"⏸️ Current time ({datetime.now().strftime('%H:%M:%S')}) is inside nightly backup window (02:55 - 06:15). Pausing executor queue...")
                while is_in_backup_window():
                    _sleep_interruptible(30)
                logger.info(f"🌅 Outside backup window ({datetime.now().strftime('%H:%M:%S')}). Resuming execution queue!")

            # Check for active planned executions in queue
            acquire_db_lock()
            conn = get_connection()
            cursor = conn.cursor()
            cursor.execute("SELECT id, planned_month FROM planned_execution WHERE active = 1 ORDER BY id ASC")
            planned_rows = cursor.fetchall()
            close_conn()
            release_db_lock()

            if args.dry_run:
                planned_rows = [r for r in planned_rows if r[0] not in processed_dry_run_ids]

            if not planned_rows:
                if executed_count == 0:
                    if args.cron:
                        logger.info("No active planned execution found in queue. Exiting silently.")
                        return
                    else:
                        logger.error("🚫 No active planned execution found in queue. Please run pipeline_planner first.")
                        sys.exit(1)
                else:
                    logger.info(f"🎉 Completed all queued planned execution(s) (Total executed: {executed_count}).")
                    break

            total_pending = len(planned_rows)
            plan_id, month = planned_rows[0]
            executed_count += 1

            with executor_state.lock:
                executor_state.current_month = month
                executor_state.current_plan_id = plan_id
                executor_state.batch_start_time = time.time()
                executor_state.executed_count = executed_count

            logger.info(f"\n{'='*60}\n🚀 [Batch #{executed_count} | {total_pending} pending in queue] Starting execution for planned batch: {month} (Queue ID: {plan_id})\n{'='*60}")
            
            run_bootstrap_steps(bootstrap_steps, from_index, to_index, args.dry_run, None, month)
            run_regular_steps(bootstrap_steps, steps, from_index, to_index, args.dry_run, month)

            # Mark this specific planned execution as inactive upon successful completion
            if not args.dry_run:
                acquire_db_lock()
                conn = get_connection()
                cursor = conn.cursor()
                cursor.execute("UPDATE planned_execution SET active = 0 WHERE id = ?", (plan_id,))
                conn.commit()
                close_conn()
                release_db_lock()
                logger.info(f"✅ Planned execution for {month} (Queue ID: {plan_id}) completed and marked as inactive.")
            else:
                processed_dry_run_ids.add(plan_id)
                logger.info(f"[Dry Run] Simulated completion for planned batch {month} (Queue ID: {plan_id}).")

            with executor_state.lock:
                executor_state.current_month = None
                executor_state.current_step_label = None

            logger.info("🔍 Checking execution queue for remaining or newly scheduled batches...")
    except GracefulShutdownInterrupt as exc:
        logger.info(f"🛑 Pipeline executor stopped cleanly: {exc}")
    finally:
        with executor_state.lock:
            executor_state.running = False
        _terminate_active_child()
        try:
            release_db_lock()
        except Exception:
            pass
        release_lock()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Execute the media organizer pipeline.")
    parser.add_argument("--dry-run", action="store_true", help="Log actions without executing them.")
    parser.add_argument("--mock-steps", action="store_true", help="Use mocked pipeline steps instead of querying the database.")
    parser.add_argument("--cron", action="store_true", help="Run in cron mode (silent exit with 0 if no active plan).")
    args = parser.parse_args()

    main(args)
