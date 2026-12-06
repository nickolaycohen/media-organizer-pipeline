import os
import sys
import json
import socket
import errno
import fcntl
import subprocess
import time
import signal
from contextlib import contextmanager
from datetime import datetime, timezone

# Setup script path imports
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from utils.logger import setup_logger
from scripts.constants import APPLE_PHOTOS_DB_LOCK_PATH, APPLE_PHOTOS_DB_PATH, BG_SERVICE_LOG_PATH, BG_SERVICE_PID_PATH

EXECUTOR_LOCK_FILE = os.path.abspath(os.path.join(os.path.dirname(__file__), "../db/executor.lock"))
BACKUP_LOCK_FILE = os.path.abspath(os.path.join(os.path.dirname(__file__), "../db/backup.lock"))

# Set up dedicated logger for the service
logger = setup_logger(BG_SERVICE_LOG_PATH, "bg_copy_db_service")

def check_and_write_service_pid():
    if os.path.exists(BG_SERVICE_PID_PATH):
        try:
            with open(BG_SERVICE_PID_PATH, "r") as f:
                pid = int(f.read().strip())
            if is_pid_alive(pid) and pid != os.getpid():
                logger.info(f"ℹ️ Background service is already running (PID: {pid}). Exiting.")
                sys.exit(0)
        except (ValueError, OSError):
            pass
            
    # Write current pid
    try:
        with open(BG_SERVICE_PID_PATH, "w") as f:
            f.write(str(os.getpid()))
        import atexit
        atexit.register(cleanup_service_pid)
        logger.info(f"📝 Wrote service PID file: {BG_SERVICE_PID_PATH} (PID: {os.getpid()})")
    except Exception as e:
        logger.error(f"Error writing service PID file: {e}")

def cleanup_service_pid():
    try:
        if os.path.exists(BG_SERVICE_PID_PATH):
            with open(BG_SERVICE_PID_PATH, "r") as f:
                pid = int(f.read().strip())
            if pid == os.getpid():
                os.remove(BG_SERVICE_PID_PATH)
                logger.info("🗑️ Removed service PID file.")
    except Exception as e:
        logger.warning(f"Error cleaning up service PID file: {e}")

def get_current_utc_str():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

def is_pid_alive(pid):
    if pid is None:
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError as err:
        if err.errno == errno.ESRCH:
            return False
        # EPERM (Permission denied) means the process is alive but belongs to someone else
        return True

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


def _is_executor_or_backup_busy():
    if os.path.exists(BACKUP_LOCK_FILE):
        return True, "backup.lock"
    if os.path.exists(EXECUTOR_LOCK_FILE):
        try:
            with open(EXECUTOR_LOCK_FILE, "r") as f:
                raw = f.read().strip()
            exec_pid = int(raw.splitlines()[0]) if raw else None
            if exec_pid and is_pid_alive(exec_pid):
                return True, f"executor.lock (PID: {exec_pid})"
        except Exception:
            pass
    return False, None


def read_lock_file():
    if not os.path.exists(APPLE_PHOTOS_DB_LOCK_PATH):
        return None
    try:
        with open(APPLE_PHOTOS_DB_LOCK_PATH, "r") as f:
            return json.load(f)
    except Exception as e:
        logger.warning(f"Error reading lock file: {e}")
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
        logger.warning(f"Error writing lock file: {e}")

def is_refresh_needed(last_refresh_str):
    if not os.path.exists(APPLE_PHOTOS_DB_PATH):
        return False, "Source DB path not found (is the drive unmounted?)"
        
    src_mod_time = os.path.getmtime(APPLE_PHOTOS_DB_PATH)
    src_wal_path = APPLE_PHOTOS_DB_PATH + "-wal"
    if os.path.exists(src_wal_path):
        src_mod_time = max(src_mod_time, os.path.getmtime(src_wal_path))
        
    if not last_refresh_str or last_refresh_str == "—":
        return True, "No prior successful refresh recorded."
        
    try:
        last_refresh_dt = datetime.strptime(last_refresh_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        last_refresh_ts = last_refresh_dt.timestamp()
        
        # 2.0-second tolerance threshold for filesystem comparison precision
        if src_mod_time > (last_refresh_ts + 2.0):
            src_utc_str = datetime.fromtimestamp(src_mod_time, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            return True, f"Source DB modified time ({src_utc_str} UTC) is newer than last refresh ({last_refresh_str} UTC)."
        else:
            return False, "Database copy is up to date."
    except Exception as e:
        return True, f"Failed to parse last refresh time: {e}"

def main():
    logger.info("🔄 Background database copy & sync service started.")
    
    # Register SIGTERM handler to exit cleanly
    def handle_sigterm(signum, frame):
        logger.info("🛑 Background service received SIGTERM.")
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, handle_sigterm)
    
    # Check if another service instance is already running
    check_and_write_service_pid()

    loop_interval = 60 # Check every 60 seconds
    active_child_proc = None

    def _terminate_active_child():
        nonlocal active_child_proc
        if active_child_proc is not None and active_child_proc.poll() is None:
            logger.info(f"🛑 Terminating active BG child process (PID: {active_child_proc.pid})...")
            try:
                active_child_proc.terminate()
                active_child_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                logger.warning(f"⚠️ Child PID {active_child_proc.pid} did not exit on SIGTERM; sending SIGKILL.")
                active_child_proc.kill()
                active_child_proc.wait(timeout=3)
            except Exception as child_err:
                logger.warning(f"⚠️ Error terminating child process: {child_err}")
        active_child_proc = None

    try:
        while True:
            # 1. Read lock file to get latest state
            lock = read_lock_file()
            last_refresh_timestamp = "—"
            if lock:
                last_refresh_timestamp = lock.get("latest_successful_refresh_utc", "—")

            # 2. Check if a refresh is needed
            needed, reason = is_refresh_needed(last_refresh_timestamp)

            if needed:
                # 3-4. Atomically check lock / executor / backup and acquire lock
                current_pid = os.getpid()
                start_time_str = get_current_utc_str()
                acquired = False
                delay_msg = None

                with _flock_lock_file():
                    lock = read_lock_file()
                    if lock:
                        last_refresh_timestamp = lock.get("latest_successful_refresh_utc", "—")
                        status = lock.get("status")
                        lock_pid = lock.get("pid")
                    else:
                        status = "available"
                        lock_pid = None

                    busy_exec, busy_reason = _is_executor_or_backup_busy()
                    if busy_exec:
                        delay_msg = f"ℹ️ {busy_reason} is active. Delaying database refresh..."
                    elif status in ["planner_active", "executor_active", "refreshing"] and lock_pid != current_pid:
                        if is_pid_alive(lock_pid):
                            friendly_name = (
                                "Planner" if status == "planner_active"
                                else ("Executor" if status == "executor_active" else "Other BG Refresh")
                            )
                            delay_msg = f"ℹ️ {friendly_name} is currently active (PID: {lock_pid}). Delaying database refresh..."
                        else:
                            logger.warning(f"⚠️ Found stale {status} lock from dead PID {lock_pid}. Overriding lock.")
                            acquired = True
                    else:
                        acquired = True

                    if acquired:
                        logger.info(f"🔐 Refresh needed: {reason}")
                        logger.info("🔐 Acquiring lock...")
                        write_lock_file(
                            status="refreshing",
                            pid=current_pid,
                            started_at_utc=start_time_str,
                            latest_successful_refresh_utc=last_refresh_timestamp,
                            operation="BG Sync: initializing"
                        )

                if not acquired:
                    if delay_msg:
                        logger.info(delay_msg)
                    time.sleep(loop_interval)
                    continue

                # 5. Execute processing sequence
                script_dir = os.path.dirname(os.path.abspath(__file__))
                steps = [
                    ("0.1 Storage Manager Migrations", ["storage_manager_main.py", "--migrate"]),
                    ("0.2 Sync Raw Assets", ["sync_photos_raw.py", "--force"]),
                    ("0.3 Sync Derived Metadata", ["sync_photos_derived.py", "--force"]),
                    ("0.4 Generate Month Batches", ["generate_month_batches.py"]),
                    ("0.5 Harvest Organizer AI (People & Featured)", ["harvest_organizer_ai.py"])
                ]

                success = True
                sync_start_time = time.time()
                for step_name, args in steps:
                    script_path = os.path.join(script_dir, args[0])
                    with _flock_lock_file():
                        write_lock_file(
                            status="refreshing",
                            pid=current_pid,
                            started_at_utc=start_time_str,
                            latest_successful_refresh_utc=last_refresh_timestamp,
                            operation=f"BG Sync: {step_name}"
                        )
                    logger.info(f"🚀 Running step: {step_name}")

                    try:
                        active_child_proc = subprocess.Popen(
                            [sys.executable, script_path] + args[1:],
                            stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT,
                            text=True,
                            bufsize=1
                        )

                        for line in active_child_proc.stdout:
                            logger.info(line.rstrip('\r\n'))

                        active_child_proc.wait()
                        rc = active_child_proc.returncode
                        active_child_proc = None

                        if rc != 0:
                            logger.error(f"❌ Step failed: {step_name} (Exit code {rc})")
                            success = False
                            break
                        logger.info(f"✅ Step completed successfully: {step_name}")
                    except KeyboardInterrupt:
                        _terminate_active_child()
                        raise
                    except Exception as step_err:
                        _terminate_active_child()
                        logger.error(f"❌ Execution exception in step {step_name}: {step_err}")
                        success = False
                        break

                # 6. Release Lock
                logger.info("🔓 Releasing lock...")
                if success:
                    last_refresh_timestamp = get_current_utc_str()
                    elapsed = time.time() - sync_start_time
                    logger.info(f"🎉 Database refresh and metadata sync completed successfully in {elapsed:.2f} seconds.")
                else:
                    logger.error("⚠️ Database copy and sync pipeline failed.")

                with _flock_lock_file():
                    write_lock_file(
                        status="available",
                        pid=None,
                        latest_successful_refresh_utc=last_refresh_timestamp
                    )
            else:
                logger.info(f"💤 Database copy is up to date (Last sync: {last_refresh_timestamp}). Sleeping {loop_interval}s...")

            time.sleep(loop_interval)

    except KeyboardInterrupt:
        logger.info("🛑 Background service stopped.")
        _terminate_active_child()
        # Ensure we release lock if we hold it
        with _flock_lock_file():
            lock = read_lock_file()
            if lock and lock.get("pid") == os.getpid() and lock.get("status") == "refreshing":
                logger.info("🔓 Releasing lock before exit...")
                write_lock_file(
                    status="available",
                    pid=None,
                    latest_successful_refresh_utc=lock.get("latest_successful_refresh_utc", "—")
                )
        return 0

if __name__ == "__main__":
    sys.exit(main())
