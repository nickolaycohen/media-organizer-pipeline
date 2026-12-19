#!/usr/bin/env python3
"""
extract_faces.py

Local, resumable, stoppable Face Recognition Engine using InsightFace (buffalo_l:
SCRFD detection + ArcFace R50 512-dim embeddings) persisted directly into media_organizer.db.

Key features:
  - Scopes:
      * moments_qualified (default): active photos in any Moment, above threshold, Featured, or in Media Organizer
      * all: all active photos (ZKIND = 0)
      * moment: active photos in --moment-name
      * rematch: rebuilds people_prototypes & re-matches stored embeddings in pure numpy (<1s)
  - Multi-decade people_prototypes (2000s / 2010s / 2020s + 'all') seeded automatically
    from Apple Photos-confirmed asset_people labels and any manual_verified assignments.
  - Graceful SIGTERM / SIGINT handling: commits pending batch, writes status=STOPPED, clears PID.
  - Live telemetry JSON (logs/extract_faces_status.json) for Background Processes UI polling.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import signal
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import numpy as np

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.constants import (  # noqa: E402
    APPLE_PHOTOS_LIBRARY_PATH,
    APPLE_PHOTOS_ORIGINALS_PATH,
    MEDIA_ORGANIZER_DB_PATH,
)

try:
    import cv2
except ImportError:
    cv2 = None  # type: ignore

try:
    from PIL import Image
except ImportError:
    Image = None  # type: ignore

try:
    import pillow_heif

    pillow_heif.register_heif_opener()
except ImportError:
    pass

LOGS_DIR = os.path.join(REPO_ROOT, "logs")
PID_FILE = os.path.join(LOGS_DIR, "extract_faces.pid")
STATUS_FILE = os.path.join(LOGS_DIR, "extract_faces_status.json")
LOG_FILE = os.path.join(LOGS_DIR, "extract_faces.log")
APPLE_PHOTOS_DERIVATIVES_PATH = os.path.join(APPLE_PHOTOS_LIBRARY_PATH, "resources", "derivatives")

DEFAULT_MODEL = "buffalo_l"
DEFAULT_THRESHOLD = 0.42
DEFAULT_MARGIN = 0.05
MAX_IMAGE_SIDE = 1280
DERIVATIVE_SUFFIXES = ("_1_102_o.jpeg", "_1_105_c.jpeg", "_1_100_o.jpeg")

STOP_REQUESTED = False


def _utc_now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _log(msg: str) -> None:
    os.makedirs(LOGS_DIR, exist_ok=True)
    line = f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} [extract_faces] - {msg}"
    print(line, flush=True)
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def _write_status(data: dict) -> None:
    os.makedirs(LOGS_DIR, exist_ok=True)
    data["updated_at_utc"] = _utc_now_str()
    tmp_path = STATUS_FILE + ".tmp"
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
        os.replace(tmp_path, STATUS_FILE)
    except OSError:
        pass


def _handle_signal(signum, _frame) -> None:
    global STOP_REQUESTED
    STOP_REQUESTED = True
    _log(f"Received signal {signum} — finishing current photo and stopping cleanly...")


def ensure_face_tables(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS asset_faces (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            asset_id TEXT NOT NULL,
            face_idx INTEGER NOT NULL,
            bbox_json TEXT,
            det_score REAL DEFAULT 0.0,
            face_quality REAL DEFAULT 0.0,
            pose_yaw REAL DEFAULT 0.0,
            pose_pitch REAL DEFAULT 0.0,
            age_est INTEGER,
            gender TEXT,
            embedding BLOB,
            person_name TEXT,
            match_confidence REAL DEFAULT 0.0,
            source TEXT DEFAULT 'insightface',
            manual_verified INTEGER DEFAULT 0,
            created_at_utc TEXT DEFAULT (datetime('now')),
            UNIQUE(asset_id, face_idx)
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_asset_faces_asset_id ON asset_faces(asset_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_asset_faces_person ON asset_faces(LOWER(person_name))")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS asset_face_scan_status (
            asset_id TEXT PRIMARY KEY,
            face_count INTEGER DEFAULT 0,
            named_count INTEGER DEFAULT 0,
            model_name TEXT DEFAULT 'buffalo_l',
            status TEXT DEFAULT 'ok',
            scanned_at_utc TEXT DEFAULT (datetime('now'))
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_face_scan_status_status ON asset_face_scan_status(status)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS people_prototypes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            person_name TEXT NOT NULL,
            decade_bucket TEXT NOT NULL DEFAULT 'all',
            is_family INTEGER DEFAULT 0,
            embedding BLOB NOT NULL,
            sample_count INTEGER DEFAULT 1,
            updated_at_utc TEXT DEFAULT (datetime('now')),
            UNIQUE(person_name, decade_bucket)
        )
        """
    )
    conn.commit()


def _decade_bucket(date_utc: Optional[str]) -> str:
    s = (date_utc or "").strip()
    if len(s) >= 4 and s[:4].isdigit():
        yr = int(s[:4])
        dec = (yr // 10) * 10
        return f"{dec}s"
    return "unknown"


def _resolve_image_path(asset_id: str, zdir: str, zfilename: str) -> Optional[str]:
    zdir_clean = (zdir or "").strip()
    if zdir_clean and os.path.isdir(APPLE_PHOTOS_DERIVATIVES_PATH):
        for sfx in DERIVATIVE_SUFFIXES:
            cand = os.path.join(APPLE_PHOTOS_DERIVATIVES_PATH, zdir_clean, f"{asset_id}{sfx}")
            if os.path.exists(cand):
                return cand
        # Some Photos libraries store nested derivative directories
        sub_dir = os.path.join(APPLE_PHOTOS_DERIVATIVES_PATH, zdir_clean)
        if os.path.isdir(sub_dir):
            try:
                for fn in os.listdir(sub_dir):
                    if fn.startswith(asset_id) and fn.lower().endswith((".jpeg", ".jpg")):
                        return os.path.join(sub_dir, fn)
            except OSError:
                pass
    if zdir_clean and zfilename and os.path.isdir(APPLE_PHOTOS_ORIGINALS_PATH):
        orig = os.path.join(APPLE_PHOTOS_ORIGINALS_PATH, zdir_clean, zfilename)
        if os.path.exists(orig):
            return orig
    return None


def _load_image_bgr(path: str) -> Optional[np.ndarray]:
    if not path:
        return None
    img_bgr = None
    ext = os.path.splitext(path)[1].lower()
    if cv2 is not None and ext in (".jpg", ".jpeg", ".png", ".bmp", ".webp", ".tif", ".tiff"):
        try:
            img_bgr = cv2.imread(path, cv2.IMREAD_COLOR)
        except Exception:
            img_bgr = None
    if img_bgr is None and Image is not None:
        try:
            with Image.open(path) as im:
                im_rgb = im.convert("RGB")
                arr = np.asarray(im_rgb)
                img_bgr = arr[:, :, ::-1].copy()
        except Exception:
            return None
    if img_bgr is None or img_bgr.size == 0:
        return None
    h, w = img_bgr.shape[:2]
    max_side = max(h, w)
    if max_side > MAX_IMAGE_SIDE and cv2 is not None:
        scale = MAX_IMAGE_SIDE / float(max_side)
        new_w = max(1, int(round(w * scale)))
        new_h = max(1, int(round(h * scale)))
        img_bgr = cv2.resize(img_bgr, (new_w, new_h), interpolation=cv2.INTER_AREA)
    return img_bgr


def _init_insightface(model_name: str = DEFAULT_MODEL):
    from insightface.app import FaceAnalysis

    try:
        import onnxruntime as ort

        avail = set(ort.get_available_providers())
    except Exception:
        avail = {"CPUExecutionProvider"}
    providers = [p for p in ("CoreMLExecutionProvider", "CPUExecutionProvider") if p in avail] or ["CPUExecutionProvider"]
    try:
        app = FaceAnalysis(name=model_name, providers=providers)
        app.prepare(ctx_id=0, det_size=(640, 640))
        _log(f"Initialized InsightFace '{model_name}' with providers={providers}")
        return app
    except Exception as exc:
        _log(f"Provider init fallback to CPU ({exc})")
        app = FaceAnalysis(name=model_name, providers=["CPUExecutionProvider"])
        app.prepare(ctx_id=-1, det_size=(640, 640))
        return app


def _compute_face_quality(face, img_shape: tuple[int, ...]) -> tuple[float, float, float]:
    h, w = img_shape[:2]
    det_score = float(getattr(face, "det_score", 0.0) or 0.0)
    bbox = getattr(face, "bbox", None)
    area_ratio = 0.0
    if bbox is not None and len(bbox) == 4 and w > 0 and h > 0:
        fw = max(0.0, float(bbox[2] - bbox[0]))
        fh = max(0.0, float(bbox[3] - bbox[1]))
        area_ratio = (fw * fh) / float(w * h)
    # 5% of frame area gives full area credit
    area_score = min(1.0, math.sqrt(max(0.0, area_ratio) / 0.05))
    pose_yaw = 0.0
    pose_pitch = 0.0
    pose = getattr(face, "pose", None)
    if pose is not None and len(pose) >= 2:
        try:
            pose_pitch = float(pose[0])
            pose_yaw = float(pose[1])
        except Exception:
            pass
    yaw_pen = min(1.0, abs(pose_yaw) / 60.0)
    pitch_pen = min(1.0, abs(pose_pitch) / 45.0)
    frontal_score = max(0.0, 1.0 - 0.65 * yaw_pen - 0.35 * pitch_pen)
    qual = max(0.0, min(1.0, 0.50 * det_score + 0.25 * area_score + 0.25 * frontal_score))
    return round(qual, 4), round(pose_yaw, 2), round(pose_pitch, 2)


def _norm_emb(vec: np.ndarray) -> Optional[np.ndarray]:
    if vec is None:
        return None
    v = np.asarray(vec, dtype=np.float32).reshape(-1)
    if v.size == 0:
        return None
    n = float(np.linalg.norm(v))
    if n <= 1e-8 or not math.isfinite(n):
        return None
    return v / n


def _load_prototypes(conn: sqlite3.Connection) -> tuple[list[str], Optional[np.ndarray]]:
    """Return (person_names_parallel_list, L2-normalized matrix [P, 512])."""
    rows = conn.execute(
        "SELECT person_name, embedding FROM people_prototypes WHERE embedding IS NOT NULL AND TRIM(COALESCE(person_name, '')) != ''"
    ).fetchall()
    names: list[str] = []
    vecs: list[np.ndarray] = []
    for pname, blob in rows:
        if not pname or not blob:
            continue
        v = _norm_emb(np.frombuffer(blob, dtype=np.float32))
        if v is not None:
            names.append(str(pname).strip())
            vecs.append(v)
    if not vecs:
        return [], None
    # Verify uniform dim
    dim = vecs[0].shape[0]
    filtered = [(n, v) for n, v in zip(names, vecs) if v.shape[0] == dim]
    if not filtered:
        return [], None
    return [x[0] for x in filtered], np.vstack([x[1] for x in filtered])


def match_embedding(
    emb: np.ndarray,
    proto_names: list[str],
    proto_matrix: Optional[np.ndarray],
    threshold: float = DEFAULT_THRESHOLD,
    margin: float = DEFAULT_MARGIN,
) -> tuple[Optional[str], float]:
    if proto_matrix is None or not proto_names:
        return None, 0.0
    v = _norm_emb(emb)
    if v is None or v.shape[0] != proto_matrix.shape[1]:
        return None, 0.0
    sims = proto_matrix @ v
    best_by_person: dict[str, float] = {}
    for pname, sc in zip(proto_names, sims.tolist()):
        prev = best_by_person.get(pname)
        if prev is None or sc > prev:
            best_by_person[pname] = sc
    ranked = sorted(best_by_person.items(), key=lambda kv: kv[1], reverse=True)
    best_name, best_sim = ranked[0]
    if best_sim < threshold:
        return None, round(float(best_sim), 4)
    if len(ranked) >= 2 and (best_sim - ranked[1][1]) < margin:
        return None, round(float(best_sim), 4)
    return best_name, round(float(best_sim), 4)


def _get_hist_min(conn: sqlite3.Connection) -> float:
    try:
        row = conn.execute("SELECT MIN(threshold_score) FROM threshold_history WHERE threshold_score > 0").fetchone()
        if row and row[0]:
            return float(row[0])
    except sqlite3.Error:
        pass
    return 0.5315


def _extract_and_store_for_asset(
    conn: sqlite3.Connection,
    app,
    asset_id: str,
    zdir: str,
    zfilename: str,
    proto_names: list[str],
    proto_matrix: Optional[np.ndarray],
    threshold: float,
    margin: float,
    model_name: str = DEFAULT_MODEL,
) -> tuple[int, int, str]:
    img_path = _resolve_image_path(asset_id, zdir, zfilename)
    if not img_path:
        conn.execute(
            """
            INSERT OR REPLACE INTO asset_face_scan_status (asset_id, face_count, named_count, model_name, status, scanned_at_utc)
            VALUES (?, 0, 0, ?, 'missing_file', datetime('now'))
            """,
            (asset_id, model_name),
        )
        return 0, 0, "missing_file"

    img_bgr = _load_image_bgr(img_path)
    if img_bgr is None:
        conn.execute(
            """
            INSERT OR REPLACE INTO asset_face_scan_status (asset_id, face_count, named_count, model_name, status, scanned_at_utc)
            VALUES (?, 0, 0, ?, 'decode_error', datetime('now'))
            """,
            (asset_id, model_name),
        )
        return 0, 0, "decode_error"

    faces = app.get(img_bgr)
    # Preserve any manually verified names by face_idx
    manual_rows = {
        int(r[0]): (r[1], float(r[2] or 1.0))
        for r in conn.execute(
            "SELECT face_idx, person_name, match_confidence FROM asset_faces WHERE asset_id = ? AND manual_verified = 1",
            (asset_id,),
        ).fetchall()
    }
    conn.execute("DELETE FROM asset_faces WHERE asset_id = ? AND manual_verified = 0", (asset_id,))

    # Sort faces left-to-right for stable face_idx
    faces_sorted = sorted(faces, key=lambda f: float(f.bbox[0]) if getattr(f, "bbox", None) is not None else 0.0)
    h, w = img_bgr.shape[:2]
    named_count = 0
    stored_count = 0
    for idx, f in enumerate(faces_sorted):
        raw_emb = getattr(f, "normed_embedding", None)
        if raw_emb is None:
            raw_emb = getattr(f, "embedding", None)
        emb = _norm_emb(raw_emb)
        if emb is None:
            continue
        qual, yaw, pitch = _compute_face_quality(f, img_bgr.shape)
        det_score = round(float(getattr(f, "det_score", 0.0) or 0.0), 4)
        bbox = getattr(f, "bbox", None)
        if bbox is not None and len(bbox) == 4 and w > 0 and h > 0:
            bbox_norm = [
                round(max(0.0, float(bbox[0]) / w), 4),
                round(max(0.0, float(bbox[1]) / h), 4),
                round(min(1.0, float(bbox[2]) / w), 4),
                round(min(1.0, float(bbox[3]) / h), 4),
            ]
            bbox_json = json.dumps(bbox_norm)
        else:
            bbox_json = None
        age_raw = getattr(f, "age", None)
        age_est = int(round(float(age_raw))) if age_raw is not None else None
        gender_raw = getattr(f, "gender", None)
        gender = "M" if gender_raw == 1 else ("F" if gender_raw == 0 else None)

        if idx in manual_rows:
            person_name, conf = manual_rows[idx]
            manual_flag = 1
        else:
            person_name, conf = match_embedding(emb, proto_names, proto_matrix, threshold, margin)
            manual_flag = 0
        if person_name:
            named_count += 1

        conn.execute(
            """
            INSERT OR REPLACE INTO asset_faces (
                asset_id, face_idx, bbox_json, det_score, face_quality, pose_yaw, pose_pitch,
                age_est, gender, embedding, person_name, match_confidence, source, manual_verified, created_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'insightface', ?, datetime('now'))
            """,
            (
                asset_id,
                idx,
                bbox_json,
                det_score,
                qual,
                yaw,
                pitch,
                age_est,
                gender,
                emb.astype(np.float32).tobytes(),
                person_name,
                conf,
                manual_flag,
            ),
        )
        stored_count += 1

    conn.execute(
        """
        INSERT OR REPLACE INTO asset_face_scan_status (asset_id, face_count, named_count, model_name, status, scanned_at_utc)
        VALUES (?, ?, ?, ?, 'ok', datetime('now'))
        """,
        (asset_id, stored_count, named_count, model_name),
    )
    return stored_count, named_count, "ok"


def rebuild_people_prototypes_from_db(conn: sqlite3.Connection) -> int:
    """Rebuild multi-decade centroids in people_prototypes purely from stored embeddings."""
    buckets: dict[tuple[str, str], list[np.ndarray]] = {}

    # 1) All manually verified InsightFace assignments
    for pname, blob, dt_utc in conn.execute(
        """
        SELECT af.person_name, af.embedding, COALESCE(a.date_created_utc, '')
        FROM asset_faces af
        LEFT JOIN assets a ON a.asset_id = af.asset_id
        WHERE af.manual_verified = 1
          AND af.embedding IS NOT NULL
          AND TRIM(COALESCE(af.person_name, '')) != ''
        """
    ).fetchall():
        v = _norm_emb(np.frombuffer(blob, dtype=np.float32))
        if v is None:
            continue
        p_clean = re.sub(r"\s+", " ", str(pname).strip())
        dec = _decade_bucket(dt_utc)
        buckets.setdefault((p_clean, dec), []).append(v)
        buckets.setdefault((p_clean, "all"), []).append(v)

    # 2) Single-face photos confirmed by Apple Photos in asset_people (high-confidence clean seeds)
    for pname, blob, dt_utc in conn.execute(
        """
        SELECT ap.person_name, af.embedding, COALESCE(a.date_created_utc, '')
        FROM asset_people ap
        JOIN asset_faces af ON af.asset_id = ap.asset_id
        JOIN asset_face_scan_status ss ON ss.asset_id = ap.asset_id AND ss.face_count = 1
        LEFT JOIN assets a ON a.asset_id = ap.asset_id
        WHERE af.embedding IS NOT NULL
          AND TRIM(COALESCE(ap.person_name, '')) != ''
          AND (
              SELECT COUNT(*) FROM asset_people ap2
              WHERE ap2.asset_id = ap.asset_id AND TRIM(COALESCE(ap2.person_name, '')) != ''
          ) = 1
        """
    ).fetchall():
        v = _norm_emb(np.frombuffer(blob, dtype=np.float32))
        if v is None:
            continue
        p_clean = re.sub(r"\s+", " ", str(pname).strip())
        dec = _decade_bucket(dt_utc)
        buckets.setdefault((p_clean, dec), []).append(v)
        buckets.setdefault((p_clean, "all"), []).append(v)

    conn.execute("DELETE FROM people_prototypes")
    count = 0
    for (p_clean, dec), vecs in buckets.items():
        if not vecs:
            continue
        dim = vecs[0].shape[0]
        aligned = [v for v in vecs if v.shape[0] == dim]
        if not aligned:
            continue
        centroid = _norm_emb(np.mean(np.vstack(aligned), axis=0))
        if centroid is None:
            continue
        conn.execute(
            """
            INSERT OR REPLACE INTO people_prototypes (person_name, decade_bucket, is_family, embedding, sample_count, updated_at_utc)
            VALUES (?, ?, 0, ?, ?, datetime('now'))
            """,
            (p_clean, dec, centroid.astype(np.float32).tobytes(), len(aligned)),
        )
        count += 1
    conn.commit()
    return count


def seed_prototypes_from_asset_people(conn: sqlite3.Connection, app, max_per_person: int = 20) -> int:
    """Scan up to N clean single-person photos per person from asset_people to seed InsightFace prototypes."""
    people_rows = conn.execute(
        """
        SELECT DISTINCT TRIM(person_name)
        FROM asset_people
        WHERE TRIM(COALESCE(person_name, '')) != ''
        ORDER BY LOWER(TRIM(person_name))
        """
    ).fetchall()
    if not people_rows:
        return 0

    existing_proto_people = {
        r[0].lower()
        for r in conn.execute("SELECT DISTINCT person_name FROM people_prototypes").fetchall()
        if r[0]
    }
    seeded_assets = 0
    for (pname,) in people_rows:
        if STOP_REQUESTED:
            break
        if pname.lower() in existing_proto_people:
            continue
        cand_rows = conn.execute(
            """
            SELECT ap.asset_id, COALESCE(za.ZDIRECTORY, ''), COALESCE(za.ZFILENAME, '')
            FROM asset_people ap
            JOIN ZASSET za ON za.ZUUID = ap.asset_id
            LEFT JOIN assets a ON a.asset_id = ap.asset_id
            WHERE TRIM(LOWER(ap.person_name)) = TRIM(LOWER(?))
              AND COALESCE(za.ZTRASHEDSTATE, 0) = 0
              AND COALESCE(za.ZKIND, 0) = 0
              AND COALESCE(a.removed_from_source, 0) = 0
              AND (
                  SELECT COUNT(*) FROM asset_people ap2
                  WHERE ap2.asset_id = ap.asset_id AND TRIM(COALESCE(ap2.person_name, '')) != ''
              ) = 1
            ORDER BY COALESCE(a.aesthetic_score, 0) DESC
            LIMIT ?
            """,
            (pname, max_per_person * 2),
        ).fetchall()
        got = 0
        for aid, zdir, zfn in cand_rows:
            if STOP_REQUESTED or got >= max_per_person:
                break
            already = conn.execute(
                "SELECT face_count FROM asset_face_scan_status WHERE asset_id = ?", (aid,)
            ).fetchone()
            if already is None:
                fc, _, st = _extract_and_store_for_asset(conn, app, aid, zdir, zfn, [], None, DEFAULT_THRESHOLD, DEFAULT_MARGIN)
                if st == "ok" and fc == 1:
                    conn.execute(
                        "UPDATE asset_faces SET person_name = ?, match_confidence = 1.0, manual_verified = 1, source = 'apple_seed' WHERE asset_id = ? AND face_idx = 0",
                        (pname, aid),
                    )
                    got += 1
                    seeded_assets += 1
                if seeded_assets % 10 == 0:
                    conn.commit()
            elif int(already[0] or 0) == 1:
                conn.execute(
                    "UPDATE asset_faces SET person_name = ?, match_confidence = 1.0, manual_verified = 1, source = 'apple_seed' WHERE asset_id = ? AND face_idx = 0 AND manual_verified = 0",
                    (pname, aid),
                )
                got += 1
        _log(f"Seeded person '{pname}' with {got} clean single-face sample(s)")
    conn.commit()
    return rebuild_people_prototypes_from_db(conn)


def rematch_unverified_faces(
    conn: sqlite3.Connection,
    threshold: float = DEFAULT_THRESHOLD,
    margin: float = DEFAULT_MARGIN,
) -> tuple[int, int]:
    """Vectorized cosine re-match of all unverified stored embeddings against people_prototypes."""
    proto_names, proto_matrix = _load_prototypes(conn)
    if proto_matrix is None or not proto_names:
        return 0, 0
    rows = conn.execute(
        "SELECT id, asset_id, embedding, person_name FROM asset_faces WHERE manual_verified = 0 AND embedding IS NOT NULL"
    ).fetchall()
    if not rows:
        return 0, 0
    updates: list[tuple[Optional[str], float, int]] = []
    touched_assets: set[str] = set()
    newly_matched = 0
    for fid, aid, blob, old_name in rows:
        v = _norm_emb(np.frombuffer(blob, dtype=np.float32))
        if v is None:
            continue
        new_name, conf = match_embedding(v, proto_names, proto_matrix, threshold, margin)
        if new_name != old_name:
            updates.append((new_name, conf, int(fid)))
            touched_assets.add(str(aid))
            if new_name and not old_name:
                newly_matched += 1
    if updates:
        conn.executemany(
            "UPDATE asset_faces SET person_name = ?, match_confidence = ? WHERE id = ?",
            updates,
        )
        for aid in touched_assets:
            nc = conn.execute(
                "SELECT COUNT(*) FROM asset_faces WHERE asset_id = ? AND TRIM(COALESCE(person_name, '')) != ''",
                (aid,),
            ).fetchone()[0]
            conn.execute("UPDATE asset_face_scan_status SET named_count = ? WHERE asset_id = ?", (int(nc), aid))
        conn.commit()
    return len(updates), newly_matched


def _query_target_assets(
    conn: sqlite3.Connection,
    scope: str,
    moment_name: Optional[str],
    force: bool,
    limit: Optional[int],
) -> tuple[list[tuple[str, str, str, str]], int]:
    """Return (pending_rows [(asset_id, zdir, zfilename, orig_filename)], already_scanned_count)."""
    hist_min = _get_hist_min(conn)
    if scope == "moment":
        if not moment_name:
            raise ValueError("--moment-name is required for --scope moment")
        base_sql = """
            SELECT a.asset_id, COALESCE(za.ZDIRECTORY, ''), COALESCE(za.ZFILENAME, ''), COALESCE(a.original_filename, '')
            FROM assets a
            JOIN ZASSET za ON za.ZUUID = a.asset_id
            WHERE COALESCE(a.removed_from_source, 0) = 0
              AND COALESCE(za.ZTRASHEDSTATE, 0) = 0
              AND COALESCE(za.ZKIND, 0) = 0
              AND TRIM(LOWER(COALESCE(a.MomentsAlbumName, ''))) = TRIM(LOWER(?))
            ORDER BY a.date_created_utc ASC
        """
        all_rows = conn.execute(base_sql, (moment_name.strip(),)).fetchall()
    elif scope == "all":
        all_rows = conn.execute(
            """
            SELECT a.asset_id, COALESCE(za.ZDIRECTORY, ''), COALESCE(za.ZFILENAME, ''), COALESCE(a.original_filename, '')
            FROM assets a
            JOIN ZASSET za ON za.ZUUID = a.asset_id
            WHERE COALESCE(a.removed_from_source, 0) = 0
              AND COALESCE(za.ZTRASHEDSTATE, 0) = 0
              AND COALESCE(za.ZKIND, 0) = 0
            ORDER BY COALESCE(a.aesthetic_score, 0) DESC
            """
        ).fetchall()
    else:
        # moments_qualified
        all_rows = conn.execute(
            """
            SELECT a.asset_id, COALESCE(za.ZDIRECTORY, ''), COALESCE(za.ZFILENAME, ''), COALESCE(a.original_filename, '')
            FROM assets a
            JOIN ZASSET za ON za.ZUUID = a.asset_id
            WHERE COALESCE(a.removed_from_source, 0) = 0
              AND COALESCE(za.ZTRASHEDSTATE, 0) = 0
              AND COALESCE(za.ZKIND, 0) = 0
              AND (
                  TRIM(COALESCE(a.MomentsAlbumName, '')) != ''
                  OR COALESCE(a.mobile_apple_photos_featured_photos, 0) = 1
                  OR COALESCE(a.apple_photos_monthly_selection, 0) = 1
                  OR (
                      (COALESCE(a.aesthetic_score, 0) * 0.875)
                      + (COALESCE(a.google_favorite, 0) * 0.125)
                      + (COALESCE(a.apple_photos_monthly_selection, 0) * 0.15)
                      + (COALESCE(a.mobile_apple_photos_featured_photos, 0) * 0.15)
                  ) > ?
                  OR EXISTS (SELECT 1 FROM media_organizer_album_assets moaa WHERE moaa.asset_id = a.asset_id)
              )
            ORDER BY COALESCE(a.aesthetic_score, 0) DESC
            """,
            (hist_min,),
        ).fetchall()

    scanned_set = {
        r[0]
        for r in conn.execute("SELECT asset_id FROM asset_face_scan_status").fetchall()
        if r[0]
    }
    already_scanned = sum(1 for r in all_rows if r[0] in scanned_set)
    pending = all_rows if force else [r for r in all_rows if r[0] not in scanned_set]
    if limit is not None and limit > 0:
        pending = pending[:limit]
    return pending, already_scanned


def main() -> int:
    parser = argparse.ArgumentParser(description="Local InsightFace Recognition Engine for media_organizer.db")
    parser.add_argument("--scope", choices=("moments_qualified", "all", "moment", "rematch"), default="moments_qualified")
    parser.add_argument("--moment-name", default=None)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD)
    parser.add_argument("--margin", type=float, default=DEFAULT_MARGIN)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--seed-only", action="store_true")
    parser.add_argument("--db-path", default=MEDIA_ORGANIZER_DB_PATH)
    args = parser.parse_args()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    os.makedirs(LOGS_DIR, exist_ok=True)
    with open(PID_FILE, "w", encoding="utf-8") as f:
        f.write(str(os.getpid()))

    started_utc = _utc_now_str()
    status: dict = {
        "status": "RUNNING",
        "pid": os.getpid(),
        "scope": args.scope,
        "moment_name": args.moment_name,
        "started_at_utc": started_utc,
        "total_target": 0,
        "already_scanned": 0,
        "processed_this_run": 0,
        "faces_detected": 0,
        "named_matches": 0,
        "rate_ips": 0.0,
        "eta_seconds": None,
        "current_filename": "",
        "prototypes_count": 0,
        "last_message": "Starting...",
    }
    _write_status(status)

    conn = sqlite3.connect(args.db_path, timeout=30)
    conn.execute("PRAGMA busy_timeout = 30000")
    try:
        conn.execute("PRAGMA journal_mode = WAL")
    except sqlite3.Error:
        pass
    ensure_face_tables(conn)

    try:
        if args.scope == "rematch":
            status["last_message"] = "Rebuilding people prototypes from stored embeddings..."
            _write_status(status)
            proto_cnt = rebuild_people_prototypes_from_db(conn)
            updated_cnt, newly_matched = rematch_unverified_faces(conn, args.threshold, args.margin)
            status["status"] = "COMPLETED"
            status["prototypes_count"] = proto_cnt
            status["named_matches"] = newly_matched
            status["last_message"] = f"Rematch complete: {proto_cnt} prototypes, {updated_cnt} updated ({newly_matched} newly named)."
            _log(status["last_message"])
            _write_status(status)
            return 0

        app = _init_insightface(DEFAULT_MODEL)

        status["last_message"] = "Seeding multi-decade prototypes from Apple Photos asset_people..."
        _write_status(status)
        proto_cnt = seed_prototypes_from_asset_people(conn, app, max_per_person=20)
        status["prototypes_count"] = proto_cnt
        if args.seed_only or STOP_REQUESTED:
            status["status"] = "STOPPED" if STOP_REQUESTED else "COMPLETED"
            status["last_message"] = f"Seed complete: {proto_cnt} prototypes."
            _log(status["last_message"])
            _write_status(status)
            return 0

        proto_names, proto_matrix = _load_prototypes(conn)
        pending, already_scanned = _query_target_assets(conn, args.scope, args.moment_name, args.force, args.limit)
        total_target = already_scanned + len(pending) if not args.limit else len(pending)
        if args.limit:
            already_scanned = 0
        status["total_target"] = total_target
        status["already_scanned"] = already_scanned
        status["last_message"] = f"Processing {len(pending):,} photo(s) ({already_scanned:,} already scanned)..."
        _log(f"Starting scope={args.scope} pending={len(pending)} already_scanned={already_scanned} prototypes={proto_cnt}")
        _write_status(status)

        t_start = time.perf_counter()
        last_flush = t_start
        processed = 0
        faces_tot = 0
        named_tot = 0

        for aid, zdir, zfn, orig_fn in pending:
            if STOP_REQUESTED:
                break
            fc, nc, st = _extract_and_store_for_asset(
                conn, app, aid, zdir, zfn, proto_names, proto_matrix, args.threshold, args.margin, DEFAULT_MODEL
            )
            processed += 1
            faces_tot += fc
            named_tot += nc
            now = time.perf_counter()
            if processed % 10 == 0 or (now - last_flush) >= 2.0:
                conn.commit()
                elapsed = max(0.001, now - t_start)
                rate = processed / elapsed
                remaining = max(0, len(pending) - processed)
                status["processed_this_run"] = processed
                status["faces_detected"] = faces_tot
                status["named_matches"] = named_tot
                status["rate_ips"] = round(rate, 2)
                status["eta_seconds"] = int(round(remaining / rate)) if rate > 0 else None
                status["current_filename"] = orig_fn or zfn or aid
                status["last_message"] = f"Scanned {processed:,}/{len(pending):,} ({rate:.1f} img/s) · {faces_tot:,} faces · {named_tot:,} named"
                _write_status(status)
                last_flush = now

        conn.commit()
        elapsed = max(0.001, time.perf_counter() - t_start)
        rate = processed / elapsed
        status["processed_this_run"] = processed
        status["faces_detected"] = faces_tot
        status["named_matches"] = named_tot
        status["rate_ips"] = round(rate, 2)
        status["eta_seconds"] = 0 if not STOP_REQUESTED else status.get("eta_seconds")
        status["status"] = "STOPPED" if STOP_REQUESTED else "COMPLETED"
        status["last_message"] = (
            f"{'Stopped' if STOP_REQUESTED else 'Completed'}: {processed:,} photo(s) in {elapsed:.1f}s "
            f"({rate:.1f} img/s) · {faces_tot:,} faces · {named_tot:,} named"
        )
        _log(status["last_message"])
        _write_status(status)
        return 0
    except Exception as exc:
        status["status"] = "ERROR"
        status["last_message"] = f"Error: {exc}"
        _log(f"ERROR: {exc}")
        _write_status(status)
        return 1
    finally:
        try:
            conn.close()
        except Exception:
            pass
        try:
            if os.path.exists(PID_FILE) and open(PID_FILE, encoding="utf-8").read().strip() == str(os.getpid()):
                os.remove(PID_FILE)
        except OSError:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
