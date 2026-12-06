import os
import sys
import sqlite3
import logging

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from utils.logger import setup_logger, close_logger
from scripts.constants import LOG_PATH
from db.connections import get_connection, commit, close as close_conn

MODULE_TAG = "harvest_organizer_ai"

ORGANIZER_PHOTOS_LIBRARY_CANDIDATES = [
    os.path.expanduser("~/Pictures/Media Organizer.photoslibrary"),
    os.path.expanduser("~/Pictures/MediaOrganizer.photoslibrary"),
]


def resolve_organizer_db_path():
    for cand in ORGANIZER_PHOTOS_LIBRARY_CANDIDATES:
        dbp = os.path.join(cand, "database", "Photos.sqlite")
        if os.path.exists(dbp):
            return dbp
    return None


def ensure_ai_harvest_schema(cur):
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS asset_people (
            asset_id TEXT NOT NULL,
            person_name TEXT NOT NULL,
            source TEXT DEFAULT 'media_organizer',
            harvested_at_utc TEXT DEFAULT (datetime('now')),
            PRIMARY KEY (asset_id, person_name)
        )
        """
    )
    cur.execute("CREATE INDEX IF NOT EXISTS idx_asset_people_person ON asset_people(person_name)")

    cur.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='organizer_asset_map' LIMIT 1")
    if cur.fetchone():
        oam_cols = {r[1] for r in cur.execute("PRAGMA table_info(organizer_asset_map)").fetchall()}
        for col_def in [
            ("ai_harvested_at_utc", "TEXT"),
            ("recognized_people", "TEXT"),
            ("is_people_recognized", "INTEGER DEFAULT 0"),
            ("is_featured_in_organizer", "INTEGER DEFAULT 0"),
        ]:
            if col_def[0] not in oam_cols:
                cur.execute(f"ALTER TABLE organizer_asset_map ADD COLUMN {col_def[0]} {col_def[1]}")

    a_cols = {r[1] for r in cur.execute("PRAGMA table_info(assets)").fetchall()}
    for col_def in [
        ("recognized_people", "TEXT"),
        ("organizer_featured", "INTEGER DEFAULT 0"),
    ]:
        if col_def[0] not in a_cols:
            cur.execute(f"ALTER TABLE assets ADD COLUMN {col_def[0]} {col_def[1]}")


def harvest_from_organizer_sqlite(cur, org_db_path, logger=None):
    ensure_ai_harvest_schema(cur)
    cur.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='organizer_asset_map' LIMIT 1")
    if not cur.fetchone():
        return {"ok": True, "people_assets": 0, "people_links": 0, "featured_assets": 0}

    c_org = sqlite3.connect(f"file:{org_db_path}?mode=ro", uri=True, timeout=10)
    try:
        people_by_uuid = {}
        try:
            for zuuid, pname in c_org.execute(
                """
                SELECT DISTINCT
                    z.ZUUID,
                    COALESCE(NULLIF(TRIM(p.ZDISPLAYNAME), ''), TRIM(p.ZFULLNAME)) AS person_name
                FROM ZDETECTEDFACE df
                JOIN ZPERSON p ON p.Z_PK = df.ZPERSONFORFACE
                JOIN ZASSET z ON z.Z_PK = df.ZASSETFORFACE
                WHERE COALESCE(z.ZTRASHEDSTATE, 0) = 0
                  AND COALESCE(df.ZHIDDEN, 0) = 0
                  AND z.ZUUID IS NOT NULL
                  AND COALESCE(NULLIF(TRIM(p.ZDISPLAYNAME), ''), TRIM(p.ZFULLNAME), '') != ''
                """
            ).fetchall():
                cu = str(zuuid or "").strip().split("/")[0]
                pn = str(pname or "").strip()
                if cu and pn:
                    people_by_uuid.setdefault(cu, set()).add(pn)
        except sqlite3.OperationalError as e:
            if logger:
                logger.warning(f"Could not query ZDETECTEDFACE/ZPERSON: {e}")

        featured_uuids = set()
        try:
            ja_cols = [r[1] for r in c_org.execute("PRAGMA table_info(Z_30ASSETS)").fetchall()]
            asset_col = next((c for c in ja_cols if "ASSETS" in c and "FOK" not in c), "Z_3ASSETS")
            alb_col = next((c for c in ja_cols if "ALBUMS" in c), "Z_30ALBUMS")
            for (zuuid,) in c_org.execute(
                f"""
                SELECT DISTINCT z.ZUUID
                FROM Z_30ASSETS ja
                JOIN ZGENERICALBUM a ON a.Z_PK = ja.{alb_col}
                JOIN ZASSET z ON z.Z_PK = ja.{asset_col}
                WHERE COALESCE(a.ZTRASHEDSTATE, 0) = 0
                  AND COALESCE(z.ZTRASHEDSTATE, 0) = 0
                  AND a.ZTITLE IN ('Historical Featured Photos', 'People Selection')
                  AND z.ZUUID IS NOT NULL
                """
            ).fetchall():
                cu = str(zuuid or "").strip().split("/")[0]
                if cu:
                    featured_uuids.add(cu)
        except sqlite3.OperationalError:
            pass

        try:
            for (zuuid,) in c_org.execute(
                """
                SELECT DISTINCT z.ZUUID
                FROM ZMEMORY m
                JOIN ZASSET z ON z.Z_PK = m.ZKEYASSET
                WHERE COALESCE(z.ZTRASHEDSTATE, 0) = 0 AND z.ZUUID IS NOT NULL
                """
            ).fetchall():
                cu = str(zuuid or "").strip().split("/")[0]
                if cu:
                    featured_uuids.add(cu)
        except sqlite3.OperationalError:
            pass
    finally:
        c_org.close()

    map_rows = cur.execute(
        "SELECT source_asset_id, organizer_asset_uuid FROM organizer_asset_map WHERE source_asset_id IS NOT NULL AND organizer_asset_uuid IS NOT NULL"
    ).fetchall()
    src_by_org = {}
    for src_id, org_uuid in map_rows:
        cu = str(org_uuid or "").strip().split("/")[0]
        if src_id and cu:
            src_by_org[cu] = str(src_id)

    people_rows = []
    oam_updates = []
    asset_updates = []
    people_asset_count = 0
    featured_asset_count = 0

    for org_uuid, src_id in src_by_org.items():
        names = sorted(people_by_uuid.get(org_uuid, set()))
        is_feat = 1 if org_uuid in featured_uuids else 0
        is_ppl = 1 if names else 0
        names_str = ", ".join(names)
        if is_ppl:
            people_asset_count += 1
            for nm in names:
                people_rows.append((src_id, nm))
        if is_feat:
            featured_asset_count += 1
        oam_updates.append((names_str or None, is_ppl, is_feat, org_uuid))
        if is_ppl or is_feat:
            asset_updates.append((names_str or None, is_feat, src_id))

    if people_rows:
        cur.executemany(
            """
            INSERT INTO asset_people (asset_id, person_name, source, harvested_at_utc)
            VALUES (?, ?, 'media_organizer', datetime('now'))
            ON CONFLICT(asset_id, person_name) DO UPDATE SET
                harvested_at_utc = datetime('now')
            """,
            people_rows,
        )
    if oam_updates:
        cur.executemany(
            """
            UPDATE organizer_asset_map
            SET recognized_people = ?,
                is_people_recognized = ?,
                is_featured_in_organizer = ?,
                ai_harvested_at_utc = datetime('now')
            WHERE organizer_asset_uuid = ?
            """,
            oam_updates,
        )
    if asset_updates:
        cur.executemany(
            """
            UPDATE assets
            SET recognized_people = COALESCE(NULLIF(?, ''), recognized_people),
                organizer_featured = CASE WHEN ? = 1 THEN 1 ELSE COALESCE(organizer_featured, 0) END,
                updated_at_utc = datetime('now')
            WHERE asset_id = ?
            """,
            asset_updates,
        )

    if logger:
        logger.info(
            f"🧠 Harvested Media Organizer AI signals: {people_asset_count} People-tagged assets ({len(people_rows)} links), {featured_asset_count} Featured assets."
        )
    return {
        "ok": True,
        "people_assets": people_asset_count,
        "people_links": len(people_rows),
        "featured_assets": featured_asset_count,
    }


def main():
    logger = setup_logger(LOG_PATH, MODULE_TAG)
    for handler in logger.handlers:
        handler.setFormatter(logging.Formatter("%(asctime)s [%(name)s:%(lineno)d] - %(levelname)s - %(message)s"))

    org_db = resolve_organizer_db_path()
    if not org_db:
        logger.info("ℹ️ Media Organizer.photoslibrary not found; skipping AI harvest.")
        close_logger(logger=logger)
        return 0

    try:
        conn = get_connection()
        cur = conn.cursor()
        harvest_from_organizer_sqlite(cur, org_db, logger=logger)
        commit()
        return 0
    except Exception as e:
        logger.error(f"❌ Failed harvesting Media Organizer AI signals: {e}")
        return 1
    finally:
        close_conn()
        close_logger(logger=logger)


if __name__ == "__main__":
    sys.exit(main())
