import sys, os
import logging
import sqlite3
import argparse
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from utils.logger import setup_logger, close_logger
from constants import LOG_PATH, MEDIA_ORGANIZER_DB_PATH, APPLE_PHOTOS_DB_PATH, AESTHETIC_SCORE_WEIGHT, GOOGLE_FAVORITES_WEIGHT, APPLE_SELECTION_WEIGHT, APPLE_FEATURED_WEIGHT
from db.connections import get_connection, get_cursor, commit, close as close_conn

MODULE_TAG = 'sync_photos_derived'

def sync_assets(media_cursor, logger):
    logger.info("Photos assets sync started.")

    # Attach the Apple Photos database in read-only mode
    media_cursor.execute(f"ATTACH DATABASE 'file:{APPLE_PHOTOS_DB_PATH}?mode=ro' AS photos_db;")
    logger.info("Attached Photos.sqlite database read-only.")

    media_cursor.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='imports'")
    i_row = media_cursor.fetchone()

    media_cursor.execute("PRAGMA index_list(imports)")
    has_new_idx = any(idx[1] == 'idx_imports_uuid_model' for idx in media_cursor.fetchall())

    if i_row and (not has_new_idx or "import_timestamp_utc" in i_row[0]):
        logger.info("Legacy UNIQUE constraint detected in 'imports' table. Migrating...")
        media_cursor.execute("ALTER TABLE imports RENAME TO imports_old")
        media_cursor.execute("""
            CREATE TABLE imports (
                import_uuid TEXT,
                import_name TEXT,
                import_timestamp_utc TEXT,
                album TEXT,
                assets_count INTEGER,
                camera_make TEXT,
                camera_model TEXT,
                min_filename TEXT,
                max_filename TEXT,
                min_date TEXT,
                max_date TEXT,
                months_detected TEXT,
                execution_id TEXT,
                status_code TEXT,
                sequencing_confirmed INTEGER DEFAULT 0
            )
        """)
        media_cursor.execute("""
            INSERT INTO imports (
                import_uuid, import_name, import_timestamp_utc, album, assets_count, 
                camera_make, camera_model, min_filename, max_filename, min_date, 
                max_date, months_detected, sequencing_confirmed
            )
            SELECT 
                import_uuid, import_name, import_timestamp_utc, album, assets_count, 
                camera_make, camera_model, min_filename, max_filename, min_date, 
                max_date, months_detected, sequencing_confirmed
            FROM imports_old
        """)
        media_cursor.execute("DROP TABLE imports_old")
        media_cursor.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_imports_uuid_model ON imports(import_uuid, camera_model)")
        commit()
        logger.info("Migration of 'imports' table completed successfully.")

    # Create unique index to support UPSERT on (import_uuid, camera_model) if not handled by migration
    media_cursor.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_imports_uuid_model ON imports(import_uuid, camera_model)")

    # We are fetching all assets that exist in ZASSET table,
    # but might not be in assets table and also do not have 
    # a default /Apple Photos/ assigned aestetic score
    # or might have aestetic score reeveluated
    # ideally this should be a refresh of the assets table with 
    # what exists in ZASSET table
    logger.info("Syncing asset metadata (detecting new assets and updating aesthetic scores)...")
    media_cursor.execute("""
        SELECT 
            a.ZUUID, 
            a.ZOVERALLAESTHETICSCORE, 
            a.ZFAVORITE,
            aaa.ZORIGINALFILENAME, 
            datetime(a.ZDATECREATED + 978307200, 'unixepoch'),
            datetime(a.ZADDEDDATE + 978307200, 'unixepoch'),
            a.ZIMPORTSESSION as import_id,
            strftime('%Y-%m', datetime(a.ZDATECREATED + 978307200, 'unixepoch', 'localtime')) as month,
            (SELECT ga.ZTITLE FROM ZGENERICALBUM ga 
            JOIN Z_30ASSETS aa ON aa.Z_30ALBUMS = ga.Z_PK 
            LEFT JOIN ZGENERICALBUM p ON ga.ZPARENTFOLDER = p.Z_PK 
            LEFT JOIN ZGENERICALBUM gp ON p.ZPARENTFOLDER = gp.Z_PK 
            WHERE aa.Z_3ASSETS = a.Z_PK 
            AND (p.ZTITLE IN ('Moments', 'Curated', 'ToBeCurated'))
            AND ga.ZTRASHEDSTATE = 0
            AND ga.ZKIND <> 1507
            AND ga.ZTITLE NOT IN ('SkipPublishing', 'Ignore')
            ORDER BY (CASE WHEN p.ZTITLE = 'Curated' THEN 0 WHEN p.ZTITLE = 'ToBeCurated' THEN 1 ELSE 2 END) ASC LIMIT 1) as MomentsAlbumName,
            (SELECT 1 FROM Z_30ASSETS aa 
            JOIN ZGENERICALBUM ga ON ga.Z_PK = aa.Z_30ALBUMS 
            LEFT JOIN ZGENERICALBUM p ON ga.ZPARENTFOLDER = p.Z_PK
            LEFT JOIN ZGENERICALBUM gp ON p.ZPARENTFOLDER = gp.Z_PK
            WHERE aa.Z_3ASSETS = a.Z_PK 
            AND (p.ZTITLE = 'Apple Photos Month Selection')
            AND ga.ZTRASHEDSTATE = 0
            AND ga.ZKIND <> 1507 LIMIT 1) as apple_photos_monthly_selection,
            (SELECT 1 FROM Z_30ASSETS aa 
            JOIN ZGENERICALBUM ga ON ga.Z_PK = aa.Z_30ALBUMS 
            LEFT JOIN ZGENERICALBUM p ON ga.ZPARENTFOLDER = p.Z_PK
            LEFT JOIN ZGENERICALBUM gp ON p.ZPARENTFOLDER = gp.Z_PK
            WHERE aa.Z_3ASSETS = a.Z_PK 
            AND (p.ZTITLE = 'MobileApplePhotosFeaturedPhotos' OR gp.ZTITLE = 'MobileApplePhotosFeaturedPhotos')
            AND ga.ZTRASHEDSTATE = 0
            AND ga.ZKIND <> 1507 LIMIT 1) as mobile_apple_photos_featured_photos
        FROM ZASSET a
        JOIN ZADDITIONALASSETATTRIBUTES aaa ON aaa.ZASSET = a.Z_PK
        WHERE a.ZTRASHEDSTATE = 0
    """)
    results = media_cursor.fetchall()

    logger.info(f"Fetched {len(results)} assets from Photos DB.")

    inserted_count = 0
    assets_to_insert = []

    for row in results:
        asset_id, score, is_fav, filename, date_created, imported_date, import_id, month, MomentsAlbumName, selection_flag, featured_flag = row
        assets_to_insert.append((
            asset_id, score, is_fav, filename, date_created, imported_date, 
            import_id, month, MomentsAlbumName, selection_flag or 0, featured_flag or 0
        ))

    if assets_to_insert:
        logger.info(f"Preparing to insert/update {len(assets_to_insert)} asset records...")
        media_cursor.executemany("""
            INSERT INTO assets (
                asset_id, 
                aesthetic_score, 
                apple_favorite,
                original_filename, 
                date_created_utc,
                imported_date_utc,
                import_id,
                month,
                MomentsAlbumName,
                apple_photos_monthly_selection,
                mobile_apple_photos_featured_photos,
                score_imported_at_utc,
                updated_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'), datetime('now'))
            ON CONFLICT(asset_id) DO UPDATE SET
                asset_id = excluded.asset_id,
                aesthetic_score = excluded.aesthetic_score,
                apple_favorite = excluded.apple_favorite,
                MomentsAlbumName = excluded.MomentsAlbumName,
                date_created_utc = excluded.date_created_utc,
                imported_date_utc = excluded.imported_date_utc,
                import_id = excluded.import_id,
                apple_photos_monthly_selection = excluded.apple_photos_monthly_selection,
                mobile_apple_photos_featured_photos = excluded.mobile_apple_photos_featured_photos,
                score_imported_at_utc = datetime('now'),
                updated_at_utc = datetime('now')
            WHERE asset_id IS NOT excluded.asset_id
               OR ROUND(COALESCE(aesthetic_score, -1.0), 6) IS NOT ROUND(COALESCE(excluded.aesthetic_score, -1.0), 6)
               OR COALESCE(apple_favorite, 0) IS NOT COALESCE(excluded.apple_favorite, 0)
               OR COALESCE(CAST(import_id AS TEXT), '') IS NOT COALESCE(CAST(excluded.import_id AS TEXT), '')
               OR COALESCE(date_created_utc, '') IS NOT COALESCE(excluded.date_created_utc, '')
               OR COALESCE(MomentsAlbumName, '') IS NOT COALESCE(excluded.MomentsAlbumName, '')
               OR COALESCE(apple_photos_monthly_selection, 0) IS NOT COALESCE(excluded.apple_photos_monthly_selection, 0)
               OR COALESCE(mobile_apple_photos_featured_photos, 0) IS NOT COALESCE(excluded.mobile_apple_photos_featured_photos, 0);
        """, assets_to_insert)
        inserted_count = media_cursor.rowcount
        commit()

    logger.info(f"✅ Inserted or updated {inserted_count} asset records in Media Organizer DB.")

    # Purge assets from local 'assets' table that no longer exist or are trashed in Apple Photos
    logger.info("Purging orphaned or trashed assets that no longer exist in Apple Photos...")
    media_cursor.execute("""
        DELETE FROM assets 
        WHERE asset_id NOT IN (
            SELECT ZUUID FROM photos_db.ZASSET WHERE ZTRASHEDSTATE = 0
        )
    """)
    purged_count = media_cursor.rowcount
    if purged_count > 0:
        logger.info(f"🗑️ Purged {purged_count} orphaned or trashed asset records.")
        commit()

    # Purge import sessions from local 'imports' table that no longer have corresponding assets in ZASSET
    logger.info("Purging orphaned import sessions that no longer exist in Apple Photos...")
    media_cursor.execute("""
        DELETE FROM imports
        WHERE (import_uuid, camera_model) NOT IN (
            SELECT DISTINCT
                a.ZIMPORTSESSION,
                COALESCE(ea.ZCAMERAMODEL, 'Unknown')
            FROM photos_db.ZASSET a
            LEFT JOIN photos_db.ZEXTENDEDATTRIBUTES ea ON ea.ZASSET = a.Z_PK
            WHERE a.ZIMPORTSESSION IS NOT NULL
        )
    """)
    purged_imports_count = media_cursor.rowcount
    if purged_imports_count > 0:
        logger.info(f"🗑️ Purged {purged_imports_count} orphaned import session records.")
        commit()

    # Ensure smart_albums table exists and clear it before repopulating
    media_cursor.execute("CREATE TABLE IF NOT EXISTS smart_albums (album_pk INTEGER, album_name TEXT, parent_folder_pk INTEGER, parent_folder_name TEXT)")
    logger.info("Clearing existing smart_albums entries...")
    media_cursor.execute("DELETE FROM smart_albums;")

    logger.info("Populating smart_albums from Apple Photos DB...")
    media_cursor.execute('''
        INSERT INTO smart_albums (album_pk, album_name, parent_folder_pk, parent_folder_name)
        SELECT 
            a.Z_PK, 
            a.ZTITLE, 
            a.ZPARENTFOLDER, 
            p.ZTITLE
        FROM photos_db.ZGENERICALBUM a
        LEFT JOIN photos_db.ZGENERICALBUM p ON a.ZPARENTFOLDER = p.Z_PK
        WHERE a.ZKIND = 1507
        AND a.ZTRASHEDSTATE = 0
        AND (p.ZTITLE = 'MonthlyExports' OR a.ZPARENTFOLDER IN (SELECT Z_PK FROM photos_db.ZGENERICALBUM WHERE ZTITLE = 'MonthlyExports'))
        ORDER BY a.ZTITLE;
    ''')

    # Ensure albums table exists and clear it before repopulating
    media_cursor.execute("CREATE TABLE IF NOT EXISTS albums (album_pk INTEGER, album_name TEXT, parent_folder_pk INTEGER, parent_folder_name TEXT)")
    logger.info("Clearing existing albums entries...")
    media_cursor.execute("DELETE FROM albums;")

    logger.info("Populating albums from Apple Photos DB...")
    media_cursor.execute('''
        INSERT INTO albums (album_pk, album_name, parent_folder_pk, parent_folder_name)
        SELECT 
            a.Z_PK, 
            a.ZTITLE, 
            a.ZPARENTFOLDER, 
            p.ZTITLE
        FROM photos_db.ZGENERICALBUM a
        LEFT JOIN photos_db.ZGENERICALBUM p ON a.ZPARENTFOLDER = p.Z_PK
        WHERE a.ZKIND <> 1507
        and a.ZTITLE is NOT NULL
        and a.ZTRASHEDSTATE = 0
        ORDER BY a.ZTITLE;
    ''')

    # Ensure moments table exists and clear All-Media entries while preserving Media Organizer (album_pk < 0) moments
    media_cursor.execute("CREATE TABLE IF NOT EXISTS moments (album_pk INTEGER, album_name TEXT, parent_folder_pk INTEGER, parent_folder_name TEXT)")
    logger.info("Clearing existing All-Media moments entries (preserving organizer moments)...")
    media_cursor.execute("DELETE FROM moments WHERE COALESCE(album_pk, 0) >= 0;")

    logger.info("Populating moments from Apple Photos DB...")
    media_cursor.execute('''
        INSERT INTO moments (album_pk, album_name, parent_folder_pk, parent_folder_name)
        SELECT 
            a.Z_PK, 
            a.ZTITLE, 
            a.ZPARENTFOLDER, 
            p.ZTITLE
        FROM photos_db.ZGENERICALBUM a
        LEFT JOIN photos_db.ZGENERICALBUM p ON a.ZPARENTFOLDER = p.Z_PK
        WHERE a.ZKIND <> 1507
        and a.ZTITLE is NOT NULL
        and p.ZTITLE IN ('Moments', 'Curated', 'ToBeCurated')
        and a.ZTRASHEDSTATE = 0
        ORDER BY a.ZTITLE;
    ''')

    commit()

    logger.info("Smart albums synced successfully.")

    # Synchronize full album structure and member assets backup for 'Media Organizer on LaCie'
    logger.info("Syncing full album hierarchy and member assets backup for 'Media Organizer on LaCie'...")
    try:
        from scripts.reconstruct_apple_albums import sync_album_backup_from_cursor
        sync_album_backup_from_cursor(media_cursor, logger)
        # Re-apply MomentsAlbumName from writable Media Organizer ('organizer'-scoped) albums so read-only All-Media never overwrites promoted moments
        media_cursor.execute("""
            UPDATE assets
            SET MomentsAlbumName = (
                SELECT moa.album_name
                FROM media_organizer_album_assets moaa
                JOIN media_organizer_albums moa ON moa.album_pk = moaa.album_pk
                WHERE moaa.asset_id = assets.asset_id
                  AND COALESCE(moa.library_scope, 'all_media') = 'organizer'
                  AND moa.is_folder = 0
                  AND LOWER(COALESCE(moa.parent_folder_name, '')) IN ('moments', 'curated', 'tobecurated', 'memories', 'generic moments')
                  AND LOWER(TRIM(COALESCE(moa.album_name, ''))) NOT IN ('ignore', 'skippublishing', 'topscore excluded', 'highrated assets')
                ORDER BY moa.album_pk ASC
                LIMIT 1
            )
            WHERE asset_id IN (
                SELECT moaa.asset_id
                FROM media_organizer_album_assets moaa
                JOIN media_organizer_albums moa ON moa.album_pk = moaa.album_pk
                WHERE COALESCE(moa.library_scope, 'all_media') = 'organizer'
                  AND moa.is_folder = 0
                  AND LOWER(TRIM(COALESCE(moa.album_name, ''))) NOT IN ('ignore', 'skippublishing', 'topscore excluded', 'highrated assets')
            )
        """)
        # Also preserve MomentsAlbumName for unselected / Highrated event assets tagged under a Media Organizer Moment
        media_cursor.execute("CREATE INDEX IF NOT EXISTS idx_moment_tags_asset_id ON moment_tags(asset_id, id DESC)")
        media_cursor.execute("DROP TABLE IF EXISTS temp._tmp_moment_tag_map")
        media_cursor.execute("""
            CREATE TEMP TABLE _tmp_moment_tag_map AS
            SELECT asset_id, moment_name
            FROM (
                SELECT
                    mt.asset_id,
                    mt.moment_name,
                    ROW_NUMBER() OVER (PARTITION BY mt.asset_id ORDER BY mt.id DESC) AS rn
                FROM moment_tags mt
                WHERE TRIM(COALESCE(mt.moment_name, '')) != ''
                  AND EXISTS (
                      SELECT 1 FROM media_organizer_albums moa
                      WHERE COALESCE(moa.library_scope, 'all_media') = 'organizer'
                        AND moa.is_folder = 0
                        AND LOWER(TRIM(moa.album_name)) = LOWER(TRIM(mt.moment_name))
                  )
            )
            WHERE rn = 1
        """)
        media_cursor.execute("CREATE UNIQUE INDEX temp._idx_tmp_mtm_asset ON _tmp_moment_tag_map(asset_id)")
        media_cursor.execute("""
            UPDATE assets
            SET MomentsAlbumName = (
                SELECT m.moment_name
                FROM _tmp_moment_tag_map m
                WHERE m.asset_id = assets.asset_id
            )
            WHERE (COALESCE(TRIM(MomentsAlbumName), '') = '' OR LOWER(TRIM(MomentsAlbumName)) = 'highrated assets')
              AND asset_id IN (SELECT asset_id FROM _tmp_moment_tag_map)
        """)
        media_cursor.execute("DROP TABLE IF EXISTS temp._tmp_moment_tag_map")
        commit()
    except Exception as e:
        logger.warning(f"Could not update album backup in media_organizer.db: {e}")

    logger.info("Syncing import session records (inserting new and updating existing)...")
    media_cursor.execute('''
        INSERT INTO imports (import_uuid, import_name, import_timestamp_utc, album, assets_count, camera_make, camera_model, min_filename, max_filename, min_date, max_date, months_detected)
        SELECT
            z.ZIMPORTSESSION,
            COALESCE(ea.ZCAMERAMODEL, 'Unknown') || ' (Session ' || z.ZIMPORTSESSION || ')',
            MIN(datetime(z.ZDATECREATED + 978307200, 'unixepoch', 'localtime')),
            NULL,
            COUNT(z.Z_ENT),
            COALESCE(ea.ZCAMERAMAKE, 'Unknown'),
            COALESCE(ea.ZCAMERAMODEL, 'Unknown'),
            MIN(aaa.ZORIGINALFILENAME),
            MAX(aaa.ZORIGINALFILENAME),
            MIN(datetime(z.ZDATECREATED + 978307200, 'unixepoch', 'localtime')),
            MAX(datetime(z.ZDATECREATED + 978307200, 'unixepoch', 'localtime')),
            GROUP_CONCAT(DISTINCT strftime('%Y-%m', datetime(z.ZDATECREATED + 978307200, 'unixepoch', 'localtime')))
        FROM photos_db.ZASSET z
        LEFT JOIN photos_db.ZEXTENDEDATTRIBUTES ea ON ea.ZASSET = z.Z_PK
        LEFT JOIN photos_db.ZADDITIONALASSETATTRIBUTES aaa ON aaa.ZASSET = z.Z_PK
        WHERE z.ZIMPORTSESSION IS NOT NULL
        GROUP BY z.ZIMPORTSESSION, ea.ZCAMERAMAKE, ea.ZCAMERAMODEL
        ORDER BY z.ZIMPORTSESSION DESC
        ON CONFLICT(import_uuid, camera_model) DO UPDATE SET
            assets_count = excluded.assets_count,
            min_filename = excluded.min_filename,
            max_filename = excluded.max_filename,
            min_date = excluded.min_date,
            max_date = excluded.max_date,
            months_detected = excluded.months_detected
        WHERE assets_count != excluded.assets_count 
           OR min_filename != excluded.min_filename 
           OR max_filename != excluded.max_filename
           OR min_date != excluded.min_date
           OR max_date != excluded.max_date
           OR months_detected != excluded.months_detected;
    ''')
    commit()

    logger.info("New import sessions inserted successfully.")

    # Drop and recreate the photos_assets_view
    logger.info("Dropping and recreating photos_assets_view...")
    media_cursor.execute("DROP VIEW IF EXISTS main.photos_assets_view;")

    media_cursor.execute('''
        CREATE VIEW main.photos_assets_view AS
        SELECT 
            a.ZUUID AS uuid,
            a.ZFILENAME AS filename,
            aaa.ZORIGINALFILENAME AS original_filename,
            a.ZIMPORTSESSION AS import_id,
            datetime(a.ZDATECREATED + 978307200, 'unixepoch') AS creation_datetime_utc,
            datetime(a.ZADDEDDATE + 978307200, 'unixepoch') AS import_datetime_utc
        FROM main.ZASSET a
        LEFT JOIN main.ZADDITIONALASSETATTRIBUTES aaa ON aaa.ZASSET = a.Z_PK;
    ''')
    commit()

    logger.info("View photos_assets_view recreated successfully.")

    # Drop and recreate the ranked_assets_view
    logger.info("Dropping and recreating ranked_assets_view...")
    media_cursor.execute("DROP VIEW IF EXISTS main.ranked_assets_view;")
    media_cursor.execute(f'''
        CREATE VIEW main.ranked_assets_view AS
        SELECT 
            asset_id,
            original_filename,
            month,
            aesthetic_score,
            google_favorite,
            apple_favorite,
            apple_photos_monthly_selection,
            mobile_apple_photos_featured_photos,
            (
                (COALESCE(aesthetic_score, 0) * {AESTHETIC_SCORE_WEIGHT}) + 
                (google_favorite * {GOOGLE_FAVORITES_WEIGHT}) + 
                (apple_photos_monthly_selection * {APPLE_SELECTION_WEIGHT}) +
                (mobile_apple_photos_featured_photos * {APPLE_FEATURED_WEIGHT})
            ) AS score_normalized,
            date_created_utc,
            MomentsAlbumName
        FROM main.assets
        WHERE ignore_continuity_check = 0 OR ignore_continuity_check IS NULL;
    ''')
    commit()

    logger.info("View ranked_assets_view recreated successfully.")

    # Now update the db_updates.derived_synced flag
    media_cursor.execute("UPDATE db_updates SET derived_synced = 1")
    commit()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--force", action="store_true", help="Force sync even if derived_synced flag is set")
    args = parser.parse_args()

    logger = setup_logger(LOG_PATH, MODULE_TAG)
    for handler in logger.handlers:
        handler.setFormatter(logging.Formatter('%(asctime)s [%(name)s:%(lineno)d] - %(levelname)s - %(message)s'))

    conn = get_connection()
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout = 30000")
    media_cursor = get_cursor()

    if not args.force:
        media_cursor.execute("SELECT derived_synced FROM db_updates ORDER BY id DESC LIMIT 1")
        row = media_cursor.fetchone()
        if row and row[0] == 1:
            logger.info("Derived sync flag is already set. Skipping derived assets sync (use --force to override).")
            close_conn()
            close_logger(logger=logger)
            sys.exit(0)

    try:
        sync_assets(media_cursor, logger)
        logger.info("Photos assets sync completed successfully.")
    except Exception as e:
        logger.error(f"Photo assets sync failed: {e}")
        sys.exit(1)
    finally:
        close_conn()
        close_logger(logger=logger)