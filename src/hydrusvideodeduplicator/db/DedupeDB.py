from __future__ import annotations

import logging
import os
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from rich import print

from ..__about__ import __version__


dedupedblog = logging.getLogger("db")
dedupedblog.setLevel(logging.INFO)

_db_dir: Path = Path()
_DB_FILE_NAME: str = "videohashes.sqlite"


class DedupeDbException(Exception):
    """Base class for DedupeDb exceptions."""


def does_db_exist() -> bool:
    """
    Check if the database exists.
    """
    db_path = get_db_file_path()
    try:
        _ = db_path.resolve(strict=True)
        return True
    except FileNotFoundError:
        return False


def create_db_dir() -> None:
    """
    Create the database folder if it doesn't already exist.
    """
    try:
        db_dir = get_db_file_path().parent
        os.makedirs(db_dir, exist_ok=False)
        # Exception before this log if directory already exists
        dedupedblog.info(f"Created DB dir {db_dir}")
    except OSError:
        pass


@dataclass
class DatabaseStats:
    num_videos: int
    file_size: int  # in bytes


def get_db_stats(db: DedupeDb) -> DatabaseStats:
    """Get some database stats."""
    num_videos = db.get_num_phashed_files()
    file_size = os.path.getsize(get_db_file_path())
    return DatabaseStats(num_videos, file_size)


def create_db():
    """
    Create the database files.
    """
    if not get_db_dir().exists():
        create_db_dir()
    db = DedupeDb(get_db_dir(), get_db_name())
    db.init_connection()
    db.create_tables()
    db.commit()
    db.close()


def set_db_dir(dir: Path):
    """Set the directory for the database."""
    global _db_dir
    _db_dir = dir


def get_db_dir():
    """Get the directory of the database."""
    return _db_dir


def get_db_name() -> str:
    """Get the db file name, e.g. videohashes.sqlite."""
    return _DB_FILE_NAME


def get_db_file_path() -> Path:
    """
    Get database file path.

    Return the database file path.
    """
    return get_db_dir() / get_db_name()


class DedupeDb:
    def __init__(self, db_dir: Path, db_name: str):
        self.db_dir = db_dir
        self.db_name = db_name

        self.conn = None
        self.cur = None

    """
    Main functions
    """

    def execute(self, query, *query_args) -> sqlite3.Cursor:
        return self.cur.execute(query, *query_args)

    def set_cursor(self, cur: sqlite3.Cursor):
        self.cur = cur

    def init_connection(self):
        db_path = self.db_dir / self.db_name
        self.conn = sqlite3.connect(db_path)
        cur = self.conn.cursor()
        self.set_cursor(cur)

    def commit(self):
        self.conn.commit()

    def begin_transaction(self):
        self.execute("BEGIN TRANSACTION")

    @contextmanager
    def atomic(self):
        """
        Undo everything executed in this context if it is interrupted.

        Do not commit inside of this context.
        """
        if not self.conn.in_transaction:
            self.begin_transaction()
        self.execute("SAVEPOINT atomic")
        try:
            yield
        except BaseException:
            self.execute("ROLLBACK TO atomic")
            raise
        finally:
            self.execute("RELEASE atomic")

    def close(self):
        self.conn.close()

    """
    Tables
    """

    def create_tables(self):
        # version table
        self.execute("CREATE TABLE IF NOT EXISTS version (version TEXT)")
        self.execute("INSERT INTO version (version) VALUES (:version)", {"version": __version__})

        # files table
        self.execute("CREATE TABLE IF NOT EXISTS files ( hash_id INTEGER PRIMARY KEY, file_hash BLOB_BYTES UNIQUE )")

        # phash tables
        self.execute(
            "CREATE TABLE IF NOT EXISTS shape_perceptual_hashes ( phash_id INTEGER PRIMARY KEY, phash BLOB_BYTES UNIQUE )"  # noqa: E501
        )
        self.execute(
            "CREATE TABLE IF NOT EXISTS shape_perceptual_hash_map ( phash_id INTEGER, hash_id INTEGER, PRIMARY KEY ( phash_id, hash_id ) )"  # noqa: E501
        )
        self.execute("CREATE INDEX IF NOT EXISTS hash_map_hash_id ON shape_perceptual_hash_map ( hash_id )")

        # search cache. This tracks which files have already been searched for duplicates and at what threshold.
        self.execute(
            "CREATE TABLE IF NOT EXISTS shape_search_cache ( hash_id INTEGER PRIMARY KEY, searched_distance INTEGER )"
        )

    """
    Utility
    """

    def clear_search_cache(self):
        """Clear the search cache for all files."""
        self.execute("UPDATE shape_search_cache SET searched_distance = NULL")

    def add_file(self, file_hash: str):
        """Add a file to the db. If it already exists, do nothing."""
        self.execute("INSERT OR IGNORE INTO files ( file_hash ) VALUES ( :file_hash )", {"file_hash": file_hash})

    def add_perceptual_hash(self, perceptual_hash: bytes) -> int:
        """
        Add a perceptual hash to the db.
        If it already exists, do nothing.

        Returns the phash_id of the perceptual hash.
        """
        result = self.execute(
            "SELECT phash_id FROM shape_perceptual_hashes WHERE phash = :phash;", {"phash": perceptual_hash}
        ).fetchone()

        if result is None:
            self.execute(
                "INSERT INTO shape_perceptual_hashes ( phash ) VALUES ( :phash )",
                {"phash": perceptual_hash},
            )
            result = self.execute(
                "SELECT phash_id FROM shape_perceptual_hashes WHERE phash = :phash;", {"phash": perceptual_hash}
            ).fetchone()
            result = result[0]
            assert isinstance(result, int)
        else:
            result = result[0]
        # TODO: Double check that the return value here is actually there if the result is not None.
        # Remove the assert below if it is.
        assert isinstance(result, int)
        return result

    def add_phashed_file(self, file_hash: str, perceptual_hash: bytes):
        """Add a file hash and its perceptual hash to the db. If the file already exists then its phash is replaced."""
        with self.atomic():
            self.add_file(file_hash)
            self.add_perceptual_hash(perceptual_hash)
            self.associate_file_with_perceptual_hash(file_hash, perceptual_hash)

    def associate_file_with_perceptual_hash(self, file_hash: str, perceptual_hash: bytes):
        """
        Associate a file with a perceptual hash in the database.
        The file will be searched for duplicates in the next search.
        If the file already has a perceptual hash, it will be overwritten.

        Note:
        Perceptual hashes are not unique for each file.
        Files can have identical perceptual hashes.
        This is not even that rare, e.g. a video that is all the same color.
        """
        hash_id = self.get_hash_id(file_hash)

        perceptual_hash_id = self.get_phash_id(perceptual_hash)
        assert perceptual_hash_id is not None

        already_exists = self.execute(
            "SELECT hash_id FROM shape_perceptual_hash_map WHERE hash_id = :hash_id", {"hash_id": hash_id}
        ).fetchone()

        if already_exists:
            self.execute("DELETE FROM shape_perceptual_hash_map WHERE hash_id = :hash_id", {"hash_id": hash_id})

        res = self.execute(
            "INSERT INTO shape_perceptual_hash_map ( phash_id, hash_id ) VALUES ( :phash_id, :hash_id )",
            {"phash_id": perceptual_hash_id, "hash_id": hash_id},
        )

        # NOTE: We must fetchone here so that the rowcount is updated.
        res.fetchone()
        if res.rowcount > 0:
            self.execute(
                "REPLACE INTO shape_search_cache ( hash_id, searched_distance ) VALUES ( :hash_id, :searched_distance );",  # noqa: E501
                {"hash_id": hash_id, "searched_distance": None},
            )

    def get_version(self) -> str:
        if self.does_table_exist("version"):
            (version,) = self.execute("SELECT version FROM version;").fetchone()
        else:
            # Old versions of the database did not have a version table. We will assume it's the most recent version
            # that had no version table.
            version = "0.6.0"
        return version

    def set_version(self, version: str):
        self.execute("UPDATE version SET version = :version", {"version": version})

    def does_table_exist(self, table: str) -> bool:
        # pls no injection. named placeholders don't work for tables.
        res = self.execute(f"SELECT * FROM pragma_table_list WHERE name='{table}'")
        return bool(res.fetchall())

    def get_phash_id(self, perceptual_hash: bytes) -> str | None:
        """Get the perceptual hash id from the phash, or None if not found."""
        result = self.execute(
            "SELECT phash_id FROM shape_perceptual_hashes WHERE phash = :phash", {"phash": perceptual_hash}
        ).fetchone()
        perceptual_hash_id = None
        if result is not None:
            (perceptual_hash_id,) = result
        return perceptual_hash_id

    def get_phash_id_from_hash_id(self, hash_id: str) -> str | None:
        """Get the phash id from the hash_id, or None if not found."""
        result = self.execute(
            "SELECT phash_id FROM shape_perceptual_hash_map WHERE hash_id = :hash_id", {"hash_id": hash_id}
        ).fetchone()
        perceptual_hash_id = None
        if result is not None:
            (perceptual_hash_id,) = result
        return perceptual_hash_id

    def get_hash_id(self, file_hash: str) -> str | None:
        """Get the hash id from the file hash, or None if not found."""
        result = self.execute(
            "SELECT hash_id FROM files WHERE file_hash = :file_hash", {"file_hash": file_hash}
        ).fetchone()
        hash_id = None
        if result is not None:
            (hash_id,) = result
        return hash_id

    def get_phash(self, phash_id: str) -> bytes | None:
        """Get the perceptual hash from its phash_id, or None if not found."""
        result = self.execute(
            "SELECT phash FROM shape_perceptual_hashes WHERE phash_id = :phash_id", {"phash_id": phash_id}
        ).fetchone()
        phash = None
        if result is not None:
            (phash,) = result
        return phash

    def get_file_hash(self, hash_id: str) -> str | None:
        """Get the file hash from its hash_id, or None if not found."""
        result = self.execute("SELECT file_hash FROM files WHERE hash_id = :hash_id", {"hash_id": hash_id}).fetchone()
        file_hash = None
        if result is not None:
            (file_hash,) = result
        return file_hash

    def get_phashed_files(self) -> list[str]:
        """Get the file hashes of all files that are phashed."""
        result = self.execute(
            "SELECT file_hash FROM files WHERE hash_id IN ( SELECT hash_id FROM shape_perceptual_hash_map )"
        )
        return [file_hash for (file_hash,) in result]

    def get_num_phashed_files(self) -> int:
        """Get total number of all files that are phashed."""
        (count,) = self.execute(
            "SELECT COUNT(*) FROM files WHERE hash_id IN ( SELECT hash_id FROM shape_perceptual_hash_map )"
        ).fetchone()
        return count

    """
    Misc
    """

    def does_need_upgrade(self) -> bool:
        db_version = SemanticVersion(self.get_version())
        dedupe_version = SemanticVersion(__version__)
        return db_version < dedupe_version

    def vacuum(self):
        """
        Vacuum the db.

        Note: Can't vacuum within a transaction.
        """
        self.execute("VACUUM")

    def upgrade_db(self) -> bool:
        """
        Upgrade the db.

        Returns true if the DB needed to be upgraded and was upgraded.
        """

        # WARNING:
        # If any functions change then upgrades may not work! We need to be careful about updating them and what we call. # noqa: E501
        # An upgrade cutoff at some point to prevent bitrot is a good idea, which is what Hydrus does.

        def print_upgrade(version: str, new_version: str):
            print(f"Upgrading db from {version} to version {new_version}")

        version = self.get_version()
        if SemanticVersion(__version__) < SemanticVersion(version):
            raise DedupeDbException(
                f"""
Database version {version} is newer than the installed hydrusvideodeduplicator version {__version__}.\
\nPlease upgrade and try again. \
\nSee documentation for how to upgrade: https://github.com/hydrusvideodeduplicator/hydrus-video-deduplicator/blob/main/docs/faq.md#how-to-update
                """
            )

        if not self.does_need_upgrade():
            return False

        if SemanticVersion(version) < SemanticVersion("0.7.0"):
            print_upgrade(version, "0.7.0")

            # Create version table
            self.execute("CREATE TABLE IF NOT EXISTS version (version TEXT)")
            self.execute("INSERT INTO version (version) VALUES (:version)", {"version": "0.6.0"})

            # Create the new tables
            self.execute(
                "CREATE TABLE IF NOT EXISTS files ( hash_id INTEGER PRIMARY KEY, file_hash BLOB_BYTES UNIQUE )"
            )
            self.execute(
                "CREATE TABLE IF NOT EXISTS shape_perceptual_hashes ( phash_id INTEGER PRIMARY KEY, phash BLOB_BYTES UNIQUE )"  # noqa: E501
            )
            self.execute(
                "CREATE TABLE IF NOT EXISTS shape_perceptual_hash_map ( phash_id INTEGER, hash_id INTEGER, PRIMARY KEY ( phash_id, hash_id ) )"  # noqa: E501
            )
            self.execute(
                "CREATE TABLE IF NOT EXISTS shape_search_cache ( hash_id INTEGER PRIMARY KEY, searched_distance INTEGER )"  # noqa: E501
            )

            self.execute(
                "CREATE TABLE IF NOT EXISTS phashed_file_queue ( file_hash BLOB_BYTES NOT NULL UNIQUE, phash BLOB_BYTES NOT NULL, PRIMARY KEY ( file_hash, phash ) )"  # noqa: E501
            )

            # Insert the files from the SqliteDict videos table into the hash queue.
            old_videos_data = []
            print(
                "Migrating perceptually hashed videos from the old table.\n"
                "This may take a bit, depending your db length."
            )

            from pickle import loads

            for key, value in self.execute("SELECT key, value FROM videos"):
                # I don't see why value could be None, but if it happens for whatever reason
                # we just want to continue.
                if value is None:
                    continue
                row = loads(bytes(value))  # this is decode function in SqliteDict
                if "perceptual_hash" in row:
                    video_hash = key
                    old_videos_data.append((video_hash, row["perceptual_hash"]))
                    # The farthest search index will not be moved.

            for video_hash, perceptual_hash in old_videos_data:
                # Add to phashed file queue
                self.execute(
                    "REPLACE INTO phashed_file_queue ( file_hash, phash ) VALUES ( :file_hash, :phash )",
                    {"file_hash": video_hash, "phash": str(perceptual_hash)},
                )

            self.execute("UPDATE version SET version = :version", {"version": "0.7.0"})
            # Note: We need to keep re-running get_version so that we can progressively upgrade.
            version = self.get_version()

        if SemanticVersion(version) < SemanticVersion("0.10.0"):
            print_upgrade(version, "0.10.0")

            print(
                "Migrating perceptually hashed videos from the old format.\n"
                "This may take a bit, depending your db length."
            )

            import json

            def convert_old_vpdq_to_new(old_vpdq_phash_json: str) -> bytes:
                """Convert <0.9.0 full vpdq hash (json) to 0.10.0 hash"""

                # The old vpdq converted the hashes in reverse order. This has no effect on the similarity
                # or anything, but it complicates code in the vpdq implementation, so I changed the order
                # to the native byte order of the PDQ hash.
                def reverse_byte_order(s: str):
                    bytes_obj = bytes.fromhex(s)
                    reversed_bytes = bytes_obj[::-1]
                    return reversed_bytes.hex()

                j = json.loads(old_vpdq_phash_json)
                new_vpdq_hash_str = ""
                for vpdq_feature in j:
                    phash, feature_quality, frame_num = vpdq_feature.split(",")
                    # Filtering hash quality is done during hashing starting in 0.10.0 instead of during similarity
                    # comparison because there's no reason to store hashes which will never be used.
                    if int(feature_quality) >= 31:
                        new_vpdq_hash_str += reverse_byte_order(phash)

                # In the uncommon scenario that all hashes have all been filtered out due to bad quality, then videos
                # will compare as not similar to any other video (including itself, naturally). This matches the same
                # behavior as the old algorithm where low quality hashes were filtered before similarity was calculated.

                return bytes.fromhex(new_vpdq_hash_str)

            # Update phashes in shape_perceptual_hashes
            #
            # Different old phashes can be identical after conversion since the quality and frame number are dropped.
            # phashes are unique so the files of any such duplicate are moved to the phash that already exists.
            for phash_id, phash in self.execute("SELECT phash_id, phash FROM shape_perceptual_hashes").fetchall():
                new_phash = convert_old_vpdq_to_new(phash)
                existing = self.execute(
                    "SELECT phash_id FROM shape_perceptual_hashes WHERE phash = :phash", {"phash": new_phash}
                ).fetchone()
                if existing is None:
                    self.execute(
                        "UPDATE shape_perceptual_hashes SET phash = :phash WHERE phash_id = :phash_id",
                        {"phash_id": phash_id, "phash": new_phash},
                    )
                else:
                    self.execute(
                        "UPDATE OR REPLACE shape_perceptual_hash_map SET phash_id = :new_id WHERE phash_id = :old_id",
                        {"new_id": existing[0], "old_id": phash_id},
                    )
                    self.execute(
                        "DELETE FROM shape_perceptual_hashes WHERE phash_id = :phash_id", {"phash_id": phash_id}
                    )

            # Update phashes in phashed_file_queue
            for file_hash, phash in self.execute("SELECT file_hash, phash FROM phashed_file_queue").fetchall():
                self.execute(
                    "REPLACE INTO phashed_file_queue ( file_hash, phash ) VALUES ( :file_hash, :phash )",
                    {"file_hash": file_hash, "phash": convert_old_vpdq_to_new(phash)},
                )

            self.execute("UPDATE version SET version = :version", {"version": "0.10.0"})
            # Note: We need to keep re-running get_version so that we can progressively upgrade.
            version = self.get_version()

        if SemanticVersion(version) < SemanticVersion("0.13.0"):
            print_upgrade(version, "0.13.0")

            # The upgrade to 0.10.0 used to delete phashes that became identical to another one, but the files
            # that used them were left behind. See github issue #77.
            # There's no way to know what the deleted phashes were, so forget the files so that they're hashed again.
            missing_phash = "phash_id NOT IN ( SELECT phash_id FROM shape_perceptual_hashes )"
            hash_ids = self.execute(f"SELECT hash_id FROM shape_perceptual_hash_map WHERE {missing_phash}").fetchall()
            for (hash_id,) in hash_ids:
                self.execute("DELETE FROM shape_perceptual_hash_map WHERE hash_id = :hash_id", {"hash_id": hash_id})
                self.execute("DELETE FROM shape_search_cache WHERE hash_id = :hash_id", {"hash_id": hash_id})
            if hash_ids:
                print(
                    f"[yellow]{len(hash_ids)} files had a missing perceptual hash "
                    "and will be automatically hashed again."
                )

            # Previous searches could have missed duplicates so search for every file again. See github issue #80.
            num_files = self.execute("UPDATE shape_search_cache SET searched_distance = NULL").rowcount
            if num_files > 0:
                print(
                    "[yellow]Previous versions could miss some duplicates. "
                    "All files will automatically be searched again, which may take a while."
                )

            self.execute("UPDATE version SET version = :version", {"version": "0.13.0"})
            # Note: We need to keep re-running get_version so that we can progressively upgrade.
            version = self.get_version()

        if SemanticVersion(version) < SemanticVersion("0.15.0"):
            print_upgrade(version, "0.15.0")

            # The upgrade to 0.7.0 made this table redundant but I forgot to delete it in earlier versions.
            self.execute("DROP TABLE IF EXISTS videos")

            # Searches compare every phash now instead of using a tree.
            self.execute("DROP TABLE IF EXISTS shape_vptree")
            self.execute("DROP TABLE IF EXISTS shape_maintenance_branch_regen")

            # Files used to wait in this queue until they were inserted into the search tree. Now they're added to the
            # other tables as soon as they're hashed, so add whatever is still in the queue and then delete the queue.
            self.execute("CREATE INDEX IF NOT EXISTS hash_map_hash_id ON shape_perceptual_hash_map ( hash_id )")
            self.execute(
                "INSERT OR IGNORE INTO files ( file_hash ) SELECT file_hash FROM phashed_file_queue ORDER BY rowid"
            )
            self.execute(
                "INSERT OR IGNORE INTO shape_perceptual_hashes ( phash ) SELECT phash FROM phashed_file_queue ORDER BY rowid"  # noqa: E501
            )
            # If a file already has a phash then replace it.
            self.execute(
                "DELETE FROM shape_perceptual_hash_map WHERE hash_id IN ( SELECT hash_id FROM files JOIN phashed_file_queue USING ( file_hash ) )"  # noqa: E501
            )
            self.execute(
                "INSERT INTO shape_perceptual_hash_map ( phash_id, hash_id ) SELECT phash_id, hash_id FROM phashed_file_queue JOIN files USING ( file_hash ) JOIN shape_perceptual_hashes USING ( phash )"  # noqa: E501
            )
            self.execute(
                "REPLACE INTO shape_search_cache ( hash_id, searched_distance ) SELECT hash_id, NULL FROM files JOIN phashed_file_queue USING ( file_hash )"  # noqa: E501
            )
            self.execute("DROP TABLE phashed_file_queue")

            self.execute("UPDATE version SET version = :version", {"version": "0.15.0"})
            # Note: We need to keep re-running get_version so that we can progressively upgrade.
            version = self.get_version()

        # No db changes in this case, just print a nice message that your DB is upgraded.
        if SemanticVersion(version) < SemanticVersion(__version__):
            print_upgrade(version, __version__)

        self.set_version(__version__)
        return True


class SemanticVersion:
    """Simple semantic version class. Supports MAJOR.MINOR.PATCH, e.g. 1.2.3"""

    def __init__(self, version: str):
        self.version = version
        try:
            self.parts = list(map(int, version.split(".")))
            if len(self.parts) != 3:
                raise DedupeDbException("len != 3")
        except Exception as exc:
            raise DedupeDbException(f"Bad semantic version: {self.version}.\nFull exception: {exc}")

    def __eq__(self, other):
        return self.parts == other.parts

    def __lt__(self, other):
        return self.parts < other.parts

    def __le__(self, other):
        return self.parts <= other.parts

    def __gt__(self, other):
        return self.parts > other.parts

    def __ge__(self, other):
        return self.parts >= other.parts

    def __repr__(self):
        return f"SemanticVersion('{self.version}')"
