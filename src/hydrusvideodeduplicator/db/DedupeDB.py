from __future__ import annotations

import logging
import os
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from rich import print

from ..__about__ import __version__
from .vptree import VpTreeManager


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

        # vptree tables
        self.execute(
            "CREATE TABLE IF NOT EXISTS shape_vptree ( phash_id INTEGER PRIMARY KEY, parent_id INTEGER, radius INTEGER, inner_id INTEGER, inner_population INTEGER, outer_id INTEGER, outer_population INTEGER )"  # noqa: E501
        )
        # fmt: off
        self.execute(
            "CREATE TABLE IF NOT EXISTS shape_maintenance_branch_regen ( phash_id INTEGER PRIMARY KEY )"
        )  # noqa: E501
        # fmt: on
        self.execute(
            "CREATE TABLE IF NOT EXISTS shape_search_cache ( hash_id INTEGER PRIMARY KEY, searched_distance INTEGER )"
        )

        # vptree insert queue. this is the list of files and their phashes that need to be inserted into the vptree.
        # when entries are added to this queue they don't exist at all in the other tables. they don't have a hash_id
        # or phash_id yet, unless those already exist from other files.
        # this is just a table to store the phashes until they are properly inserted into the vptree, since inserting
        # can take a while.
        self.execute(
            "CREATE TABLE IF NOT EXISTS phashed_file_queue ( file_hash BLOB_BYTES NOT NULL UNIQUE, phash BLOB_BYTES NOT NULL, PRIMARY KEY ( file_hash, phash ) )"  # noqa: E501
        )

    """
    Utility
    """

    def clear_search_tree(self):
        """Clear the search tree. The search cache will also be cleared. Does not clear the perceptual hash map."""
        # Note: Need a separate cursor here since we're running queries in the loop that overwrite this cursor.
        cur = self.conn.cursor()
        cur.execute("SELECT phash_id, hash_id FROM shape_perceptual_hash_map")

        # Move the files back into the queue so that the tree can be rebuilt.
        for phash_id, hash_id in cur:
            phash_result = self.execute(
                "SELECT phash FROM shape_perceptual_hashes WHERE phash_id = :phash_id", {"phash_id": phash_id}
            ).fetchone()
            if not phash_result:
                # This should not happen. Perceptual hashes should always be in the database if there is a phash_id,
                # otherwise we have no idea what perceptual hash it is.
                print(
                    f"ERROR clearing search tree while to get perceptual_hash from phash_id {phash_id}. perceptual_hash not found. Your DB may be corrupt."  # noqa: E501
                )
                continue
            perceptual_hash = phash_result[0]

            file_hash_result = self.execute(
                "SELECT file_hash FROM files WHERE hash_id = :hash_id", {"hash_id": hash_id}
            ).fetchone()
            if not file_hash_result:
                # This should not happen. File hashes should always be in the database if there is a hash_id,
                # otherwise we have no idea what file it is in Hydrus.
                print(
                    f"ERROR clearing search tree while to get file_hash from hash_id {hash_id}. file_hash not found. Your DB may be corrupt."  # noqa: E501
                )
                continue
            file_hash = file_hash_result[0]

            self.add_to_phashed_files_queue(file_hash, perceptual_hash)

        self.execute("DELETE FROM shape_vptree")
        self.execute("DELETE FROM shape_search_cache")
        self.execute("DELETE FROM shape_maintenance_branch_regen")

    def clear_search_cache(self):
        """Clear the search cache for all files."""
        tree = VpTreeManager(self)
        result = self.execute("SELECT hash_id FROM shape_search_cache").fetchall()
        if result:
            hash_ids = [hash_id[0] for hash_id in result]
            tree.reset_search(hash_ids)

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

    def add_to_phashed_files_queue(self, file_hash: str, perceptual_hash: bytes):
        """
        Add a file and its corresponding perceptual hash to the queue to be inserted into the vptree.

        We keep the queue of files to be inserted in the vptree in a separate table to avoid any potential issues
        with assumptions of what needs to exist when/where for vptree operations.

        If the file hash is already in the queue, it will be replaced with the new perceptual hash.
        """
        self.execute(
            "REPLACE INTO phashed_file_queue ( file_hash, phash ) VALUES ( :file_hash, :phash )",
            {"file_hash": file_hash, "phash": perceptual_hash},
        )

    def associate_file_with_perceptual_hash(self, file_hash: str, perceptual_hash: bytes):
        """
        Associate a file with a perceptual hash in the database.
        This will insert the file into the VpTree.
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
        """Get the file hashes of all files that are phashed. This includes the files in the phashed_file_queue."""
        all_phashed_files_query = (
            "SELECT file_hash FROM files "
            "WHERE hash_id IN (SELECT hash_id FROM shape_perceptual_hash_map) "
            "UNION "
            "SELECT file_hash FROM phashed_file_queue"
        )
        all_phashed_files = self.execute(all_phashed_files_query)
        all_phashed_files = [row[0] for row in all_phashed_files]
        return all_phashed_files

    def get_num_phashed_files(self) -> int:
        """Get total number of all files that are phashed.  This includes the files in the phashed_file_queue."""
        query = """
            SELECT COUNT(*) FROM (
                SELECT file_hash FROM files
                WHERE hash_id IN (SELECT hash_id FROM shape_perceptual_hash_map)
                UNION
                SELECT file_hash FROM phashed_file_queue
            )
        """
        cursor = self.execute(query)
        row = cursor.fetchone()
        return row[0] if row else 0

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

            # Create the vptree tables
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
                "CREATE TABLE IF NOT EXISTS shape_vptree ( phash_id INTEGER PRIMARY KEY, parent_id INTEGER, radius INTEGER, inner_id INTEGER, inner_population INTEGER, outer_id INTEGER, outer_population INTEGER )"  # noqa: E501
            )
            # fmt: off
            self.execute(
                "CREATE TABLE IF NOT EXISTS shape_maintenance_branch_regen ( phash_id INTEGER PRIMARY KEY )"
            )  # noqa: E501
            # fmt: on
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

            # Note: Any removed phashes are still nodes in the search tree. The upgrade to 0.13.0 replaces the tree.

            self.execute("UPDATE version SET version = :version", {"version": "0.10.0"})
            # Note: We need to keep re-running get_version so that we can progressively upgrade.
            version = self.get_version()

        if SemanticVersion(version) < SemanticVersion("0.13.0"):
            print_upgrade(version, "0.13.0")

            # The upgrade to 0.10.0 used to delete phashes that became identical to another one, but the files and
            # search tree nodes that used them were left behind. See github issue #77.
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

            # The old search tree has to be deleted because:
            # - It could be damaged by inserting identical phashes or by interrupting inserts or maintenance. Files in
            #   the disconnected parts of the tree were never found by searches. See github issue #80.
            # - The distance between two phashes used to depend on their order so the radii are outdated.
            self.execute("DELETE FROM shape_vptree")
            self.execute("DELETE FROM shape_maintenance_branch_regen")
            chain = [
                phash_id
                for (phash_id,) in self.execute(
                    "SELECT DISTINCT phash_id FROM shape_perceptual_hash_map ORDER BY phash_id"
                )
            ]

            # Only rebuild the search tree in versions <0.14.0. The tree isn't used starting in 0.14.0.
            if SemanticVersion(__version__) <= SemanticVersion("0.13.0"):
                # Link every phash into a single chain instead of inserting them into a new tree to make this less
                # painful time-wise.
                # This shouldn't be slower to search because most videos are not similar at all, so they all have the
                # same distance and the tree is practically a chain anyway.
                # The radius is the max distance so everything is inside it and searches never skip a node.
                MAX_DISTANCE = 101
                parent_id = None
                num_nodes_below = len(chain)
                for phash_id in chain:
                    num_nodes_below -= 1

                    # Add the node to the end of the chain.
                    self.execute(
                        "INSERT INTO shape_vptree ( phash_id, parent_id, radius, inner_id, inner_population, outer_id, outer_population ) VALUES ( :phash_id, :parent_id, :radius, NULL, :inner_population, NULL, 0 )",  # noqa: E501
                        {
                            "phash_id": phash_id,
                            "parent_id": parent_id,
                            "radius": MAX_DISTANCE,
                            "inner_population": num_nodes_below,
                        },
                    )

                    # Link the previous node to it.
                    if parent_id is not None:
                        self.execute(
                            "UPDATE shape_vptree SET inner_id = :phash_id WHERE phash_id = :parent_id",
                            {"phash_id": phash_id, "parent_id": parent_id},
                        )

                    parent_id = phash_id

            # Previous searches could have missed duplicates for the same reasons so search for every file again.
            self.execute("UPDATE shape_search_cache SET searched_distance = NULL")
            if chain:
                print(
                    "[yellow]Previous versions could miss some duplicates. "
                    "All files will automatically be searched again, which may take a while."
                )

            self.execute("UPDATE version SET version = :version", {"version": "0.13.0"})
            # Note: We need to keep re-running get_version so that we can progressively upgrade.
            version = self.get_version()

        if SemanticVersion(version) < SemanticVersion("0.14.0"):
            print_upgrade(version, "0.14.0")

            # The upgrade to 0.7.0 made this table redundant but I forgot to delete it in earlier versions.
            self.execute("DROP TABLE IF EXISTS videos")

            self.execute("UPDATE version SET version = :version", {"version": "0.14.0"})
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
