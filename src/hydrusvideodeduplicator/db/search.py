from __future__ import annotations

from typing import TYPE_CHECKING

from hvdaccelerators import vpdq

if TYPE_CHECKING:
    from hydrusvideodeduplicator.db import DedupeDB

# Two frames are the same if fewer than this many of their 256 bits are different.
FRAME_DISTANCE_TOLERANCE = 31


def fix_vpdq_similarity(similarity: float) -> int:
    """Turn [100.0, 0.0] similarity to [1, 101]. This is the searched_distance that's stored in the search cache."""
    result = (100 - int(similarity)) + 1
    assert result > 0
    return result


class VideoSearcher:
    """
    Search for similar videos by comparing a video to every video in the database.

    Note: The perceptual hashes are only loaded once so files added to the database afterwards won't be found.
    """

    def __init__(self, db: DedupeDB.DedupeDb):
        self.db = db
        rows = self.db.execute(
            "SELECT phash_id, phash FROM shape_perceptual_hashes WHERE LENGTH(phash) % 32 = 0 ORDER BY phash_id"
        ).fetchall()
        self._phash_ids = [phash_id for phash_id, _ in rows]
        self._searcher = vpdq.VpdqSearcher([phash for _, phash in rows])

    def search_file(self, hash_id: int, similarity_threshold: float) -> list[int]:
        """Get the hash ids of every other file that is at least as similar as the threshold, from [0.0, 100.0]."""
        phash_id = self.db.get_phash_id_from_hash_id(hash_id)
        assert phash_id is not None
        phash = self.db.get_phash(phash_id)
        assert phash is not None

        similar_hash_ids = []
        for index, _ in self._searcher.search(phash, FRAME_DISTANCE_TOLERANCE, int(similarity_threshold)):
            # Files can have identical perceptual hashes, so there can be more than one file for each.
            similar_hash_ids.extend(
                similar_hash_id
                for (similar_hash_id,) in self.db.execute(
                    "SELECT hash_id FROM shape_perceptual_hash_map WHERE phash_id = :phash_id",
                    {"phash_id": self._phash_ids[index]},
                )
                if similar_hash_id != hash_id
            )
        return similar_hash_ids
