# Theory

![Hydrus Video Deduplicator High Level Diagram](img/hvd_high_level_diagram.drawio.svg)

1. First, video files are perceptually hashed. These perceptual hashes are cached in a local database.

1. Then, each new video is compared to every other video in the database. A search cache keeps track of which videos have already been searched for, so they aren't searched for again.

1. Finally, video pairs that exceed a given similarity threshold
will be marked as potential duplicates in Hydrus via the Hydrus Client API.
