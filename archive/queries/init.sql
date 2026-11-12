-- Views and macros over the archive, for the duckdb command line:
--
--   make duck                                  interactive, with all of this loaded
--   make sql Q="FROM mentions('quake') LIMIT 10"
--   duckdb -init archive/queries/init.sql      the same, by hand
--
-- Run from the repo root: the paths are paths.archive_dir's default. A view
-- stores the query, not the data, so it always sees the files as they are.

-- Every archived post, with dt (the UTC publish day) from the directory name.
CREATE VIEW posts AS
  SELECT * FROM read_parquet('local/data/archive/bsky_posts/*/*.parquet', hive_partitioning = true);

-- Posts containing word as a whole word, any case, newest first.
--   FROM mentions('earthquake') LIMIT 20
--   FROM mentions('(quake|tsunami)')          a regex works too
CREATE MACRO mentions(word) AS TABLE
  SELECT created_at, author, text, uri
  FROM posts
  WHERE regexp_matches(text, '(?i)\b' || word || '\b')
  ORDER BY created_at DESC;

-- How many posts per hour mention word, oldest first.
--   FROM per_hour('earthquake')
CREATE MACRO per_hour(word) AS TABLE
  SELECT date_trunc('hour', created_at) AS hour, count(*) AS posts
  FROM posts
  WHERE regexp_matches(text, '(?i)\b' || word || '\b')
  GROUP BY ALL
  ORDER BY ALL;

-- The post's page on bsky.app, from its at:// URI and author DID.
--   SELECT url(uri, author), text FROM mentions('earthquake') LIMIT 5
CREATE MACRO url(uri, author) AS
  'https://bsky.app/profile/' || author || '/post/' || split_part(uri, '/', -1);
