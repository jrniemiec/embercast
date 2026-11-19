-- Views and macros over the archive, for the duckdb command line:
--
--   make duck                                  interactive, with all of this loaded
--   make sql Q="FROM mentions('quake') LIMIT 10"
--   duckdb -init archive/queries/init.sql      the same, by hand
--
-- Run from the repo root: the paths are paths.archive_dir's default. A view
-- stores the query, not the data, so it always sees the files as they are.

-- Every archived post, with dt (the UTC publish day) from the directory name.
--
-- Duplicates are dropped here, at query time, until compaction exists to drop
-- them on disk: a reader that stops without a clean shutdown re-sends up to
-- checkpoint_every of posts on restart (at-least-once). A copy has the same
-- uri and created_at; the first one published is kept. A post deleted and
-- re-created under the same uri, as some clients do to edit, has a new
-- created_at and stays as a second version. Querying the files directly
-- (FROM 'local/data/archive/...') still sees the duplicates.
CREATE VIEW posts AS
  SELECT * FROM read_parquet('local/data/archive/bsky_posts/*/*.parquet', hive_partitioning = true, union_by_name = true)
  QUALIFY row_number() OVER (PARTITION BY uri, created_at ORDER BY published_at) = 1;

-- Every archived English Wikipedia edit, with dt; bots and non-articles
-- included. What wikiwatch will count: WHERE namespace = 0 AND NOT bot.
-- Duplicates are dropped as in posts: an edit's id (recentchanges id) is
-- unique within its wiki, and the first copy published is kept.
CREATE VIEW edits AS
  SELECT * FROM read_parquet('local/data/archive/wiki_edits/*/*.parquet', hive_partitioning = true)
  QUALIFY row_number() OVER (PARTITION BY wiki, id ORDER BY published_at) = 1;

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
