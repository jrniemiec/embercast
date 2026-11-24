-- The llm_calls view, kept out of init.sql until the table has files:
-- DuckDB refuses a view over a glob that matches nothing, and .read stops at
-- the first error, which would break every other view. Move it into init.sql
-- once local/data/archive/llm_calls/ has a file.
--
--   duckdb -init archive/queries/init.sql -c ".read archive/queries/calls.sql" -c "FROM calls LIMIT 5"

-- Every LLM call, with dt: input, raw output, model, prompt version,
-- tokens, env (the calling process's -env; empty before 2026-11-24, when
-- only prod made calls: env = 'prod' OR env IS NULL OR env = '' for prod). No duplicates to drop: a call is published once. Cost is tokens
-- times the model's price, e.g. for gpt-4o-mini ($0.15 in, $0.60 out per
-- million tokens):
--   SELECT dt, model, count(*), sum(tokens_in*0.15 + tokens_out*0.60)/1e6 AS usd FROM calls GROUP BY ALL
CREATE VIEW calls AS
  SELECT * FROM read_parquet('local/data/archive/llm_calls/*/*.parquet', hive_partitioning = true, union_by_name = true);
