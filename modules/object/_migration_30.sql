-- Migration 30 (Dec 2026): new ETFs join the pool only quarterly, with the market split.
-- provider_etf.admitted_on = the generation day of the latest quarterly pool the ETF was in; the pool
-- is the ETFs carrying the latest date. The current quarter's pool is every ETF active now or that
-- fed best ideas this quarter (one out only for a late feed can come back).
-- Apply together with the code's deploy, between two cron runs: the old code can't read the new
-- column, the new code can't write without it.

BEGIN;

ALTER TABLE provider_etf ADD COLUMN admitted_on date;

UPDATE provider_etf pe
SET admitted_on = DATE '2026-12-09'
WHERE pe.status = 'active'
   OR EXISTS (SELECT 1 FROM best_idea bi WHERE bi.provider_etf_id = pe.id AND bi.value_date >= DATE '2026-10-01');

COMMIT;
