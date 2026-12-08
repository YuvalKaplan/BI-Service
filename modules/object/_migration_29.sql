-- Migration 29 (Dec 2026): two-week smoothing replaces the keep score as the only sell rule for every
-- fund. A holding is kept while it is on its bucket's top list or the average of its score now and at
-- the previous recalculation reaches the bucket's cutoff score; the keep score setting is retired.
-- Apply to dev, then prod (the code no longer reads strategy.keep_score - it is ignored until then).

BEGIN;

UPDATE fund
SET strategy = strategy - 'keep_score'
WHERE strategy ? 'keep_score';

COMMIT;
