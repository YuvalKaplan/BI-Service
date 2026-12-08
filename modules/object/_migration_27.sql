-- Migration 27 (Dec 2026): the keep score replaces the rank buffer, the score margin and the
-- staggered halves. Every fund keeps a holding while its score is at least strategy.keep_score
-- (one share, or two alternating by run week) x its bucket's cutoff score.
-- Apply to dev, then prod (after deploying the code that no longer reads fund_holding.half).

BEGIN;

-- The staggered halves are gone.
ALTER TABLE fund_holding DROP CONSTRAINT IF EXISTS fund_holding_half_check;
ALTER TABLE fund_holding DROP COLUMN IF EXISTS half;

-- Every fund: drop the retired settings.
UPDATE fund
SET strategy = strategy - 'keep_buffer' - 'keep_margin' - 'staggered'
WHERE strategy ?| array['keep_buffer', 'keep_margin', 'staggered'];

-- Fund 11: a keep score alternating 90% / 80% by week, recalculated weekly (it ran weekly as a
-- staggered fund on a 14-day period).
UPDATE fund
SET strategy = strategy || '{"keep_score": [0.9, 0.8], "recalc_frequency_days": 7}'::jsonb
WHERE id = 11;

COMMIT;
