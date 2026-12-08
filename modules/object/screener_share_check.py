from datetime import date, datetime
from dataclasses import dataclass
from psycopg.errors import Error
from modules.core.db import db_pool_instance

SEC = 'sec'                 # decided_by: the SEC cover page's count agrees with one side
FINANCIALS = 'financials'   # ... FMP's quarterly financials do


@dataclass
class ScreenerShareCheck:
    """
    A screened company whose market cap in the screen (FMP's live quote) and in our stored history
    differ by config.ShareCheck.UNCONFIRMED_FACTOR or more (modules/ticker/share_check.py), and
    which source decided it - None: unconfirmed, the company is left out of best ideas.
    """
    screen_date: date
    ticker_id: int                      # the company's master listing at check time
    quote_cap: float                    # USD, the screen's
    stored_cap: float                   # USD, ticker_value on the screen date
    decided_by: str | None = None       # SEC | FINANCIALS | None (unconfirmed)
    verified_shares: float | None = None  # the share count the check verified (the quote's), when it was the quote's side
    created_at: datetime | None = None
    updated_at: datetime | None = None


def replace_for_date(screen_date: date, items: list[ScreenerShareCheck]) -> None:
    """The screen date's rows become items (a re-run replaces them)."""
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute('DELETE FROM screener_share_check WHERE screen_date = %s;', (screen_date,))
                cur.executemany(
                    "INSERT INTO screener_share_check (screen_date, ticker_id, quote_cap, stored_cap, decided_by, verified_shares) "
                    "VALUES (%s, %s, %s, %s, %s, %s);",
                    [(i.screen_date, i.ticker_id, i.quote_cap, i.stored_cap, i.decided_by, i.verified_shares) for i in items])
            conn.commit()
    except Error as e:
        raise Exception(f"Error saving the share-count check of {screen_date}: {e}")


def fetch_unconfirmed(as_of: date, max_age_days: int) -> dict[int, ScreenerShareCheck]:
    """The unconfirmed companies of the latest stored screen on or before as_of (no older than
    max_age_days), keyed by their current master id. A screen with no gap has no rows, so the
    screen's date - not the latest row's - picks the check."""
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COALESCE(t.master_ticker_id, t.id), c.screen_date, c.ticker_id, c.quote_cap, c.stored_cap "
                    "FROM screener_share_check c JOIN ticker t ON t.id = c.ticker_id "
                    "WHERE c.decided_by IS NULL AND c.screen_date = ("
                    "  SELECT max(screen_date) FROM screener_listing WHERE screen_date <= %s AND screen_date > %s::date - %s);",
                    (as_of, as_of, max_age_days))
                return {r[0]: ScreenerShareCheck(*r[1:]) for r in cur.fetchall()}
    except Error as e:
        raise Exception(f"Error fetching the unconfirmed share counts: {e}")
