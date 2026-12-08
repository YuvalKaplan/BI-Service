from datetime import date, datetime
from dataclasses import dataclass
from psycopg.errors import Error
from modules.core.db import db_pool_instance


@dataclass
class SecShareCount:
    """
    The shares outstanding a US filer's 10-Q / 10-K cover page states (dei:EntityCommonStockSharesOutstanding),
    summed over its classes of common stock (modules/sec/share_counts.py) - the SEC's count of
    the whole company, against which FMP's quote and market-cap history are checked.
    """
    cik: str
    accession_number: str
    form_type: str
    filing_date: date
    as_of_date: date | None     # the cover page's date (a few weeks after the period end)
    shares: float               # every class of common stock together
    classes: int                # classes stated (>1: summed, which is the company only when they are worth the same)
    created_at: datetime | None = None
    updated_at: datetime | None = None


def fetch_accessions() -> set[str]:
    """Accession numbers of the stored filings."""
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT accession_number FROM sec_share_count;')
                return {row[0] for row in cur.fetchall()}
    except Error as e:
        raise Exception(f"Error fetching the SEC share-count filings: {e}")


def fetch_latest(since: date) -> dict[str, SecShareCount]:
    """Each CIK's latest filing filed on or after since, keyed by CIK (10 digits, as ticker.cik)."""
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT DISTINCT ON (cik) cik, accession_number, form_type, filing_date, as_of_date, shares, classes "
                    "FROM sec_share_count WHERE filing_date >= %s ORDER BY cik, filing_date DESC, accession_number DESC;",
                    (since,))
                return {r[0]: SecShareCount(*r) for r in cur.fetchall()}
    except Error as e:
        raise Exception(f"Error fetching the SEC share counts: {e}")


def upsert_many(items: list[SecShareCount]) -> None:
    if not items:
        return
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO sec_share_count (cik, accession_number, form_type, filing_date, as_of_date, shares, classes) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s) "
                    "ON CONFLICT (cik, accession_number) DO UPDATE SET form_type = EXCLUDED.form_type, "
                    "filing_date = EXCLUDED.filing_date, as_of_date = EXCLUDED.as_of_date, shares = EXCLUDED.shares, "
                    "classes = EXCLUDED.classes, updated_at = (now() AT TIME ZONE 'utc');",
                    [(i.cik, i.accession_number, i.form_type, i.filing_date, i.as_of_date, i.shares, i.classes) for i in items])
            conn.commit()
    except Error as e:
        raise Exception(f"Error saving SEC share counts: {e}")


def fetch_latest_for_cik(cik: str, since: date) -> SecShareCount | None:
    """The CIK's latest filing filed on or after since."""
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT cik, accession_number, form_type, filing_date, as_of_date, shares, classes FROM sec_share_count "
                    "WHERE cik = %s AND filing_date >= %s ORDER BY filing_date DESC, accession_number DESC LIMIT 1;",
                    (cik, since))
                row = cur.fetchone()
                return SecShareCount(*row) if row else None
    except Error as e:
        raise Exception(f"Error fetching the SEC share count of {cik}: {e}")
