from datetime import date
from typing import List
from psycopg.errors import Error
from psycopg.rows import class_row, dict_row
import pandas as pd
from dataclasses import dataclass, asdict
from modules.core.db import db_pool_instance

@dataclass
class TickerValue:
    ticker_id: int
    value_date: date
    stock_price: float | None
    market_cap: float | None

def ticker_values_to_df(values: list[TickerValue]) -> pd.DataFrame:
    df = pd.DataFrame(asdict(v) for v in values)

    return (
        df
        .dropna(subset=["ticker_id", "stock_price", "market_cap"])
        .query("stock_price > 0 and market_cap > 0")
    )


def fetch_latest_market_caps_within_window(ticker_ids: List[int], as_of_date: date, days: int) -> List[TickerValue]:
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor(row_factory=class_row(TickerValue)) as cur:
                query = """
                    SELECT DISTINCT ON (ticker_id) ticker_id, value_date, stock_price, market_cap
                    FROM ticker_value
                    WHERE ticker_id = ANY(%s)
                      AND value_date >= %s - (%s * INTERVAL '1 day')
                      AND value_date <= %s + (%s * INTERVAL '1 day')
                      AND market_cap IS NOT NULL
                    ORDER BY ticker_id, value_date DESC;
                """
                cur.execute(query, (ticker_ids, as_of_date, days, as_of_date, days))
                return cur.fetchall()
    except Error as e:
        raise Exception(f"Error fetching latest market caps within window: {e}")


def fetch_latest_values(ticker_ids: List[int]) -> dict[int, tuple[date, float]]:
    """Latest known (value_date, market_cap) per ticker id, with no date window."""
    if not ticker_ids:
        return {}
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT DISTINCT ON (ticker_id) ticker_id, value_date, market_cap
                    FROM ticker_value
                    WHERE ticker_id = ANY(%s) AND market_cap IS NOT NULL
                    ORDER BY ticker_id, value_date DESC;
                """, (ticker_ids,))
                return {row[0]: (row[1], row[2]) for row in cur.fetchall()}
    except Error as e:
        raise Exception(f"Error fetching latest values: {e}")


def fetch_latest_prices_since(start: date) -> dict[int, tuple[date, float]]:
    """Every ticker's latest (value_date, stock_price) on or after `start` - the price in the
    listing's own quote currency (as FMP quotes it: pence for GBp lines). One query."""
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT DISTINCT ON (ticker_id) ticker_id, value_date, stock_price
                    FROM ticker_value
                    WHERE value_date >= %s AND stock_price > 0
                    ORDER BY ticker_id, value_date DESC;
                """, (start,))
                return {row[0]: (row[1], row[2]) for row in cur.fetchall()}
    except Error as e:
        raise Exception(f"Error fetching latest prices: {e}")


def fetch_latest_market_caps(ticker_ids: List[int]) -> dict[int, float]:
    """Latest known market cap per ticker id, with no date window — used for master-ticker
    election and company market cap refresh, where siblings may have staggered price-refresh
    dates and we always want whatever is most recently on record for each."""
    return {tid: cap for tid, (_d, cap) in fetch_latest_values(ticker_ids).items()}


def fetch_market_caps_between(ticker_ids: List[int], start: date, end: date) -> dict[int, dict[date, float]]:
    """{ticker_id: {value_date: market_cap}} for every stored value in [start, end]."""
    if not ticker_ids:
        return {}
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT ticker_id, value_date, market_cap
                    FROM ticker_value
                    WHERE ticker_id = ANY(%s) AND market_cap IS NOT NULL
                      AND value_date BETWEEN %s AND %s;
                """, (ticker_ids, start, end))
                out: dict[int, dict[date, float]] = {}
                for tid, d, cap in cur.fetchall():
                    out.setdefault(tid, {})[d] = cap
                return out
    except Error as e:
        raise Exception(f"Error fetching market caps between {start} and {end}: {e}")


def fetch_price_and_cap_series_between(ticker_ids: List[int], start: date, end: date) -> dict[int, tuple[dict[date, float], dict[date, float]]]:
    """{ticker_id: ({value_date: market_cap}, {value_date: stock_price})} for every stored value in [start, end]."""
    if not ticker_ids:
        return {}
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT ticker_id, value_date, market_cap, stock_price
                    FROM ticker_value
                    WHERE ticker_id = ANY(%s) AND market_cap IS NOT NULL
                      AND value_date BETWEEN %s AND %s;
                """, (ticker_ids, start, end))
                out: dict[int, tuple[dict[date, float], dict[date, float]]] = {}
                for tid, d, cap, price in cur.fetchall():
                    caps, prices = out.setdefault(tid, ({}, {}))
                    caps[d] = cap
                    if price:
                        prices[d] = price
                return out
    except Error as e:
        raise Exception(f"Error fetching price and market cap series between {start} and {end}: {e}")


def fetch_values_for_ticker(ticker_id: int, start: date, end: date) -> List[TickerValue]:
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor(row_factory=class_row(TickerValue)) as cur:
                cur.execute("""
                    SELECT ticker_id, value_date, stock_price, market_cap
                    FROM ticker_value
                    WHERE ticker_id = %s AND value_date BETWEEN %s AND %s
                    ORDER BY value_date;
                """, (ticker_id, start, end))
                return cur.fetchall()
    except Error as e:
        raise Exception(f"Error fetching ticker_value rows for ticker_id {ticker_id}: {e}")


def fetch_latest_value_date(ticker_id: int) -> date | None:
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT MAX(value_date) FROM ticker_value WHERE ticker_id = %s;", (ticker_id,))
                row = cur.fetchone()
                return row[0] if row else None
    except Error as e:
        raise Exception(f"Error fetching latest value_date for ticker_id {ticker_id}: {e}")


def replace_range(ticker_id: int, start: date, end: date, items: List[TickerValue], dry_run: bool = False) -> None:
    """Deletes existing rows for `ticker_id` in [start, end] and bulk-inserts `items` in their
    place, as a single transaction so the range is never left partially cleared. With
    dry_run=True, runs the same statements but rolls back instead of committing."""
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM ticker_value WHERE ticker_id = %s AND value_date BETWEEN %s AND %s;",
                    (ticker_id, start, end),
                )
                if items:
                    cur.executemany("""
                        INSERT INTO ticker_value (ticker_id, value_date, stock_price, market_cap)
                        VALUES (%s, %s, %s, %s);
                    """, [(i.ticker_id, i.value_date, i.stock_price, i.market_cap) for i in items])
            if dry_run:
                conn.rollback()
            else:
                conn.commit()
    except Error as e:
        raise Exception(f"Error replacing ticker_value range for ticker_id {ticker_id}: {e}")


def upsert(item: TickerValue) -> None:
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                query = """
                    INSERT INTO ticker_value (ticker_id, value_date, stock_price, market_cap)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (ticker_id, value_date)
                    DO UPDATE
                    SET
                        stock_price = EXCLUDED.stock_price,
                        market_cap  = EXCLUDED.market_cap
                    WHERE ticker_value.stock_price IS DISTINCT FROM EXCLUDED.stock_price
                    OR ticker_value.market_cap  IS DISTINCT FROM EXCLUDED.market_cap;
                """
                cur.execute(query, (item.ticker_id, item.value_date, item.stock_price, item.market_cap))

    except Error as e:
        raise Exception(f"Error inserting the Batch item into the DB: {e}")

def upsert_bulk(items: List[TickerValue]) -> None:
    if not items:
        return

    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:

                insert_sql = """
                    INSERT INTO ticker_value (
                        ticker_id,
                        value_date,
                        stock_price,
                        market_cap
                    )
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (ticker_id, value_date)
                    DO UPDATE SET
                        stock_price = EXCLUDED.stock_price,
                        market_cap = EXCLUDED.market_cap;
                """

                insert_values = [
                    (i.ticker_id, i.value_date, i.stock_price, i.market_cap)
                    for i in items
                ]

                cur.executemany(insert_sql, insert_values)

            conn.commit()

    except Error as e:
        raise Exception(f"Error inserting ticker values in DB: {e}")