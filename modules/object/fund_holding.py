from datetime import date
from typing import List
from psycopg.errors import Error
from psycopg.rows import class_row
from modules.core.db import db_pool_instance
from modules.calc.model_fund import FundHolding  # noqa: F401

def fetch_funds_holdings(fund_id: int, eval_date: date) -> List[FundHolding]:
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor(row_factory=class_row(FundHolding)) as cur:
                cur.execute("""
                    SELECT fund_id, ticker_id, holding_date, ranking, score, source_etf_id, max_delta, weight
                    FROM fund_holding
                    WHERE fund_id = %s
                      AND holding_date = (
                          SELECT MAX(holding_date)
                          FROM fund_holding
                          WHERE fund_id = %s
                            AND holding_date <= %s
                      );
                """, (fund_id, fund_id, eval_date))
                items = cur.fetchall()
        return items
    except Error as e:
        raise Exception(f"Error fetching the Fund Holdings from the DB: {e}")


def fetch_held_companies() -> dict[int, list[str]]:
    """{company (current master) ticker_id: the names of the active funds holding it} over each
    active fund's latest holdings - the data alerts flag a company a fund holds first."""
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT DISTINCT COALESCE(t.master_ticker_id, t.id), f.name
                    FROM fund f
                    JOIN fund_holding fh ON fh.fund_id = f.id
                     AND fh.holding_date = (SELECT MAX(holding_date) FROM fund_holding WHERE fund_id = f.id)
                    JOIN ticker t ON t.id = fh.ticker_id
                    WHERE f.active
                    ORDER BY 2;
                """)
                out: dict[int, list[str]] = {}
                for cid, name in cur.fetchall():
                    out.setdefault(cid, []).append(name)
                return out
    except Error as e:
        raise Exception(f"Error fetching the funds' held companies: {e}")


def fetch_first_holding_date(fund_id: int) -> date | None:
    """The fund's inception date: its earliest fund_holding date."""
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT MIN(holding_date) FROM fund_holding WHERE fund_id = %s;", (fund_id,))
                row = cur.fetchone()
                return row[0] if row else None
    except Error as e:
        raise Exception(f"Error fetching first holding date for fund {fund_id}: {e}")


def delete_all_for_fund(fund_id: int) -> None:
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM fund_holding WHERE fund_id = %s;", (fund_id,))
            conn.commit()
    except Error as e:
        raise Exception(f"Error deleting fund holdings for fund {fund_id}: {e}")


def insert_fund_holding(items: List[FundHolding]) -> None:
    if not items:
        return

    fund_id = items[0].fund_id
    holding_date = items[0].holding_date

    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    DELETE FROM fund_holding
                    WHERE fund_id = %s AND holding_date = %s;
                """, (fund_id, holding_date))

                cur.executemany("""
                    INSERT INTO fund_holding (
                        fund_id, ticker_id, holding_date, ranking, score, source_etf_id, max_delta, weight
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
                """, [(i.fund_id, i.ticker_id, i.holding_date, i.ranking, i.score, i.source_etf_id, i.max_delta, i.weight)
                      for i in items])

            conn.commit()

    except Error as e:
        raise Exception(f"Error replacing fund holdings in DB: {e}")