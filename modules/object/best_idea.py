from datetime import date
from typing import List
from psycopg.errors import Error
from psycopg.rows import class_row, dict_row
import pandas as pd
from dataclasses import dataclass, asdict
from modules import config
from modules.core.db import db_pool_instance

# best_idea.benchmark_mode — what each company's benchmark weight is (a fund picks one: strategy.benchmark):
MODE_SELF = 'self'                          # its market-cap weight among the ETF's own holdings
MODE_MARKET = 'market_split'                # its weight in its own part's benchmark where the ETF's region's
                                            # blend is split (US: value / growth; International: developed /
                                            # emerging), else the region's blend. The only external mode (by
                                            # decision, Nov 2026: the blend-only 'full_universe' mode was dropped;
                                            # 'full_value_growth_split' until migration 25).
BENCHMARK_MODES = (MODE_SELF, MODE_MARKET)

@dataclass
class BestIdea:
    provider_etf_id: str
    ticker_id: int
    value_date: date
    etf_weight: float | None
    benchmark_weight: float | None
    delta: float | None
    ranking: int | None
    benchmark_mode: str = 'self'
    part: str | None = None     # a Global ETF's part (US / International), ranked on its own; None for a regional ETF

def df_to_rows(
    best_ideas: pd.DataFrame,
    provider_etf_id: int,
    value_date: date,
    benchmark_mode: str = 'self',
    part: str | None = None,
) -> list[tuple]:
    rows = []
    for rank, (_, row) in enumerate(best_ideas.iterrows(), start=1):
        rows.append((
            provider_etf_id, int(row["ticker_id"]), value_date,
            float(row["etf_weight"]), float(row["benchmark_weight"]), float(row["delta"]),
            rank, benchmark_mode, part,
        ))
    return rows

def insert_bulk(provider_etf_id: int, value_date: date, benchmark_mode: str, rows: list[tuple]) -> None:
    """
    Replaces all best_idea rows for (provider_etf_id, value_date, benchmark_mode) - a Global ETF's
    every part - with `rows`. Deletes first (even if `rows` is empty) so a rerun never leaves stale
    tickers behind that no longer qualify under the current ranking/eligibility logic.
    """
    query = """
        INSERT INTO best_idea
            (provider_etf_id, ticker_id, value_date, etf_weight, benchmark_weight, delta, ranking, benchmark_mode, part)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    """

    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    'DELETE FROM best_idea WHERE provider_etf_id = %s AND value_date = %s AND benchmark_mode = %s',
                    (provider_etf_id, value_date, benchmark_mode),
                )
                if rows:
                    cur.executemany(query, rows)
    except Error as e:
        raise Exception(f"Error inserting Best Ideas in bulk: {e}")


def delete_from(value_date: date) -> int:
    """Deletes every best idea dated on or after value_date (scripts/funds_replay.py regenerates
    them); returns the number of rows deleted."""
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute('DELETE FROM best_idea WHERE value_date >= %s', (value_date,))
                return cur.rowcount
    except Error as e:
        raise Exception(f"Error deleting Best Ideas from {value_date}: {e}")


def fetch_for_etf_date(provider_etf_id: int, value_date: date, benchmark_mode: str, part: str | None = None) -> List[BestIdea]:
    """An ETF's best ideas of one date and mode in rank order - of a Global ETF, one part's."""
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor(row_factory=class_row(BestIdea)) as cur:
                cur.execute(
                    'SELECT * FROM best_idea WHERE provider_etf_id = %s AND value_date = %s AND benchmark_mode = %s '
                    'AND part IS NOT DISTINCT FROM %s ORDER BY ranking;',
                    (provider_etf_id, value_date, benchmark_mode, part),
                )
                return cur.fetchall()
    except Error as e:
        raise Exception(f"Error fetching best ideas for ETF {provider_etf_id} on {value_date}: {e}")


def fetch_for_etfs(etf_value_dates: dict[int, date], benchmark_mode: str) -> List[BestIdea]:
    """Best ideas of each {provider_etf_id: value_date} pair in one benchmark mode."""
    if not etf_value_dates:
        return []
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor(row_factory=class_row(BestIdea)) as cur:
                cur.execute(
                    """
                    SELECT bi.* FROM best_idea bi
                    JOIN unnest(%s::int[], %s::date[]) AS e(provider_etf_id, value_date)
                      ON e.provider_etf_id = bi.provider_etf_id AND e.value_date = bi.value_date
                    WHERE bi.benchmark_mode = %s
                    ORDER BY bi.provider_etf_id, bi.part NULLS FIRST, bi.ranking;
                    """,
                    (list(etf_value_dates.keys()), list(etf_value_dates.values()), benchmark_mode),
                )
                return cur.fetchall()
    except Error as e:
        raise Exception(f"Error fetching best ideas for ETFs: {e}")


def fetch_previous_dates(etf_value_dates: dict[int, date], benchmark_mode: str, look_back_days: int) -> dict[int, date]:
    """{provider_etf_id: the latest value_date of its stored best ideas (benchmark_mode) before
    the given one, within look_back_days} - the previous calculation cycle's."""
    if not etf_value_dates:
        return {}
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT e.provider_etf_id, MAX(bi.value_date)
                    FROM unnest(%s::int[], %s::date[]) AS e(provider_etf_id, value_date)
                    JOIN best_idea bi ON bi.provider_etf_id = e.provider_etf_id AND bi.benchmark_mode = %s
                     AND bi.value_date < e.value_date AND bi.value_date >= e.value_date - %s
                    GROUP BY e.provider_etf_id;
                    """,
                    (list(etf_value_dates.keys()), list(etf_value_dates.values()), benchmark_mode, look_back_days),
                )
                return {etf_id: d for etf_id, d in cur.fetchall()}
    except Error as e:
        raise Exception(f"Error fetching the previous best-idea dates: {e}")


@dataclass
class BestIdeaRanked:
    """One company's aggregate over a fund's ETFs (model_fund._filter_and_aggregate): its score
    (the fund's rank_points summed), best rank, number of ETFs scoring it, largest delta."""
    ticker_id: int
    score: int
    ranking: int
    appearances: int
    max_delta: float
    source_etf_id: int
    all_provider_ids: List[int]

def fetch_all_as_df(as_of_date: date, look_back_days: int) -> pd.DataFrame:
    """
    Load the best ideas of every date within the last look_back_days (inclusive) for all
    benchmark modes, of the ETFs that are active now (an ETF that turned inactive stops feeding
    the funds at once), including ticker attributes needed for per-fund filtering. An ETF can
    have several dates here: model_fund.fund_best_ideas picks each ETF's latest within a fund's
    own look-back.
    Returned DataFrame columns: provider_etf_id, ticker_id, value_date, ranking,
    delta, benchmark_mode, style_type, exchange, country, region, market_class, esg_qualified, name,
    master_ticker_id, market_cap, part, etf_region. etf_region is the region the idea was measured
    in: the ETF's, a Global ETF's part's (so the funds' region buckets take each part as an ETF of
    its region).
    market_cap is the listing's own latest cap within 10 days; funds_update.build_shared_context
    replaces it with the company's cap as of the date for multi-listing companies' masters.
    """
    return _ideas_df(_IDEAS_SQL.format(source="best_idea"), {'date': as_of_date, 'look_back_days': look_back_days})


def rows_as_df(rows: list[tuple], as_of_date: date) -> pd.DataFrame:
    """fetch_all_as_df's DataFrame for best-idea rows not stored (df_to_rows tuples - the
    pre-generation check's dry run, modules/cron/pre_generation.py), with the same ticker
    attributes, market caps and active-ETF filter, as of as_of_date."""
    if not rows:
        return pd.DataFrame()
    cols = list(zip(*rows))
    source = ("(SELECT * FROM unnest(%(etf)s::int[], %(tid)s::int[], %(vd)s::date[], %(rk)s::int[], %(dl)s::float8[], "
              "%(md)s::text[], %(pt)s::text[]) AS r(provider_etf_id, ticker_id, value_date, ranking, delta, benchmark_mode, part))")
    return _ideas_df(_IDEAS_SQL.format(source=source), {
        'date': as_of_date, 'look_back_days': 3650,
        'etf': list(cols[0]), 'tid': list(cols[1]), 'vd': list(cols[2]), 'dl': list(cols[5]),
        'rk': list(cols[6]), 'md': list(cols[7]), 'pt': list(cols[8]),
    })


_IDEAS_SQL = """
        SELECT
            bi.provider_etf_id,
            bi.ticker_id,
            bi.value_date,
            bi.ranking,
            bi.delta,
            bi.benchmark_mode,
            t.style_type,
            t.exchange,
            t.country,
            t.region,
            t.market_class,
            t.esg_qualified,
            t.name,
            t.master_ticker_id,
            tv.market_cap,
            bi.part,
            COALESCE(bi.part, pe.region) AS etf_region
        FROM {source} bi
        JOIN ticker t ON t.id = bi.ticker_id
        JOIN provider_etf pe ON pe.id = bi.provider_etf_id AND pe.status = 'active'
        LEFT JOIN LATERAL (
            SELECT market_cap
            FROM ticker_value
            WHERE ticker_id = bi.ticker_id
              AND value_date BETWEEN %(date)s - %(cap_window_days)s * INTERVAL '1 day' AND %(date)s
            ORDER BY value_date DESC
            LIMIT 1
        ) tv ON TRUE
        WHERE bi.value_date BETWEEN %(date)s - %(look_back_days)s * INTERVAL '1 day' AND %(date)s
          AND t.invalid IS NULL
        ORDER BY bi.provider_etf_id, bi.value_date, bi.part NULLS FIRST, bi.ranking ASC
"""


def _ideas_df(sql: str, params: dict) -> pd.DataFrame:
    try:
        with db_pool_instance.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, {**params, 'cap_window_days': config.FundsUpdate.COMPANY_CAP_WINDOW_DAYS})
                rows = cur.fetchall()
                cols = [desc[0] for desc in cur.description] if cur.description else []
        return pd.DataFrame(rows, columns=cols)
    except Error as e:
        raise Exception(f"Error fetching all best ideas as DataFrame: {e}")
                
