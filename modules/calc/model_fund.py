import log
import pandas as pd
from datetime import date, timedelta
from typing import Any, List, Literal, Optional, cast
from dataclasses import dataclass, field
import math
from pydantic import BaseModel, Field, field_validator, model_validator
from modules import config
from modules.core.text_format import table
from modules.object import benchmark_split, best_idea, ticker
from modules.ticker import company


# ── Shared strategy models ──────────────────────────────────────────────────

class Cap(BaseModel):
    name: str

# A split taken from the market: each bucket's share of the float-adjusted total of our own
# benchmarks, recalculated quarterly (modules/cron/market_split.py, benchmark_split).
MARKET = 'market'

class Style(BaseModel):
    name: str
    value: Optional[int] = None
    growth: Optional[int] = None
    # 'market': a blend split into growth / value by the US style benchmarks' float-adjusted
    # shares (US buckets only - International has no style split). Exclusive with value / growth.
    split: Optional[Literal['market']] = None

    @model_validator(mode='after')
    def _one_split(self) -> 'Style':
        if self.split is not None and (self.value is not None or self.growth is not None):
            raise ValueError("style: give either value / growth percentages or split 'market', not both")
        if self.split is not None and self.name not in ('blend', 'core'):
            raise ValueError(f"style: split 'market' needs a blend style, not {self.name!r}")
        return self

class RegionSplit(BaseModel):
    # Percent of the fund's holdings per region, keyed by ticker.region value. Unknown keys are
    # rejected so a misspelt split can't silently turn into "no region filter".
    model_config = {'extra': 'forbid'}
    US: Optional[int] = None
    International: Optional[int] = None

class InternationalSplit(BaseModel):
    # Percent of the International holdings per market, keyed by ticker.market_class value.
    model_config = {'extra': 'forbid'}
    developed: int
    emerging: int

class Region(BaseModel):
    name: str
    # Fixed US / International percentages, or 'market': the US and International benchmarks'
    # float-adjusted shares in force on the rebalancing date (modules/cron/market_split.py).
    split: Optional[RegionSplit | Literal['market']] = None
    # The International holdings (of a region split, or of an International fund) divided by market:
    # fixed developed / emerging percentages, or 'market': the International developed and emerging
    # benchmarks' float-adjusted shares in force on the rebalancing date.
    international: Optional[InternationalSplit | Literal['market']] = None

class Strategy(BaseModel):
    allocation: str
    allocation_rebalance: str = config.FundStrategy.ALLOCATION_REBALANCE  # 'none' | 'on_change' | 'full'
    holdings: int
    cap: Cap
    style: Style
    region: Optional[Region] = None
    thematic: Optional[str] = None
    benchmarks: Optional[list[str]] = None
    provider_etfs: Optional[list[int]] = None
    exchanges: Optional[list[str]] = None
    esg_only: bool = config.FundStrategy.ESG_ONLY
    # Points a company earns from each ETF by its rank there (index = rank - 1; ranks beyond the
    # list earn none), summed across the ETFs into its score - the selection's order. The halving
    # scale makes rank 1 worth two rank 2s, four rank 3s, ... (consensus over a single conviction).
    rank_points: list[int] = Field(default_factory=lambda: list(config.FundStrategy.RANK_POINTS))
    # Which best ideas the fund draws on (best_idea.benchmark_mode): the market — 'market_split'
    # (best_idea.MODE_MARKET: each company against its own part's benchmark - US value / growth,
    # International developed / emerging - else its region's blend) — or 'self' (the ETF's own holdings,
    # market-cap weighted). The fund's style and market settings (filter / split) only decide what it
    # buys; the company's own style / market class picks its benchmark.
    benchmark: Literal['market_split', 'self'] = config.FundStrategy.BENCHMARK
    recalc_frequency_days: int = config.FundStrategy.RECALC_FREQUENCY_DAYS
    # A holding is kept while it's within the top ceil(target x keep_buffer) of its bucket by score:
    # 1.0 holds exactly each bucket's top list (a name below the cutoff is sold at once), 1.25 lets it
    # slip a quarter of the bucket's places first.
    keep_buffer: float = config.FundStrategy.KEEP_BUFFER
    # A score margin on top of the rank buffer: a holding is also kept while its score is at least
    # keep_margin x its bucket's cutoff score (the score of its target-th idea), so it isn't sold
    # over a reshuffle of a few points among names scored alike, and is sold once its support has
    # really fallen away. None = off. 0.90 with keep_buffer 1.0: the margin alone.
    keep_margin: Optional[float] = config.FundStrategy.KEEP_MARGIN
    # Staggered rebalancing: the holdings are split into two halves (FundHolding.half) reviewed on
    # alternate runs. The fund runs every recalc_frequency_days / 2 and each holding is reviewed every
    # recalc_frequency_days, on its half's turn (review_half); new ideas can enter at every run.
    staggered: bool = False

    @field_validator('keep_buffer')
    @classmethod
    def _buffer_at_least_one(cls, v: float) -> float:
        if v < 1.0:
            raise ValueError(f"keep_buffer must be at least 1.0: {v}")
        return v

    @field_validator('keep_margin')
    @classmethod
    def _margin_a_share(cls, v: float | None) -> float | None:
        if v is not None and not 0 < v <= 1:
            raise ValueError(f"keep_margin must be in (0, 1]: {v}")
        return v

    @model_validator(mode='after')
    def _staggered_in_whole_weeks(self) -> 'Strategy':
        if self.staggered and (self.recalc_frequency_days < 14 or self.recalc_frequency_days % 14):
            raise ValueError(f"a staggered fund needs recalc_frequency_days in whole two-week steps: {self.recalc_frequency_days}")
        return self

    @property
    def run_interval_days(self) -> int:
        """How often the fund runs: every recalc_frequency_days, or every half of it when staggered."""
        return self.recalc_frequency_days // 2 if self.staggered else self.recalc_frequency_days

    @field_validator('rank_points')
    @classmethod
    def _points_decrease(cls, v: list[int]) -> list[int]:
        if not v or any(p <= 0 for p in v) or any(a < b for a, b in zip(v, v[1:])):
            raise ValueError(f"rank_points must be positive and non-increasing: {v}")
        return v

def getStrategyFromJson(data: dict) -> Strategy:
    return Strategy.model_validate(data)


# ── Shared dataclasses ───────────────────────────────────────────────────────

@dataclass
class FundProtocol:
    id: int
    name: str
    strategy: dict

def to_fund_protocol(f: Any) -> FundProtocol:
    """Convert any Fund dataclass (live or BT) to a FundProtocol."""
    return FundProtocol(id=f.id, name=f.name, strategy=f.strategy)


@dataclass
class FundHolding:
    fund_id: int
    ticker_id: int
    holding_date: date
    ranking: int                    # the company's best rank in any ETF on the holding date
    source_etf_id: int
    max_delta: float | None
    weight: float | None = None
    score: int | None = None        # its consensus score (Strategy.rank_points) on the holding date
    half: int | None = None         # a staggered fund's half (0 / 1) the holding is reviewed with; None otherwise


@dataclass
class FundHoldingChange:
    fund_id: int
    ticker_id: int
    change_date: date
    direction: str
    ranking: int | None = None
    score: int | None = None
    appearances: int | None = None
    max_delta: float | None = None
    top_delta_provider_etf_id: int | None = None
    all_provider_etf_ids: list[int] | None = None
    reason: str | None = None


@dataclass
class FundChangesResult:
    fund: FundProtocol
    holdings: List[FundHolding]
    changes: List[FundHoldingChange]
    # The companies that could enter or leave the fund this run: every idea eligible for it (its
    # filters passed, scored) and its holdings - the data alerts worth the manager's time
    candidates: set[int] = field(default_factory=set)


# ── Constants ────────────────────────────────────────────────────────────────


# ── Helpers ──────────────────────────────────────────────────────────────────

def results_to_string(results: FundChangesResult, include_header: bool = True, include_holdings: bool = True) -> str:
    """The fund's buys and sells, then its holdings, each a table (text_format.table; the cron
    email renders them as HTML tables), blocks separated by a blank line."""
    all_ids: list[int] = list({
        *{h.ticker_id for h in results.holdings},
        *{ch.ticker_id for ch in results.changes},
    })
    tickers = ticker.fetch_by_ids(all_ids)
    ticker_by_id = {t.id: t for t in tickers}

    def symbol_name(ticker_id: int) -> list[str]:
        t = ticker_by_id.get(ticker_id)
        return [t.symbol, t.name] if t else [str(ticker_id), "-"]

    blocks: list[str] = [results.fund.name] if include_header else []

    for direction in ('buy', 'sell'):
        changes = [ch for ch in results.changes if ch.direction == direction]
        if not changes:
            blocks.append(f"{direction.capitalize()}: none")
            continue
        blocks.append(f"{direction.capitalize()} ({len(changes)})\n" + table(
            ["Score", "Rank", "Appearances", "Symbol", "Name"],
            [[ch.score or "-", ch.ranking or "-", ch.appearances or "-", *symbol_name(ch.ticker_id)] for ch in changes],
        ))

    if include_holdings:
        # Weight, then the selection's order (score, then delta): with equal weights the weight
        # alone leaves the holdings in storage order.
        holdings = sorted(results.holdings, key=lambda h: (-(h.weight or 0), -(h.score or 0), -(h.max_delta or 0)))
        blocks.append(f"Holdings ({len(holdings)})\n" + table(
            ["Percent", "Symbol", "Name"],
            [[f"{h.weight * 100:.2f}%" if h.weight is not None else "-", *symbol_name(h.ticker_id)] for h in holdings],
        ))

    return "\n\n".join(blocks)


# ── Core computation ─────────────────────────────────────────────────────────

def resolve_canonical_ticker_ids(df: pd.DataFrame) -> pd.DataFrame:
    """
    Adds a `canonical_ticker_id` column = COALESCE(master_ticker_id, ticker_id). Share-class/
    cross-listing grouping is no longer computed here — it's done once, persistently, by
    modules.ticker.master.sync_master_tickers() (CIK match, falling back to normalized-name
    match for tickers with no CIK, plus modules.ticker.identity evidence) and stored on
    ticker.master_ticker_id — the company's primary listing, which market-cap moves never change. Tickers with no master keep canonical_ticker_id == ticker_id.
    """
    if df.empty or 'master_ticker_id' not in df.columns:
        return df.assign(canonical_ticker_id=df['ticker_id'])
    # A mixed None/int DB column comes back from pandas as float64 with NaN standing in for
    # None — and NaN is truthy in Python, so `m or t` would wrongly keep NaN instead of falling
    # back to t. pd.isna() is the dtype-safe way to detect "no master" here (this also sidesteps
    # pandas' fillna-downcast FutureWarning on a mixed-dtype object column).
    canonical = [t if pd.isna(m) else m for m, t in zip(df['master_ticker_id'], df['ticker_id'])]
    return df.assign(canonical_ticker_id=pd.array(canonical, dtype='int64'))


def fund_best_ideas(all_best_ideas_df: pd.DataFrame, strategy: Strategy, as_of_date: date) -> pd.DataFrame:
    """
    The best ideas a fund draws on: its benchmark mode, from each ETF's latest date within the
    fund's look-back (recalc_frequency_days, inclusive). Every ETF contributes one set of best
    ideas and all count equally - a newer file doesn't outrank another ETF's view of a company.
    """
    df = all_best_ideas_df[all_best_ideas_df['benchmark_mode'] == strategy.benchmark]
    df = df[df['value_date'] >= as_of_date - timedelta(days=strategy.recalc_frequency_days)]
    return df[df['value_date'] == df.groupby('provider_etf_id')['value_date'].transform('max')]


def large_cap_mask(df: pd.DataFrame) -> pd.Series:
    """Rows whose company is large cap: its whole cap at or above its region's cutoff
    (large_cap_min) with at least config.IndexFunds.MIN_FLOAT_FACTOR floating (float_factor; unknown
    passes) - index_funds.passes_large, as the benchmarks apply it. Both columns are added by
    funds_update.build_shared_context."""
    float_ok = df['float_factor'].isna() | (pd.to_numeric(df['float_factor'], errors='coerce') >= config.IndexFunds.MIN_FLOAT_FACTOR)
    return (pd.to_numeric(df['market_cap'], errors='coerce') >= pd.to_numeric(df['large_cap_min'], errors='coerce')) & float_ok


def _eligibility_masks(
    df: pd.DataFrame,
    provider_etf_ids: list[int],
    style_type: str | None,
    cap_type: str,
    country_type: str,
    exchanges: list[str],
    esg_only: bool,
    held_ticker_ids: set[int] | None = None,
    market_class: str | None = None,
) -> dict[str, pd.Series]:
    """
    The fund-configuration filters applied to the best-ideas DataFrame, one named boolean mask
    per criterion (a row is eligible when all are True). Kept separate so the methodology
    report can say which filter excluded a row, using exactly the logic the selection uses.
    market_class: a market bucket's ('developed' | 'emerging' - the company's ticker.market_class).
    """
    key = 'canonical_ticker_id'
    etf_set = set(provider_etf_ids)
    all_true = pd.Series(True, index=df.index)
    masks: dict[str, pd.Series] = {}

    masks['etf'] = df['provider_etf_id'].isin(etf_set) if etf_set else all_true
    masks['style'] = df['style_type'] == style_type if style_type not in (None, 'core', 'blend') else all_true
    masks['market'] = df['market_class'] == market_class if market_class else all_true
    if cap_type == 'large':
        # A stock that has dropped below the large-cap cutoff since it was bought is still
        # let through here if it's already one of this fund's current holdings (held_ticker_ids),
        # so it stays eligible to be ranked/kept rather than being force-sold purely for falling
        # below the cutoff — it will still be sold once its ranking genuinely drops out. This
        # only ever widens the pool for a fund that already holds the ticker; funds that don't
        # already hold it still can't pick it up as a fresh buy. See the matching comment in
        # best_ideas_generator.compute_active_weights for why the market benchmark_weight
        # defaults to 0.0 for these instead of dropping the row outright.
        masks['cap'] = large_cap_mask(df) | df[key].isin(held_ticker_ids or set())
    elif cap_type == 'mid_small':
        # A company with no cap (or no cutoff for its region) is neither large nor mid/small.
        known = pd.to_numeric(df['market_cap'], errors='coerce').notna() & pd.to_numeric(df['large_cap_min'], errors='coerce').notna()
        masks['cap'] = known & ~large_cap_mask(df)
    else:
        masks['cap'] = all_true
    # country_type is a region ('US' | 'International') or 'all'. A company's region is its
    # primary listing's (ticker.region, see modules/ticker/company.py): US-listed
    # foreign-domiciled companies (Eaton, Medtronic) are US; ADRs of companies with a home-market
    # listing (TSM, ASML) are International — the same rule the benchmarks use. etf_region is the
    # region the idea was measured in: the ETF's, or a Global ETF part's (best_idea.fetch_all_as_df).
    if country_type == 'all':
        masks['region'] = all_true
    else:
        masks['region'] = (df['etf_region'] == country_type) & (df['region'] == country_type)
    masks['exchange'] = df['exchange'].isin(exchanges) if exchanges else all_true
    masks['esg'] = df['esg_qualified'] == True if esg_only else all_true
    return masks


def _filter_and_aggregate(
    df: pd.DataFrame,
    provider_etf_ids: list[int],
    style_type: str,
    cap_type: str,
    country_type: str,
    exchanges: list[str],
    esg_only: bool,
    rank_points: list[int],
    exclude_ticker_ids: set[int] | None = None,
    held_ticker_ids: set[int] | None = None,
    market_class: str | None = None,
) -> pd.DataFrame:
    """
    Filter the fund's best-ideas DataFrame (fund_best_ideas: one date per ETF) for a specific
    fund configuration and aggregate per company: its score (the rank_points each ETF gives it,
    summed), best rank, appearances (the ETFs scoring it), max delta and source ETF (the ETF
    with that delta). Companies scoring 0 are left out; the rest are ordered by score, then
    appearances, then max delta - the selection's order.
    """
    key = 'canonical_ticker_id'

    mask = pd.Series(True, index=df.index)
    for m in _eligibility_masks(df, provider_etf_ids, style_type, cap_type, country_type, exchanges, esg_only, held_ticker_ids,
                                market_class).values():
        mask &= m

    filtered = df[mask].copy()
    if exclude_ticker_ids:
        filtered = filtered[~filtered[key].isin(exclude_ticker_ids)]

    # Printout full list to CSV for debugging
    # filtered.sort_values(['provider_etf_id', 'ranking']).to_csv('debug_filtered.csv', index=False)

    empty = pd.DataFrame(columns=['ticker_id', 'score', 'ranking', 'appearances', 'max_delta', 'source_etf_id', 'all_provider_ids'])
    if filtered.empty:
        return empty

    # Each ETF scores a company once, at its best rank there (two listings of one company)
    filtered = filtered.loc[filtered.groupby([key, 'provider_etf_id'])['ranking'].idxmin()]
    filtered['points'] = rank_points_of(filtered['ranking'], rank_points)
    filtered = filtered[filtered['points'] > 0]
    if filtered.empty:
        return empty

    # source_etf_id = ETF with highest delta per company
    source_idx = filtered.groupby(key)['delta'].idxmax()
    source_etf = filtered.loc[source_idx].set_index(key)['provider_etf_id']

    agg = filtered.groupby(key).agg(
        score=('points', 'sum'),
        ranking=('ranking', 'min'),
        appearances=('provider_etf_id', 'nunique'),
        max_delta=('delta', 'max'),
        all_provider_ids=('provider_etf_id', lambda s: sorted(set(s))),
    ).reset_index()

    agg['source_etf_id'] = agg[key].map(source_etf).astype(int)

    return (
        agg.rename(columns={key: 'ticker_id'})
           .sort_values(['score', 'appearances', 'max_delta'], ascending=[False, False, False])
           .reset_index(drop=True)
    )


def rank_points_of(ranking: pd.Series, rank_points: list[int]) -> pd.Series:
    """The points each best-idea row's rank earns (rank_points[rank - 1]; 0 beyond the list)."""
    return ranking.map(lambda r: rank_points[int(r) - 1] if 1 <= int(r) <= len(rank_points) else 0)


def _df_to_ranked(df: pd.DataFrame) -> list[best_idea.BestIdeaRanked]:
    return [
        best_idea.BestIdeaRanked(
            ticker_id=int(row['ticker_id']),
            score=int(row['score']),
            ranking=int(row['ranking']),
            appearances=int(row['appearances']),
            max_delta=float(row['max_delta']),
            source_etf_id=int(row['source_etf_id']),
            all_provider_ids=list(row['all_provider_ids']),
        )
        for row in df.to_dict('records')
    ]


def _share(n: int, percent: float) -> int:
    """A bucket's number of holdings: its percentage of n, rounded half up."""
    return math.floor(n * percent / 100 + 0.5)


@dataclass
class Bucket:
    """One part of a fund, filled from its own list: a region (US / International with a region
    split, else the fund's region or 'all'), with an International market split a market
    (developed / emerging), and with a style split a style. Its ideal holdings (in score order, at
    most `target`), the ids of every idea scored for it, the ids a holding is kept at (within the
    keep buffer), and its number of holdings."""
    region: str
    style: str | None
    ideal: list
    fetched_ids: set[int]
    keep_ids: set[int]
    target: int
    market: str | None = None

    @property
    def label(self) -> str:
        return " / ".join(p for p in (self.region, self.market, self.style) if p)


def _fetch_and_select_by_style(
    n_holdings: int,
    strategy: Strategy,
    all_best_ideas_df: pd.DataFrame,
    as_of: date,
    country_type: str = 'all',
    exclude_ticker_ids: set[int] | None = None,
    held_ticker_ids: set[int] | None = None,
) -> tuple[list[Bucket], list]:
    """
    Returns (buckets, fetched): one bucket per market with an International market split
    (market_split_percents for this region on as_of), each divided by style with a style split
    (style_split_percents), else one per style, else one; `fetched` is every scored idea, in score
    order per bucket. Each bucket's keep_ids are its ideas within the top
    ceil(target x strategy.keep_buffer), plus with strategy.keep_margin those scoring at least
    keep_margin x the bucket's cutoff score: a holding among them is kept. An emerging bucket
    short of ideas leaves its places to developed, a growth bucket to value.
    """
    markets = market_split_percents(strategy, as_of, country_type)
    if markets is None:
        return _style_buckets(n_holdings, n_holdings, strategy, all_best_ideas_df, as_of, country_type, None,
                              exclude_ticker_ids, held_ticker_ids)
    emerging_target = _share(n_holdings, markets[1])
    emerging, fetched_emerging = _style_buckets(emerging_target, emerging_target, strategy, all_best_ideas_df, as_of,
                                                country_type, company.EMERGING, exclude_ticker_ids, held_ticker_ids)
    developed_room = n_holdings - sum(len(b.ideal) for b in emerging)
    developed, fetched_developed = _style_buckets(developed_room, n_holdings - emerging_target, strategy, all_best_ideas_df,
                                                  as_of, country_type, company.DEVELOPED, exclude_ticker_ids, held_ticker_ids)
    return emerging + developed, fetched_emerging + fetched_developed


def _style_buckets(
    places: int,
    target: int,
    strategy: Strategy,
    all_best_ideas_df: pd.DataFrame,
    as_of: date,
    country_type: str,
    market: str | None,
    exclude_ticker_ids: set[int] | None,
    held_ticker_ids: set[int] | None,
) -> tuple[list[Bucket], list]:
    """(buckets, fetched) of one region / market: `places` holdings (its target, or more when a
    market before it is short of ideas), its keep buffers measured on `target`. One bucket per style
    with a style split, else one."""
    etf_ids = strategy.provider_etfs or []
    exchanges = strategy.exchanges or []

    def scored(style: str) -> list[best_idea.BestIdeaRanked]:
        return _df_to_ranked(_filter_and_aggregate(
            all_best_ideas_df, etf_ids, style, strategy.cap.name,
            country_type, exchanges, strategy.esg_only, strategy.rank_points, exclude_ticker_ids,
            held_ticker_ids, market,
        ))

    def keep(ideas: list[best_idea.BestIdeaRanked], target: int) -> set[int]:
        """The ids a holding is kept at: the top ceil(target x keep_buffer), and with a keep_margin
        every idea scoring at least keep_margin x the cutoff score (the target-th idea's; the last
        idea's when there are fewer)."""
        kept = {i.ticker_id for i in ideas[:math.ceil(target * strategy.keep_buffer)]}
        if strategy.keep_margin is not None and target > 0 and ideas:
            cutoff = ideas[min(target, len(ideas)) - 1].score or 0
            kept |= {i.ticker_id for i in ideas if (i.score or 0) >= strategy.keep_margin * cutoff}
        return kept

    def ids(ideas: list[best_idea.BestIdeaRanked]) -> set[int]:
        return {i.ticker_id for i in ideas}

    percents = style_split_percents(strategy, as_of, country_type)
    if percents is not None:
        fetched_growth = scored('growth')
        fetched_value = scored('value')
        growth_target = _share(places, percents[0])
        growth_keep = _share(target, percents[0])
        growth_count = min(len(fetched_growth), growth_target)
        value_room = places - growth_count
        return [
            Bucket(country_type, 'growth', fetched_growth[:growth_count], ids(fetched_growth), keep(fetched_growth, growth_keep), growth_count, market),
            Bucket(country_type, 'value', fetched_value[:value_room], ids(fetched_value), keep(fetched_value, target - growth_keep), value_room, market),
        ], fetched_growth + fetched_value

    fetched = scored(strategy.style.name)
    return [Bucket(country_type, None, fetched[:places], ids(fetched), keep(fetched, target), places, market)], fetched


def _select_region_buckets(
    strategy: Strategy,
    all_best_ideas_df: pd.DataFrame,
    as_of: date,
    held_ticker_ids: set[int] | None = None,
) -> tuple[list[Bucket], list]:
    """
    Returns (buckets, fetched).
    - Split region (fixed US / International percentages, or the market split in force on as_of):
      each region filtered independently, with its percentage of the holdings as its target.
    - Name-only region ("US" or "International"): filtered to that region.
    - No region or unrecognised name: no region filter.
    Each region is then divided by style when the strategy splits it (_fetch_and_select_by_style).
    A region's buckets are disjoint: the US ones exclude every company fetched for International.
    """
    percents = region_split_percents(strategy, as_of)

    if percents is not None:
        us_n_target   = _share(strategy.holdings, percents[0])
        intl_n_target = strategy.holdings - us_n_target

        intl_buckets, intl_fetched = _fetch_and_select_by_style(intl_n_target, strategy, all_best_ideas_df, as_of, country_type=company.INTERNATIONAL, held_ticker_ids=held_ticker_ids)
        intl_ticker_ids = {i.ticker_id for i in intl_fetched}
        us_buckets, us_fetched = _fetch_and_select_by_style(us_n_target, strategy, all_best_ideas_df, as_of, country_type=company.US, exclude_ticker_ids=intl_ticker_ids, held_ticker_ids=held_ticker_ids)
        return us_buckets + intl_buckets, us_fetched + intl_fetched

    country_type = strategy_country_types(strategy)[0]
    return _fetch_and_select_by_style(strategy.holdings, strategy, all_best_ideas_df, as_of, country_type=country_type, held_ticker_ids=held_ticker_ids)


def region_split_percents(strategy: Strategy, as_of: date) -> tuple[float, float] | None:
    """(US %, International %) of the strategy's region split on as_of: its fixed percentages, or
    the market split in force; None without a split."""
    region = strategy.region
    split = region.split if region is not None else None
    if split == MARKET:
        _, w = benchmark_split.weights_in_force(benchmark_split.REGION, as_of)
        return w[company.US] * 100, w[company.INTERNATIONAL] * 100
    if isinstance(split, RegionSplit) and split.US is not None and split.International is not None:
        return split.US, split.International
    return None


def style_split_percents(strategy: Strategy, as_of: date, country_type: str) -> tuple[float, float] | None:
    """(growth %, value %) of the strategy's style split for a region's bucket on as_of: a blend's
    fixed percentages (every region), or the market split in force (US buckets only - International
    has no style split); None without a split."""
    style = strategy.style
    if style.split == MARKET:
        if country_type != company.US:
            return None
        _, w = benchmark_split.weights_in_force(benchmark_split.STYLE, as_of)
        return w['growth'] * 100, w['value'] * 100
    if style.name == 'blend' and style.value is not None and style.growth is not None:
        return style.growth, style.value
    return None


def market_split_percents(strategy: Strategy, as_of: date, country_type: str) -> tuple[float, float] | None:
    """(developed %, emerging %) of the strategy's International market split for a region's bucket
    on as_of: fixed percentages, or the market split in force (International buckets only); None
    without a split."""
    split = strategy.region.international if strategy.region is not None else None
    if split is None or country_type != company.INTERNATIONAL:
        return None
    if split == MARKET:
        _, w = benchmark_split.weights_in_force(benchmark_split.MARKET, as_of)
        return w[company.DEVELOPED] * 100, w[company.EMERGING] * 100
    return split.developed, split.emerging


def bucket_filters(strategy: Strategy, as_of: date, country_type: str) -> list[tuple[str | None, str]]:
    """The (market, style) filters a region's buckets select with: developed and emerging with an
    International market split (else no market filter), each by growth and value with a style
    split, else the strategy's style."""
    markets = [company.EMERGING, company.DEVELOPED] if market_split_percents(strategy, as_of, country_type) else [None]
    styles = ['growth', 'value'] if style_split_percents(strategy, as_of, country_type) else [strategy.style.name]
    return [(m, s) for m in markets for s in styles]


def strategy_country_types(strategy: Strategy) -> list[str]:
    """
    The country_type buckets _select_region_buckets selects from: both regions for a
    US/International split (fixed or market), the region's name when it's one of them, else
    ['all'] (no filter).
    """
    region = strategy.region
    if region is None:
        return ['all']
    split = region.split
    if split == MARKET or (isinstance(split, RegionSplit) and split.US is not None and split.International is not None):
        return [company.US, company.INTERNATIONAL]
    if region.name in (company.US, company.INTERNATIONAL):
        return [region.name]
    return ['all']


def accepts_region(strategy: Strategy, etf_region: str | None) -> bool:
    """Whether the fund's country buckets take best ideas measured in this region (an ETF's, or a
    Global ETF part's) - the ETF-level condition of _eligibility_masks."""
    country_types = strategy_country_types(strategy)
    return 'all' in country_types or etf_region in country_types


def etfs_used(strategy: Strategy, all_best_ideas_df: pd.DataFrame) -> dict[int, date]:
    """
    {provider_etf_id: value_date} of the ETFs whose best ideas this fund's selection can draw
    on: the strategy's ETF list (all ETFs when empty), limited to the ETF regions its country
    buckets accept (same ETF-level conditions as _eligibility_masks; etf_region is a Global ETF
    part's, so a Global ETF is used when one of its parts is - accepts_region).
    """
    df = all_best_ideas_df
    if strategy.provider_etfs:
        df = df[df['provider_etf_id'].isin(set(strategy.provider_etfs))]
    country_types = strategy_country_types(strategy)
    if 'all' not in country_types:
        df = df[df['etf_region'].isin(country_types)]
    # pandas types to_dict() as dict[Hashable, Any]; the keys are provider_etf_id ints.
    return cast(dict[int, date], df.groupby('provider_etf_id')['value_date'].max().to_dict())


def generate(
    today: date,
    fund: FundProtocol,
    previous_holdings: List[FundHolding],
    all_best_ideas_df: pd.DataFrame,
    mc_map: dict,
) -> FundChangesResult:
    """
    Pure computation: determine today's holdings and changes for each fund.
    No DB access — callers are responsible for fetching previous holdings
    and saving the results.
    """
    strategy = getStrategyFromJson(fund.strategy)

    # Pass this fund's current holdings through the 'large' cap filter (see the comment in
    # _eligibility_masks) so one dropping below the large-cap threshold isn't force-sold
    # for that reason alone — it's still evaluated on its score like any other candidate.
    held_ticker_ids = {ph.ticker_id for ph in previous_holdings}
    buckets, fetched = _select_region_buckets(strategy, all_best_ideas_df, today, held_ticker_ids)
    ideal_holdings = [i for b in buckets for i in b.ideal]
    keep_ids = {t for b in buckets for t in b.keep_ids}
    fetched_by_id = {i.ticker_id: i for i in fetched}

    holdings_changed: List[FundHoldingChange] = []
    todays_holdings: List[FundHolding] = []

    if not ideal_holdings:
        for ph in previous_holdings:
            ph.holding_date = today
            todays_holdings.append(ph)
        log.record_status(
            f"Ideal holdings empty for '{fund.name}'. "
            f"Carried over {len(todays_holdings)} holdings."
        )
    else:
        # A holding is kept while it's within its bucket's keep buffer (the top
        # ceil(target x strategy.keep_buffer) by score, or within keep_margin of its cutoff score), else sold. Kept holdings carry today's score.
        for ph in previous_holdings:
            now = fetched_by_id.get(ph.ticker_id)
            if now is None or ph.ticker_id not in keep_ids:
                holdings_changed.append(FundHoldingChange(
                    fund_id=fund.id, ticker_id=ph.ticker_id, change_date=today, direction="sell",
                    score=now.score if now else None, ranking=now.ranking if now else None,
                    appearances=now.appearances if now else None,
                    reason="No longer a best idea" if now is None else "Below the score buffer",
                ))
                continue

            ph.holding_date = today
            ph.score, ph.ranking, ph.max_delta, ph.source_etf_id = now.score, now.ranking, now.max_delta, now.source_etf_id
            todays_holdings.append(ph)

        # Free places are filled bucket by bucket (region, and style with a style split): each
        # bucket's from its own ideal holdings, up to its target less the holdings it kept (every
        # kept holding is among its bucket's scored ideas). A sold International holding is
        # replaced by an International idea, not by the next US one; a region short of ideas isn't
        # made up from the other. Kept holdings are never sold to make room for a higher score -
        # so when a split's targets move, the bucket above its new target stops buying and freed
        # places go to the bucket below its target.
        missing = strategy.holdings - len(todays_holdings)
        existing_ids = {th.ticker_id for th in todays_holdings}
        for bucket in buckets:
            room = min(missing, bucket.target - sum(1 for t in existing_ids if t in bucket.fetched_ids))
            for fi in bucket.ideal:
                if room <= 0:
                    break
                if fi.ticker_id in existing_ids:
                    continue
                todays_holdings.append(FundHolding(
                    fund_id=fund.id, holding_date=today, ticker_id=fi.ticker_id,
                    ranking=fi.ranking, source_etf_id=fi.source_etf_id, max_delta=fi.max_delta,
                    score=fi.score,
                ))
                holdings_changed.append(FundHoldingChange(
                    fund_id=fund.id, ticker_id=fi.ticker_id, change_date=today, direction="buy",
                    ranking=fi.ranking, score=fi.score, appearances=fi.appearances, max_delta=fi.max_delta,
                    top_delta_provider_etf_id=fi.source_etf_id, all_provider_etf_ids=fi.all_provider_ids,
                ))
                existing_ids.add(fi.ticker_id)
                room -= 1
                missing -= 1

        if strategy.staggered:
            _apply_stagger(today, strategy, previous_holdings, todays_holdings, holdings_changed, buckets, fetched)

    if strategy.allocation == 'market_cap':
        apply_market_cap_weights(todays_holdings, mc_map)
    else:
        apply_equal_weights(todays_holdings)

    return FundChangesResult(fund=fund, holdings=todays_holdings, changes=holdings_changed,
                             candidates=set(fetched_by_id) | held_ticker_ids)


def review_half(strategy: Strategy, today: date) -> int:
    """The half (0 / 1) a staggered fund reviews on today's run. The turns follow the calendar -
    run weeks counted from config.FundStrategy.STAGGER_EPOCH (a Monday), one run every
    run_interval_days - so a skipped run (an outage) can't put the halves out of step, and a
    generation day moved around a holiday stays in its week."""
    week_start = today - timedelta(days=today.weekday())
    weeks = (week_start - config.FundStrategy.STAGGER_EPOCH).days // 7
    return (weeks // (strategy.run_interval_days // 7)) % 2


def _apply_stagger(
    today: date,
    strategy: Strategy,
    previous_holdings: List[FundHolding],
    todays_holdings: List[FundHolding],
    holdings_changed: List[FundHoldingChange],
    buckets: list[Bucket],
    fetched: list,
) -> None:
    """
    Staggered rebalancing (Strategy.staggered), applied to generate's result in place. Only the half
    whose turn it is (review_half) is reviewed: a holding of the other half that the selection sold
    below the score buffer is kept until its own half's turn, and one of today's buys in its bucket -
    the lowest-scored - is cancelled to make room (any bucket's when its own has none; with no buy to
    cancel it is sold after all). A holding no longer among any manager's best ideas is sold at
    once, whichever half it is in. Today's buys join the reviewed half. A first build, and holdings carried from before
    the fund was staggered, are split into halves alternately down each bucket's ranking (ranks 1, 3,
    5, ... in half 0).
    """
    turn = review_half(strategy, today)
    bucket_of: dict[int, int] = {}
    for i, b in enumerate(buckets):
        for t in b.fetched_ids:
            bucket_of.setdefault(t, i)
    order = {i.ticker_id: n for n, i in enumerate(fetched)}   # score order within each bucket

    def assign_alternately(holdings: List[FundHolding]) -> None:
        by_bucket: dict[int, list[FundHolding]] = {}
        for h in holdings:
            by_bucket.setdefault(bucket_of.get(h.ticker_id, -1), []).append(h)
        for hs in by_bucket.values():
            for n, h in enumerate(sorted(hs, key=lambda h: order.get(h.ticker_id, len(order)))):
                h.half = n % 2

    if not previous_holdings:
        assign_alternately(todays_holdings)
        return
    unassigned = [ph for ph in previous_holdings if getattr(ph, 'half', None) is None]
    if unassigned:
        assign_alternately(unassigned)

    previous = {ph.ticker_id: ph for ph in previous_holdings}
    held = {h.ticker_id: h for h in todays_holdings}
    fetched_by_id = {i.ticker_id: i for i in fetched}
    buys = [c for c in holdings_changed if c.direction == "buy"]
    for sell in [c for c in holdings_changed if c.direction == "sell"]:
        ph = previous[sell.ticker_id]
        # Reviewed today, or no longer any manager's best idea (no bucket to hold it in): sold now.
        if ph.half == turn or sell.ticker_id not in bucket_of:
            continue
        same = [b for b in buys if bucket_of.get(b.ticker_id) == bucket_of[sell.ticker_id]]
        pool = same or buys
        if not pool:
            continue
        cancel = min(pool, key=lambda b: b.score or 0)
        buys.remove(cancel)
        holdings_changed.remove(cancel)
        todays_holdings.remove(held.pop(cancel.ticker_id))
        holdings_changed.remove(sell)
        now = fetched_by_id.get(ph.ticker_id)
        ph.holding_date = today
        if now:
            ph.score, ph.ranking, ph.max_delta, ph.source_etf_id = now.score, now.ranking, now.max_delta, now.source_etf_id
        todays_holdings.append(ph)
    for b in buys:
        held[b.ticker_id].half = turn


def apply_equal_weights(holdings: List[FundHolding]) -> None:
    n = len(holdings)
    if n == 0:
        return
    w = 1.0 / n
    for h in holdings:
        h.weight = w


def apply_market_cap_weights(
    holdings: List[FundHolding],
    market_cap_map: dict,
) -> None:
    # Pure market-cap weighting produces extreme concentration: a single mega-cap
    # can absorb 40–50% of the fund while the smallest holdings fall below 0.1%.
    # To address this we apply a two-stage approach:
    #
    # Stage 1 — Power-law compression (config.FundStrategy.MC_WEIGHT_ALPHA = 0.5, i.e. square root).
    #   Instead of weighting by raw market cap, we weight by mc^alpha.  This
    #   preserves the relative ordering of holdings (larger cap still gets more
    #   weight) but compresses the ratio between the largest and smallest: a
    #   company 100× bigger than another gets only 10× the weight instead of 100×.
    #
    # Stage 2 — Single cap + floor pass with proportional redistribution.
    #   After compression, holdings that still breach the hard bounds (config.FundStrategy.MC_WEIGHT_CAP
    #   and config.FundStrategy.MC_WEIGHT_FLOOR) are pinned to those bounds.  The net weight freed by
    #   capping minus the weight consumed by flooring is redistributed to the
    #   unconstrained "middle" holdings proportionally to their compressed weights,
    #   so their relative ordering is maintained.
    #   Holdings with no market-cap data are excluded from all calculations and
    #   receive weight = None.

    # Stage 1: apply power-law transform and normalise
    transformed = [
        (mc ** config.FundStrategy.MC_WEIGHT_ALPHA if (mc := market_cap_map.get(h.ticker_id)) else None)
        for h in holdings
    ]
    total = sum(t for t in transformed if t is not None)
    if total == 0:
        return

    weights: list[float | None] = [t / total if t is not None else None for t in transformed]

    # Stage 2: cap + floor with proportional redistribution to middle holdings
    valid   = [i for i, w in enumerate(weights) if w is not None]
    capped  = [i for i in valid if weights[i] > config.FundStrategy.MC_WEIGHT_CAP]   # type: ignore[operator]
    floored = [i for i in valid if weights[i] < config.FundStrategy.MC_WEIGHT_FLOOR]  # type: ignore[operator]
    middle  = [i for i in valid if config.FundStrategy.MC_WEIGHT_FLOOR <= weights[i] <= config.FundStrategy.MC_WEIGHT_CAP]  # type: ignore[operator]

    if capped or floored:
        # net > 0: capping freed more than flooring consumed — middle holdings grow
        # net < 0: flooring consumed more than capping freed — middle holdings shrink
        excess  = sum(weights[i] - config.FundStrategy.MC_WEIGHT_CAP   for i in capped)   # type: ignore[operator]
        deficit = sum(config.FundStrategy.MC_WEIGHT_FLOOR - weights[i]  for i in floored)  # type: ignore[operator]
        net = excess - deficit
        for i in capped:
            weights[i] = config.FundStrategy.MC_WEIGHT_CAP
        for i in floored:
            weights[i] = config.FundStrategy.MC_WEIGHT_FLOOR
        if middle:
            middle_total = sum(weights[i] for i in middle)  # type: ignore[misc]
            if middle_total > 0:
                for i in middle:
                    weights[i] += net * (weights[i] / middle_total)  # type: ignore[operator]

    for h, w in zip(holdings, weights):
        h.weight = w
