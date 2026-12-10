import dataclasses
import log
import pandas as pd
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime
from functools import partial
from modules import config
from modules.core.text_format import table
from modules.object import batch_run, batch_run_log
from modules.object import provider, provider_etf, ticker
from modules.object.provider_etf_holding import ProviderEtfHolding, QuarantinedHolding, fetch_latest_holdings_for_etf, aggregate_holdings
from modules.object.ticker_value import fetch_latest_market_caps_within_window
from modules.object import best_idea, benchmark, fund_holding
from modules.object.benchmark import Benchmark
from modules.object.fund_analysis import FundAnalysis
from modules.object.ticker import Ticker
from modules.cron import benchmark_generator
from modules.sec import etf_selection
from modules.ticker import company, index_funds, share_check


@dataclass
class EtfInputs:
    """Everything the active-weight calculation needs for one ETF on one holding date."""
    etf: provider_etf.ProviderEtf
    holding_date: date
    holdings: list[ProviderEtfHolding]            # one per ticker (duplicate lines summed), priced only
    market_cap_values: list
    master_info: dict[int, tuple[int | None, float | None]]
    regions: dict[int, str | None] = field(default_factory=dict)   # company (master) id -> ticker.region
    unscreened: set[int] = field(default_factory=set)              # companies with no listing on a screened exchange
    unconfirmed: set[int] = field(default_factory=set)             # companies whose share count is unconfirmed (share_check)
    unpriced_ticker_ids: list[int] = field(default_factory=list)
    quarantined: list[QuarantinedHolding] = field(default_factory=list)
    total_holdings: int = 0                        # after aggregation, excluding quarantined
    part: str | None = None                        # a Global ETF's part (its companies of one region - parts_of)

    @property
    def coverage_ratio(self) -> float:
        return len(self.holdings) / self.total_holdings if self.total_holdings else 0.0

    def company_region(self, ticker_id: int) -> str | None:
        """The region of a held ticker's company (its master's)."""
        return self.regions.get(self.master_info.get(ticker_id, (None, None))[0] or ticker_id)


def parts_of(inputs: EtfInputs, benchmark_ids: dict[str, int]) -> list[EtfInputs]:
    """
    The inputs each set of the ETF's best ideas is measured on: a regional ETF's own; a Global
    ETF's split into its parts, one per region (company.REGIONS) - its holdings of that region's
    companies, as an ETF of that region (region and benchmark_id: benchmark_ids[region], its
    region's blend) holding only them. compute_active_weights rescales a part's weights to 100%:
    each company is measured against its own region's benchmark at the manager's weight within
    that region, so how much the fund puts in each region (a region bet) doesn't move its stock
    ideas, and each part ranks among its own region's companies like a regional ETF's (one ranking
    of both would favour International companies: the US value / growth benchmarks weigh US
    companies 1.75-2.33x their blend weight). A company of no known region is in neither part.
    """
    if inputs.etf.region != company.GLOBAL:
        return [inputs]
    return [_part(inputs, region, benchmark_ids.get(region)) for region in company.REGIONS]


def _part(inputs: EtfInputs, region: str, benchmark_id: int | None) -> EtfInputs:
    """A Global ETF's inputs restricted to its companies of the region (parts_of)."""
    holdings = [h for h in inputs.holdings if h.ticker_id and inputs.company_region(h.ticker_id) == region]
    unpriced = [t for t in inputs.unpriced_ticker_ids if inputs.company_region(t) == region]
    return dataclasses.replace(
        inputs,
        etf=dataclasses.replace(inputs.etf, region=region, benchmark_id=benchmark_id),
        holdings=holdings,
        unpriced_ticker_ids=unpriced,
        quarantined=[q for q in inputs.quarantined if inputs.company_region(q.ticker_id) == region],
        total_holdings=len(holdings) + len(unpriced),
        part=region,
    )


def prepare_etf_inputs(pe: provider_etf.ProviderEtf, up_to_date: date | None = None,
                       before: date | None = None) -> EtfInputs | None:
    """
    Loads an ETF's latest holdings (as of up_to_date, dated before `before`, or now) and the
    market data needed to compute its active weights. Returns None if no holdings were downloaded
    within config.BestIdeas.LOOK_BACK_WINDOW. Shared by run() and the per-fund analysis snapshot so
    both see exactly the same inputs.
    """
    raw_holdings = fetch_latest_holdings_for_etf(pe.id, config.BestIdeas.LOOK_BACK_WINDOW, up_to_date=up_to_date, before=before)
    if not raw_holdings:
        return None

    # A ticker listed on several lines is summed when the lines agree on price, and
    # quarantined (dropped) when they don't — see aggregate_holdings.
    holdings, quarantined = aggregate_holdings(raw_holdings)
    # holding_date is a `timestamp` column despite the dataclass typing it as `date`.
    holding_date = raw_holdings[0].holding_date
    holding_date = holding_date.date() if isinstance(holding_date, datetime) else holding_date

    # Latest market caps within +/- config.BestIdeas.DAYS_NO_MARKET_CAP of the holding date. Going a few days
    # after the holding is useful if we have a new ticker that was just added to the holdings,
    # as the first market_cap downloaded using the profile API may be a day or two after it.
    ticker_ids = [h.ticker_id for h in holdings if h.ticker_id]
    market_cap_values = fetch_latest_market_caps_within_window(ticker_ids, holding_date, config.BestIdeas.DAYS_NO_MARKET_CAP)

    # Master-ticker info for held tickers, plus a second hop for any master not itself among
    # the holdings (e.g. an ETF holding only GOOG still needs the company_market_cap stored on
    # GOOGL, its master).
    master_info = ticker.fetch_master_info_by_ids(ticker_ids)
    extra_master_ids = [
        mid for mid, _cap in master_info.values()
        if mid is not None and mid not in master_info
    ]
    if extra_master_ids:
        master_info.update(ticker.fetch_master_info_by_ids(extra_master_ids))

    # A master's company cap as of the holding date — the first listing, in primary-listing
    # order, with a value near that date — rather than the stored (latest) company_market_cap,
    # so historical (sim) dates weigh multi-listing companies at that date's value like every
    # other company. Masters with no listing value near the date keep the stored cap.
    master_ids = [tid for tid, (mid, cap) in master_info.items() if mid is None and cap is not None]
    for mid, cap in company.company_caps_as_of(master_ids, holding_date, config.BestIdeas.DAYS_NO_MARKET_CAP).items():
        master_info[mid] = (None, cap)

    priced_ids = {v.ticker_id for v in market_cap_values}
    # Every company's region (a quarantined ticker's own - region is set on every listing): a
    # Global ETF's parts split on it (parts_of)
    company_ids = {(master_info.get(t, (None, None))[0] or t) for t in ticker_ids} | {q.ticker_id for q in quarantined}
    return EtfInputs(
        etf=pe,
        holding_date=holding_date,
        holdings=[h for h in holdings if h.ticker_id in priced_ids],
        market_cap_values=market_cap_values,
        master_info=master_info,
        regions=ticker.fetch_regions_by_ids(list(company_ids)),
        unscreened=ticker.fetch_unscreened_companies(list(company_ids), list(config.Screener.SCREENER_EXCHANGES)),
        unconfirmed=share_check.unconfirmed_companies(before or up_to_date or date.today()) & company_ids,
        unpriced_ticker_ids=[h.ticker_id for h in holdings if h.ticker_id and h.ticker_id not in priced_ids],
        quarantined=quarantined,
        total_holdings=len(holdings),
    )


@dataclass
class UniverseWeights:
    """The market benchmark weight of each company (best_idea.MODE_MARKET), and the benchmark it was taken from."""
    benchmark_id: int                  # the ETF's benchmark (provider_etf.benchmark_id, its region's blend)
    holding_date: date | None          # the snapshot date (blend and style snapshots share it)
    weights: dict[int, float]          # company (master) ticker_id -> benchmark weight
    benchmark_of: dict[int, int]       # company -> the benchmark its weight came from (value / growth, developed / emerging, the blend)
    blend: Benchmark | None = None     # the ETF's benchmark row (its region, its large-cap coverage)
    parts: list[Benchmark] = field(default_factory=list)   # the blend's split, when used
    totals: dict[int, float] = field(default_factory=dict)  # benchmark id -> its snapshot's total company cap
    _cutoff: float | None = None
    _companies: dict[int, Ticker] = field(default_factory=dict)   # companies looked up by impute (memo)

    def source(self, company_id: int) -> int:
        """The benchmark a company is measured against; one held but in no benchmark (weight 0)
        counts against the ETF's own benchmark."""
        return self.benchmark_of.get(company_id, self.benchmark_id)

    def impute(self, caps: dict[int, float]) -> dict[int, tuple[float, int]]:
        """{company: (weight, benchmark id)} for the companies of `caps` ({company: whole company cap},
        companies of the benchmark's region held by an ETF but absent from its snapshot) that meet
        the benchmark's own membership rule — the large-cap cutoff and minimum float at the
        snapshot's date (index_funds.passes_large, as benchmark_generator.select_holdings): the
        snapshot should hold them, and doesn't because of a data fault (its home listing flagged
        invalid or unvalued that week - Meta, Dec 2026). Each gets the weight it would have had in
        the benchmark of its own part (value / growth, developed / emerging; else the blend):
        cap / (that snapshot's total cap + cap). A company that fails the rule (below the cutoff,
        too little float) keeps weight 0, as the benchmark leaves it out by design."""
        if not caps or self.blend is None or self.holding_date is None:
            return {}
        if self._cutoff is None:
            self._cutoff = index_funds.cutoff(self.blend.region, self.blend.market_coverage, self.holding_date)
        new = [cid for cid in caps if cid not in self._companies]
        if new:
            self._companies.update({t.id: t for t in ticker.fetch_by_ids(new)})
        out: dict[int, tuple[float, int]] = {}
        for cid, cap in caps.items():
            c = self._companies.get(cid)
            if c is None or not index_funds.passes_large(cap, c.float_factor, self._cutoff):
                continue
            b = next((p for p in self.parts if benchmark_generator.fits(p, c.style_type, c.market_class)), self.blend)
            total = self.totals.get(b.id)
            if total:
                out[cid] = (cap / (total + cap), b.id)
        return out


def compute_active_weights(inputs: EtfInputs, universe: UniverseWeights | None = None) -> pd.DataFrame:
    """
    Company-level active weights for every holding of the ETF (not only the positive ones).
    Columns: ticker_id (the ticker used — the master when share classes were consolidated),
    market_value, market_cap, master_used, etf_weight, benchmark_weight, delta, and against the
    market benchmarks, benchmark_id (the benchmark each company's weight came from).
    """
    master_info = inputs.master_info
    df_holdings = pd.DataFrame(
        {"ticker_id": h.ticker_id, "market_value": h.market_value}
        for h in inputs.holdings
        if h.ticker_id and h.market_value and h.market_value > 0
    )

    df_values = pd.DataFrame(
        {"ticker_id": v.ticker_id, "market_cap": v.market_cap}
        for v in inputs.market_cap_values
        if v.ticker_id and v.market_cap
    )

    if df_holdings.empty or df_values.empty:
        raise ValueError("No overlapping ticker_ids between holdings and market caps")
    df = df_holdings.merge(df_values, on="ticker_id", how="inner")

    if df.empty:
        raise ValueError("No overlapping ticker_ids between holdings and market caps")

    # Redirect share-class siblings / cross-listings (e.g. GOOGL/GOOG) onto their master ticker
    # so the ETF's exposure is combined per company, and the company is measured by its company
    # market cap (its primary listing's cap — FMP reports the whole company's cap on every
    # listing, so it is never summed across listings). Ticker ids are
    # always positive, so `or t` safely falls back to the ticker's own id when it has no
    # master (avoids pandas' fillna on a mixed None/int object column, which triggers a
    # downcast FutureWarning). The id columns hold no NaN; na_action='ignore' only tells the type
    # checker the lambda never receives one.
    df["effective_ticker_id"] = df["ticker_id"].map(lambda t: master_info.get(t, (None, None))[0] or t, na_action='ignore').astype(int)
    df["company_market_cap"] = df["effective_ticker_id"].map(lambda t: master_info.get(t, (None, None))[1], na_action='ignore')
    df["effective_market_cap"] = df.apply(
        lambda row: row["company_market_cap"] if pd.notna(row["company_market_cap"]) else row["market_cap"],
        axis=1,
    )
    # A master was used when a sibling was redirected onto it, or when the company market cap
    # stood in for the listing's own.
    df["master_used"] = (df["effective_ticker_id"] != df["ticker_id"]) | df["company_market_cap"].notna()

    # Company-level aggregation: sum the ETF's actual $ exposure across share classes of the
    # same company, producing one row per effective company rather than one per share class.
    grouped = (
        df.groupby("effective_ticker_id")
          .agg(
              market_value=("market_value", "sum"),
              market_cap=("effective_market_cap", "first"),
              master_used=("master_used", "any"),
          )
          .reset_index()
          .rename(columns={"effective_ticker_id": "ticker_id"})
    )

    total_etf_value = grouped["market_value"].sum()
    grouped["etf_weight"] = grouped["market_value"] / total_etf_value

    grouped["imputed"] = False
    if universe is not None and universe.weights:
        # market: the benchmarks only cover stocks >= the large-cap threshold, so a
        # holding that has since dropped below it has no real weight to look up. Rather than
        # building a fund-specific benchmark for this rare/borderline case, we assume such a
        # stock's true weight in the large-cap benchmark would be negligible anyway and default
        # it to 0.0. This inflates its delta to its full ETF weight, which — on its own — would
        # make it look like a top idea to any fund that doesn't already hold it. That false
        # positive is prevented downstream in model_fund._filter_and_aggregate, which only lets
        # a below-threshold ticker through a 'large' cap fund's candidate pool when it's already
        # one of that specific fund's existing holdings (held_ticker_ids), so it can still be kept
        # until it genuinely falls out of ranking, without ever surfacing as a fresh buy.
        # market: each company's weight in the external large-cap benchmarks. Sibling rows
        # are deliberately absent from benchmark_holding (only the master is stored there), so
        # the lookup key here must already be the effective (master) id.
        # Where the region's blend is split (get_market_weights — US by style, International by market),
        # a value company's weight is its weight in the value benchmark, a growth company's in the growth
        # one, an emerging company's in the emerging one, ... — all ranked together.
        grouped["benchmark_weight"] = grouped["ticker_id"].map(universe.weights).fillna(0.0)
        grouped["benchmark_id"] = grouped["ticker_id"].map(lambda t: universe.source(int(t))).astype(int)
        # A company that meets the benchmark's membership rule but is missing from its snapshot
        # (a data fault: its home listing invalid or unvalued that week) isn't given 0 - that
        # would make it every holder's top idea (Meta, Dec 2026: 119 ETFs) - but the weight it
        # would have had (UniverseWeights.impute); best ideas report each one (RunStats.imputed).
        bm_region = universe.blend.region if universe.blend else None
        missing = {
            int(r["ticker_id"]): float(r["market_cap"]) for r in grouped.to_dict("records")
            if int(r["ticker_id"]) not in universe.weights and inputs.regions.get(int(r["ticker_id"])) == bm_region
            and int(r["ticker_id"]) not in inputs.unscreened    # never in a benchmark by design (below), not a fault
        }
        for cid, (w, bid) in universe.impute(missing).items():
            row = grouped["ticker_id"] == cid
            grouped.loc[row, "benchmark_weight"] = w
            grouped.loc[row, "benchmark_id"] = bid
            grouped.loc[row, "imputed"] = True
    else:
        # self: market-cap weight within the ETF's own holdings, one row per company already.
        total_market_cap = grouped["market_cap"].sum()
        grouped["benchmark_weight"] = grouped["market_cap"] / total_market_cap

    grouped["delta"] = grouped["etf_weight"] - grouped["benchmark_weight"]

    # A company of another region than the ETF's (a US fund's TSMC, Shell, Brookfield) keeps its
    # weights (and its place in the self-mode cap weights) but is never one of the ETF's best
    # ideas: every regional fund requires the company's region to be the ETF's
    # (model_fund._eligibility_masks), so it could never be bought and would only push a usable
    # idea out of the ETF's top config.BestIdeas.MAX_BEST_IDEAS_PER_FUND. A fund with no region (none today)
    # would lose these ideas. A company with no region is kept. A Global ETF comes here one part at
    # a time (parts_of), as an ETF of the part's region holding only its companies.
    etf_region = inputs.etf.region
    grouped["region"] = grouped["ticker_id"].map(lambda t: inputs.regions.get(int(t)))
    if etf_region in (company.US, company.INTERNATIONAL):
        grouped["other_region"] = grouped["region"].notna() & (grouped["region"] != etf_region)
    else:
        grouped["other_region"] = False
    # A company with no listing on an exchange the screener covers (config.Screener.SCREENER_EXCHANGES:
    # only OTC receipts or unscreened markets - ICTS, the Philippine banks, Moscow lines, Luckin) is
    # left out the same way, in both modes (by decision, Dec 2026): it can never be in a benchmark, so
    # its benchmark weight is never measured; its prices come from thin OTC lines; a fund could only
    # buy the OTC line. It keeps its weights, so the ETF's other weights don't move.
    grouped["unscreened"] = grouped["ticker_id"].map(lambda t: int(t) in inputs.unscreened)
    # A company whose quote and stored history are config.ShareCheck.UNCONFIRMED_FACTOR apart with no
    # source to settle which is right (share_check) is left out the same way: its benchmark weight
    # and cap can be off by that factor (by decision, Dec 2026 - Anthropic).
    grouped["unconfirmed"] = grouped["ticker_id"].map(lambda t: int(t) in inputs.unconfirmed)
    return grouped


def select_best_ideas(weights: pd.DataFrame, limit: int | None = None) -> pd.DataFrame:
    """Picks the best ideas from compute_active_weights' output, ranked by delta (row order = rank),
    leaving out companies of another region than the ETF's (compute_active_weights' other_region)
    those with no listing on a screened exchange (unscreened) and those whose share count is
    unconfirmed (unconfirmed)."""
    excluded = pd.Series(False, index=weights.index)
    for col in ("other_region", "unscreened", "unconfirmed"):
        if col in weights:
            excluded |= weights[col].astype(bool)
    eligible = weights[~excluded]
    best_ideas = eligible[eligible["delta"] > 0].sort_values("delta", ascending=False)

    dropped = best_ideas[best_ideas["delta"] > config.BestIdeas.HOLDING_DELTA_LIMIT_DROP_OFF]
    if not dropped.empty:
        log.record_status(f"Dropping {len(dropped)} best-idea(s) above delta limit {config.BestIdeas.HOLDING_DELTA_LIMIT_DROP_OFF}: {dropped['ticker_id'].tolist()}")
    best_ideas = best_ideas[best_ideas["delta"] <= config.BestIdeas.HOLDING_DELTA_LIMIT_DROP_OFF]

    if limit is not None:
        if limit <= 0:
            raise ValueError("limit must be a positive integer")
        best_ideas = best_ideas.head(limit)

    return best_ideas.reset_index(drop=True)


def _find_best_ideas(inputs: EtfInputs, limit: int | None = None, universe: UniverseWeights | None = None) -> pd.DataFrame:
    return select_best_ideas(compute_active_weights(inputs, universe), limit)


def get_benchmark_weights(
    benchmark_id: int,
    as_of_date: date | None,
    cache: dict,
) -> tuple[dict[int, float], date | None]:
    """{ticker_id: weight} and holding_date of the benchmark's latest snapshot as of as_of_date
    (or now), memoized in `cache` so each benchmark is fetched once per run. A snapshot stores
    each company under its master id at the time; a master moved to a better primary listing
    since (master.align_masters_to_primary) is resolved to the company's current master, the
    id compute_active_weights looks it up by."""
    key = ('snapshot', benchmark_id)
    if key not in cache:
        bm_holdings = benchmark.fetch_latest_holdings(benchmark_id, config.BestIdeas.BENCHMARK_LOOK_BACK_DAYS, up_to_date=as_of_date)
        ids = [h.ticker_id for h in bm_holdings if h.ticker_id]
        master_of = {tid: mid for tid, (mid, _cap) in ticker.fetch_master_info_by_ids(ids).items() if mid}
        weights: dict[int, float] = {}
        for h in bm_holdings:
            if h.ticker_id:
                cid = master_of.get(h.ticker_id, h.ticker_id)
                weights[cid] = weights.get(cid, 0.0) + h.weight
        cache[key] = (weights, bm_holdings[0].holding_date if bm_holdings else None)
        cache[('total', benchmark_id)] = sum(h.market_cap or 0.0 for h in bm_holdings)
    return cache[key]


def get_market_weights(benchmark_id: int, as_of_date: date | None, cache: dict) -> UniverseWeights:
    """
    The market benchmark weights (best_idea.MODE_MARKET) of an ETF's benchmark (its region's blend)
    as of as_of_date (or now), memoized in `cache`. Where the blend is split (benchmark.fetch_split:
    US by style - value / growth; International by market - developed / emerging) each company is
    measured against the benchmark of its own part: a value company's weight is its weight in the
    value benchmark, an emerging company's in the emerging benchmark, and a company in neither part
    (style blend / unknown, ~0.1% of US weight; no market class) keeps its blend weight. The ETF
    itself needs no style or market: its holdings are each compared with their own part's benchmark
    and ranked together. The split is used only when it's complete and both snapshots are dated as
    the blend's (the benchmark generator forms them together); otherwise — e.g. a sim date before
    the split was backfilled — the blend alone, with a notice. A region with no split uses its blend.
    """
    key = ('universe', benchmark_id)
    if key not in cache:
        weights, holding_date = get_benchmark_weights(benchmark_id, as_of_date, cache)
        blend = benchmark.fetch_by_ids([benchmark_id])
        universe = UniverseWeights(benchmark_id=benchmark_id, holding_date=holding_date,
                                   weights=dict(weights), benchmark_of={cid: benchmark_id for cid in weights},
                                   blend=blend[0] if blend else None, totals={benchmark_id: cache[('total', benchmark_id)]})
        split = benchmark.fetch_split(benchmark_id) if weights else []
        if split:
            snapshots = [(b, *get_benchmark_weights(b.id, as_of_date, cache)) for b in split]
            if benchmark.is_complete_split(split) and all(w and d == holding_date for _b, w, d in snapshots):
                universe.parts = list(split)
                for b, style_weights, _d in snapshots:
                    universe.totals[b.id] = cache[('total', b.id)]
                    for cid, w in style_weights.items():
                        universe.weights[cid] = w
                        universe.benchmark_of[cid] = b.id
            else:
                log.record_notice(
                    f"Benchmark {benchmark_id}: its split ({', '.join(f'{b.name} {d}' for b, _w, d in snapshots)}) "
                    f"doesn't match its snapshot of {holding_date} — the blend alone is used."
                )
        cache[key] = universe
    return cache[key]


def build_analysis_rows(
    fund_id: int,
    as_of_date: date,
    inputs: EtfInputs,
    weights: pd.DataFrame,
    selected: pd.DataFrame,
    benchmark_id: int | None,
    benchmark_date: date | None,
) -> list[FundAnalysis]:
    """
    One fund_analysis row per company in `weights` (noting whether and why it did or didn't
    become a best idea), plus one per holding left out of the calculation for lack of a market
    cap or for being quarantined as an inconsistent duplicate. A company row records the
    benchmark its weight came from (weights' benchmark_id — value / growth or developed / emerging where the blend is split),
    else benchmark_id.
    """
    rank_by_ticker = {int(t): rank for rank, t in enumerate(selected["ticker_id"], start=1)}
    make_row = partial(FundAnalysis, fund_id=fund_id, as_of_date=as_of_date, provider_etf_id=inputs.etf.id, part=inputs.part,
                       holding_date=inputs.holding_date, benchmark_id=benchmark_id, benchmark_date=benchmark_date)

    rows: list[FundAnalysis] = []
    for r in weights.to_dict("records"):
        ticker_id = int(r["ticker_id"])
        ranking = rank_by_ticker.get(ticker_id)
        if ranking is not None:
            note = 'best_idea'
        elif r.get("other_region"):
            note = 'other_region'
        elif r.get("unscreened"):
            note = 'unscreened'
        elif r.get("unconfirmed"):
            note = 'unconfirmed'
        elif r["delta"] <= 0:
            note = 'delta<=0'
        elif r["delta"] > config.BestIdeas.HOLDING_DELTA_LIMIT_DROP_OFF:
            note = 'delta>limit'
        else:
            note = 'beyond_top_N'
        row_benchmark = r.get("benchmark_id")
        rows.append(make_row(
            **({"benchmark_id": int(row_benchmark)} if row_benchmark is not None and pd.notna(row_benchmark) else {}),
            ticker_id=ticker_id, market_cap=float(r["market_cap"]), master_used=bool(r["master_used"]),
            etf_weight=float(r["etf_weight"]), benchmark_weight=float(r["benchmark_weight"]), delta=float(r["delta"]),
            ranking=ranking, note=note,
        ))

    # A left-out ticker can coincide with a company row when it's the master of a sibling that
    # was used — the company row already accounts for it, so it isn't repeated.
    seen = {r.ticker_id for r in rows}
    left_out = [(t, 'no_market_cap') for t in inputs.unpriced_ticker_ids] + [(q.ticker_id, 'quarantined') for q in inputs.quarantined]
    for ticker_id, note in left_out:
        if ticker_id in seen:
            continue
        seen.add(ticker_id)
        rows.append(make_row(
            ticker_id=ticker_id, market_cap=None, master_used=False,
            etf_weight=None, benchmark_weight=None, delta=None, ranking=None, note=note,
        ))
    return rows


@dataclass
class EtfRunStats:
    """One ETF's line in the cron email (the problems' details are in batch_run_log)."""
    etf: str                                   # its ticker
    holding_date: date | None = None
    priced: int = 0                            # holdings with a market cap ...
    total: int = 0                             # ... of its holdings
    self_ideas: int | None = None              # best ideas stored, self mode (None: not generated)
    market_ideas: int | None = None            # ... market mode (None: no benchmark)
    notes: list[str] = field(default_factory=list)


@dataclass
class RunStats:
    etfs: list[EtfRunStats] = field(default_factory=list)
    # Market-mode best ideas (MODE_MARKET), company -> the ETFs naming it - for data_alerts
    market_ideas: dict[int, set[int]] = field(default_factory=lambda: defaultdict(set))
    imputed: dict[int, set[int]] = field(default_factory=lambda: defaultdict(set))       # ... at an imputed benchmark weight
    zero_weight: dict[int, set[int]] = field(default_factory=lambda: defaultdict(set))   # ... at benchmark weight 0
    market_dates: dict[int, date] = field(default_factory=dict)   # ETF -> the value_date of its market best ideas
    alerts: list[str] = field(default_factory=list)
    alert_companies: dict[int, list[str]] = field(default_factory=dict)   # company -> its alerts (data_alerts)
    found: list[tuple[int | None, str]] = field(default_factory=list)    # (company, alert) - data_alerts' order
    rows: list[tuple] = field(default_factory=list)   # the best ideas computed, when not stored (run(store=False))

    @property
    def generated(self) -> int:
        return sum(1 for e in self.etfs if e.self_ideas is not None)


def _company_label(t: Ticker | None, cid: int) -> str:
    return f"{t.symbol}:{t.exchange} {t.name}" if t else f"ticker_id={cid}"


def data_alerts(stats: RunStats) -> list[tuple[int, str]]:
    """Symptoms of bad data in the market best ideas, whatever the cause (Meta, Dec 2026: its
    NASDAQ line flagged invalid, out of the benchmark, every holder's top idea):
      - a company missing from its benchmark though it meets the membership rule - its weight was
        imputed (UniverseWeights.impute);
      - a company config.BestIdeas.ZERO_WEIGHT_ALERT_ETFS or more ETFs name a best idea at benchmark
        weight 0 (below the large cutoff or too little float - by design, but a large one is worth a look);
      - a company whose number of ETFs naming it moved config.BestIdeas.APPEARANCE_ALERT_FACTOR-fold and
        by config.BestIdeas.APPEARANCE_ALERT_MIN_CHANGE or more against the previous cycle (each ETF's
        latest best ideas before these, within config.BestIdeas.PREVIOUS_CYCLE_DAYS), over the ETFs in
        both cycles, companies read through their current master - both directions (Meta: FB2A
        0 -> 119, META 11 -> 0).
    An alert on a company a fund holds (fund_holding.fetch_held_companies) starts "HELD by <funds>"
    and comes first: the manager investigates it before the fund trades on it."""
    previous_dates = best_idea.fetch_previous_dates(stats.market_dates, best_idea.MODE_MARKET, config.BestIdeas.PREVIOUS_CYCLE_DAYS)
    previous_rows = best_idea.fetch_for_etfs(previous_dates, best_idea.MODE_MARKET)
    master_of = {tid: mid for tid, (mid, _cap) in ticker.fetch_master_info_by_ids(list({r.ticker_id for r in previous_rows})).items() if mid}
    previous: dict[int, set[int]] = defaultdict(set)
    for r in previous_rows:
        previous[master_of.get(r.ticker_id, r.ticker_id)].add(int(r.provider_etf_id))
    both = set(previous_dates)
    now = {cid: etfs & both for cid, etfs in stats.market_ideas.items()}
    moved = []
    for cid in set(now) | set(previous):
        n, p = len(now.get(cid, ())), len(previous.get(cid, ()))
        if abs(n - p) >= config.BestIdeas.APPEARANCE_ALERT_MIN_CHANGE and max(n, p) >= config.BestIdeas.APPEARANCE_ALERT_FACTOR * max(min(n, p), 1):
            moved.append((cid, p, n))
    zero = {cid: etfs for cid, etfs in stats.zero_weight.items() if len(etfs) >= config.BestIdeas.ZERO_WEIGHT_ALERT_ETFS}

    ids = set(stats.imputed) | set(zero) | {cid for cid, _p, _n in moved}
    by_id = {t.id: t for t in ticker.fetch_by_ids(list(ids))} if ids else {}
    alerts: list[tuple[int, str]] = []
    for cid, etfs in sorted(stats.imputed.items(), key=lambda kv: -len(kv[1])):
        t = by_id.get(cid)
        cap = f", cap ${t.company_market_cap / 1e9:,.1f}B" if t and t.company_market_cap else ""
        alerts.append((cid, f"{_company_label(t, cid)}{cap}: missing from its benchmark - weight imputed, a best idea of {len(etfs)} ETF(s)"))
    for cid, etfs in sorted(zero.items(), key=lambda kv: -len(kv[1])):
        t = by_id.get(cid)
        facts = ", ".join(x for x in (
            f"cap ${t.company_market_cap / 1e9:,.1f}B" if t and t.company_market_cap else "no company cap",
            f"float {t.float_factor:.0%}" if t and t.float_factor is not None else None,
            f"region {t.region}" if t and t.region else None,
        ) if x)
        alerts.append((cid, f"{_company_label(t, cid)} ({facts}): benchmark weight 0, a best idea of {len(etfs)} ETFs"))
    for cid, p, n in sorted(moved, key=lambda m: -abs(m[2] - m[1])):
        alerts.append((cid, f"{_company_label(by_id.get(cid), cid)}: a best idea of {n} ETFs, {p} in the previous cycle"))
    held = fund_holding.fetch_held_companies() if alerts else {}
    out = [(cid, f"HELD by {', '.join(held[cid])} - {text}") for cid, text in alerts if cid in held]
    out += [(cid, text) for cid, text in alerts if cid not in held]
    for _cid, a in out:
        log.record_notice(f"Best ideas data alert: {a}")
    return out


def keep_alerts_for(stats: RunStats, company_ids: set[int] | None) -> None:
    """Keeps the data alerts (RunStats.found -> alerts, alert_companies) on the companies that can
    enter or leave a fund - `company_ids`: each fund's candidates (model_fund.FundChangesResult.candidates)
    and holdings - by decision, Dec 2026: an alert on a company no fund can take (SpaceX, 4% float,
    under every large-cap fund's minimum) isn't the manager's to act on. None keeps them all; an
    alert on no company (a failed check) is always kept."""
    kept = [(cid, text) for cid, text in stats.found if company_ids is None or cid is None or cid in company_ids]
    stats.alerts = [text for _cid, text in kept]
    stats.alert_companies = {}
    for cid, text in kept:
        if cid is not None:
            stats.alert_companies.setdefault(cid, []).append(text)


def summary(stats: RunStats) -> str:
    """The cron email's section: the totals, the data alerts, then a table of the ETFs."""
    alerts = [f"DATA ALERTS ({len(stats.alerts)}) - check before trusting the funds' changes:",
              *(f"  ! {a}" for a in stats.alerts), ""] if stats.alerts else []
    return "\n".join([
        "Best ideas",
        f"- {len(stats.etfs):,} ETFs available",
        f"- {stats.generated:,} with best ideas",
        f"- {sum(1 for e in stats.etfs if e.notes):,} with problems",
        "",
        *alerts,
        table(["ETF", "Date", "Priced", "Self", "Market", "Notes"], [[
            e.etf,
            f"{e.holding_date:%m-%d}" if e.holding_date else "-",
            f"{e.priced}/{e.total}" if e.total else "-",
            "-" if e.self_ideas is None else e.self_ideas,
            "-" if e.market_ideas is None else e.market_ideas,
            "; ".join(e.notes),
        ] for e in sorted(stats.etfs, key=lambda e: e.etf)]),
    ])


def record_problem(batch_run_id: int, provider: provider.Provider, etf: provider_etf.ProviderEtf, error: str, message: str | None) -> None:
    item_info = f"[Provider: '{provider.name}' ({provider.id}), ETF: '{etf.name}' ({etf.id})]"
    record = f"{item_info}\t{error}\t{message or ''}"
    log.record_status(record)
    batch_run_log.insert(batch_run_log.BatchRunLog(batch_run_id=batch_run_id, note=record))

def run(as_of_date: date | None = None, store: bool = True) -> RunStats:
    """
    Generates best ideas for every active provider ETF (status 'active' - the selection rules,
    modules/sec/etf_selection.py). When as_of_date is None (live),
    holdings and the market benchmarks are resolved as of "now". When given (the sim, the
    replay), the benchmarks are resolved as of that date and the holdings are those dated
    before it - what the cron's early run that day has (FMP publishes a day's file in the
    afternoon or evening UTC), so a replayed day never uses a file the live run couldn't.
    Without `store` (the eve-of-generation check, modules/cron/pre_generation.py) nothing is stored:
    the best ideas are computed against the latest stored benchmarks for their data alerts only.
    """
    # batch_run.process is varchar(20)
    process_name = ('best_ideas_generator' if as_of_date is None else 'sim_best_ideas_gen') if store \
        else ('best_ideas_dry_run' if as_of_date is None else 'sim_best_ideas_dry')
    log_prefix = ('' if as_of_date is None else f'[sim {as_of_date}] ') + ('' if store else '[dry run] ')
    try:
        batch_run_id = batch_run.insert(batch_run.BatchRun(process=process_name, activation='auto'))

        etfs_by_provider: dict[int, list[provider_etf.ProviderEtf]] = defaultdict(list)
        for pe in provider_etf.fetch_active():
            etfs_by_provider[pe.provider_id].append(pe)
        providers = sorted(provider.fetch_by_ids(list(etfs_by_provider)), key=lambda p: p.name)
        log.record_status(f"{log_prefix}Running Best Ideas Generator batch job ID {batch_run_id} - will proccess {len(providers)} providers.")

        stats = RunStats()

        # Benchmark snapshots and market weights, fetched once per benchmark (get_market_weights).
        _bm_cache: dict = {}
        blend_ids = etf_selection.benchmark_ids()      # each region's blend: a Global ETF's parts'


        for p in providers:
            pe_list = etfs_by_provider[p.id]
            log.record_status(f"Starting processing provider {p.name} with {len(pe_list)} ETFs")

            for pe in pe_list:
                etf_stats = EtfRunStats(etf=pe.ticker or pe.name or str(pe.id))
                stats.etfs.append(etf_stats)
                try:
                    # 1. Holdings for the latest holding date within the look-back window, with
                    #    duplicate lines summed or quarantined, plus market caps and master info.
                    inputs = prepare_etf_inputs(pe, before=as_of_date)
                    if inputs is None:
                        record_problem(batch_run_id=batch_run_id, provider=p, etf=pe, error=f"No holdings have been downloaded for the past {config.BestIdeas.LOOK_BACK_WINDOW} days", message=None)
                        etf_stats.notes.append(f"no holdings in {config.BestIdeas.LOOK_BACK_WINDOW} days")
                        continue
                    etf_stats.holding_date, etf_stats.priced, etf_stats.total = inputs.holding_date, len(inputs.holdings), inputs.total_holdings

                    # 2. Report quarantined duplicates (one record per ETF, not per ticker)
                    if inputs.quarantined:
                        details = "; ".join(
                            f"ticker_id={q.ticker_id} x{len(q.lines)} @ " + "/".join(f"{p_:.2f}" if p_ else "?" for p_ in q.implied_prices)
                            for q in inputs.quarantined
                        )
                        record_problem(batch_run_id=batch_run_id, provider=p, etf=pe, error="QUARANTINED DUPLICATES", message=f"{len(inputs.quarantined)} ticker(s) listed on several lines with inconsistent prices, excluded: {details}")
                        etf_stats.notes.append(f"{len(inputs.quarantined)} quarantined")

                    # 3. Identify and report stale tickers (no market cap within window)
                    for ticker_id in inputs.unpriced_ticker_ids:
                        record_problem(batch_run_id=batch_run_id, provider=p, etf=pe, error="STALE HOLDING", message=f"ticker_id={ticker_id} has no market cap for over {config.BestIdeas.DAYS_NO_MARKET_CAP} days")
                    if inputs.unpriced_ticker_ids:
                        etf_stats.notes.append(f"{len(inputs.unpriced_ticker_ids)} stale")

                    # 4. Coverage check, then 5. the best ideas - a Global ETF's per part (parts_of),
                    #    each its own top config.BestIdeas.MAX_BEST_IDEAS_PER_FUND, stored together
                    rows: dict[str, list[tuple]] = defaultdict(list)
                    for part in parts_of(inputs, blend_ids):
                        label = f"{part.part} part: " if part.part else ""
                        if part.coverage_ratio < config.BestIdeas.MIN_HOLDINGS_WITH_PRICES_PCT:
                            missing_count = part.total_holdings - len(part.holdings)
                            msg = f"{label}Coverage {part.coverage_ratio:.1%}. Missing {missing_count} market caps for holding date {part.holding_date.strftime('%Y-%m-%d')}"
                            record_problem(batch_run_id=batch_run_id, provider=p, etf=pe, error="Insufficient market cap coverage", message=msg)
                            etf_stats.notes.append(f"{label}coverage {part.coverage_ratio:.0%}, skipped")
                            continue

                        # 5a. Always generate self-benchmark best ideas
                        self_df = _find_best_ideas(part, config.BestIdeas.MAX_BEST_IDEAS_PER_FUND)
                        rows[best_idea.MODE_SELF] += best_idea.df_to_rows(self_df, provider_etf_id=pe.id, value_date=part.holding_date, benchmark_mode=best_idea.MODE_SELF, part=part.part)

                        # 5b. If it has a benchmark, also the market best ideas: each company against its
                        #     own style's benchmark where the region is split (US), its region's blend
                        #     elsewhere (International)
                        if part.etf.benchmark_id:
                            universe = get_market_weights(part.etf.benchmark_id, as_of_date, _bm_cache)
                            if universe.weights:
                                universe_df = _find_best_ideas(part, config.BestIdeas.MAX_BEST_IDEAS_PER_FUND, universe=universe)
                                rows[best_idea.MODE_MARKET] += best_idea.df_to_rows(universe_df, provider_etf_id=pe.id, value_date=part.holding_date, benchmark_mode=best_idea.MODE_MARKET, part=part.part)
                                stats.market_dates[pe.id] = part.holding_date
                                for r in universe_df.to_dict("records"):
                                    cid = int(r["ticker_id"])
                                    stats.market_ideas[cid].add(pe.id)
                                    if r.get("imputed"):
                                        stats.imputed[cid].add(pe.id)
                                    elif r["benchmark_weight"] == 0:
                                        stats.zero_weight[cid].add(pe.id)

                    for mode, mode_rows in rows.items():
                        if store:
                            best_idea.insert_bulk(pe.id, inputs.holding_date, mode, mode_rows)
                        else:
                            stats.rows += mode_rows
                    if best_idea.MODE_SELF in rows:
                        etf_stats.self_ideas = len(rows[best_idea.MODE_SELF])
                    if best_idea.MODE_MARKET in rows:
                        etf_stats.market_ideas = len(rows[best_idea.MODE_MARKET])

                except Exception as e:
                    record_problem(batch_run_id=batch_run_id, provider=p, etf=pe, error=f"{e}", message=None)
                    etf_stats.notes.append(f"error: {e}")

            log.record_status(f"Completed processing provider {p.name}")

        try:
            stats.found = list(data_alerts(stats))
            keep_alerts_for(stats, None)
        except Exception as e:     # a failed check mustn't lose the best ideas
            stats.found = [(None, f"the data alert checks failed: {e}")]
            keep_alerts_for(stats, None)
            log.record_error(f"{log_prefix}Best ideas data alerts failed: {e}")

        batch_run.update_completed_at(batch_run_id)
        log.record_status(f"{log_prefix}Finished Best Ideas Generator batch run on {len(stats.etfs)} etfs.\n")
        return stats

    except Exception as e:
        log.record_error(f"{log_prefix}Error in best ideas generator batch run: {e}")
        raise e
