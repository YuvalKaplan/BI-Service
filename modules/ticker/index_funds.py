"""
The market as the index funds see it, and where its size breakpoints fall.

The index funds (universe_etf: VTI, CRSP US Total Market, for the US; VEA, FTSE Developed All Cap
ex US, and VWO, FTSE Emerging All Cap, together International) hold nearly every listed company
at its float-adjusted weight. Weekly (refresh, on the generation day before the free float):

  1. Each fund's holdings are downloaded (FMP etf/holdings) and stored as a snapshot
     (universe_etf_holding), so every decision based on them can be traced back.
  2. A fund's lines are grouped into companies - by our company (share classes and listings of
     one company), else by the CUSIP's issuer part - and valued as float caps: the company's value
     in the fund times the fund's scale (float cap per $ held: median over our companies of free
     float x company cap / value). Stored on each line (float_cap).
  3. The market's breakpoints: the float cap at which its largest companies make up each coverage
     (config.IndexFunds.BREAKPOINT_COVERAGES) of its total float cap (market_breakpoint).

The breakpoints set size relative to the market rather than at fixed dollar lines:
  - each benchmark's large-cap cutoff is its market's breakpoint at benchmark.market_coverage
    (US 0.93 - the Russell 1000's share of the market; International 0.80), and a company is in
    when its whole company cap reaches it and at least config.IndexFunds.MIN_FLOAT_FACTOR of it floats (passes_large -
    the S&P / Russell way: membership on the whole cap, a minimum float);
  - the funds' large / mid_small filter and the universe screener use the same cutoffs
    (large_cutoffs);
  - the SEC ETF profiles size their stocks by the 0.70 / 0.90 breakpoints (Morningstar-style),
    and count the stocks the emerging fund holds (config.IndexFunds.EMERGING_FUNDS - FTSE's view: Korea is
    developed) as a fund's emerging-market share.
"""
import log
import statistics
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from modules import config
from modules.core import api_stocks
from modules.object import benchmark, market_breakpoint, ticker, universe_etf, universe_etf_holding
from modules.object.market_breakpoint import MarketBreakpoint
from modules.object.ticker import Ticker
from modules.object.universe_etf_holding import UniverseEtfHolding
from modules.ticker import company
from modules.ticker import util as tu
from modules.ticker.resolver import FUND_REASONS, TickerResolver

US = company.US
INTERNATIONAL = company.INTERNATIONAL
_PARTIAL_INCLUSION_SUFFIXES = ('.SS', '.SZ')


def inclusion(line: dict) -> float:
    """The share of its float the index holds a line's company at, where that isn't all of it."""
    return config.IndexFunds.CHINA_A_INCLUSION if (line.get('asset') or '').upper().endswith(_PARTIAL_INCLUSION_SUFFIXES) else 1.0


@dataclass
class Listings:
    """Our valid listings, indexed to match fund holding lines (symbol, then ISIN, then CUSIP)."""
    by_id: dict[int, Ticker]
    by_sym: dict
    by_isin: dict
    by_cusip: dict
    company_of: dict[int, int]            # listing id -> company id
    members: dict[int, list[Ticker]]      # company id -> its listings
    funds: set[str] = field(default_factory=set)   # FMP full symbols, ISINs, CUSIPs of the tickers FMP calls a fund / ETF
    by_name_token: dict[str, set[int]] = field(default_factory=dict)   # name token (util.name_tokens) -> listing ids


@dataclass
class RefreshStats:
    as_of: date | None = None
    lines: dict[str, int] = field(default_factory=dict)          # fund -> lines stored
    scale: dict[str, float] = field(default_factory=dict)        # fund -> float cap per $ held
    breakpoints: dict[tuple[str, float], tuple[float, int]] = field(default_factory=dict)  # (market, coverage) -> (float cap, companies)


def our_listings() -> Listings:
    all_t = ticker.fetch_all()
    by_id = {t.id: t for t in all_t}
    valid = [t for t in all_t if not t.invalid]
    resolver = TickerResolver(TickerResolver.POPULATE_TICKER)
    by_sym, by_isin, by_cusip = company.listing_index(valid, {t.id: resolver.get_full_symbol(t) for t in valid})
    company_of = {t.id: company.company_id(t, by_id) for t in valid}
    members: dict[int, list[Ticker]] = defaultdict(list)
    for t in valid:
        members[company_of[t.id]].append(t)
    funds = {k for t in all_t if t.invalid in FUND_REASONS for k in (resolver.get_full_symbol(t), t.isin, t.cusip) if k}
    by_name_token: dict[str, set[int]] = defaultdict(set)
    for t in valid:
        for tok in tu.name_tokens(t.name or ''):
            by_name_token[tok].add(t.id)
    return Listings(by_id=by_id, by_sym=by_sym, by_isin=by_isin, by_cusip=by_cusip, company_of=company_of, members=members,
                    funds=funds, by_name_token=dict(by_name_token))


def matched_listings(line: dict, ls: Listings) -> set[int]:
    """Our listings an FMP holding line (asset, isin, securityCusip) is - none for a note, option,
    right or warrant line (company.is_instrument_line), whatever symbol it carries."""
    if company.is_instrument_line(line.get('name')):
        return set()
    return (ls.by_sym.get(line.get('asset') or '') or ls.by_isin.get(line.get('isin') or '')
            or ls.by_cusip.get(line.get('securityCusip') or '') or set())


def is_fund_line(line: dict, ls: Listings) -> bool:
    """Whether an FMP holding line is a fund or ETF FMP knows - one of our tickers marked invalid
    as one (MAGS, XLV, QQQ, the GVMXX money-market fund), by symbol, ISIN or CUSIP."""
    return any(k and k in ls.funds for k in (line.get('asset'), line.get('isin'), line.get('securityCusip')))


def matched_ticker_id(line: dict, ls: Listings) -> int | None:
    """The ticker a holding line is: the listing its symbol is, else its company (by ISIN / CUSIP);
    none for a note, option, right or warrant line (company.is_instrument_line)."""
    if company.is_instrument_line(line.get('name')):
        return None
    by_symbol = ls.by_sym.get(line.get('asset') or '')
    if by_symbol:
        return min(by_symbol)
    companies = {ls.company_of[tid] for tid in matched_listings(line, ls)}
    return next(iter(companies)) if len(companies) == 1 else None


def names_agree(line: dict, tid: int, ls: Listings) -> bool:
    """Whether a holding line's name (as its company's, util.holding_line_name) could be the
    company of ticker `tid`: it matches one of its valid listings' names (util.names_match), or
    agrees on the first word - one a prefix of the other, abbreviations included ("ADV MICRO
    DEVICE" is Advanced Micro Devices, "SWATCH GROUP AG/THE CHF 0.45" The Swatch Group) - or either
    has none. Loose on purpose: only a name of another company altogether ("ERSTE GROUP BANK AG" on
    Emergent BioSolutions) lets the price check refute an identifier match."""
    name = tu.holding_line_name(line.get('name') or '')
    tokens = tu.name_tokens(name)
    cid = ls.company_of.get(tid, tid)
    members = ls.members.get(cid) or [t for t in [ls.by_id.get(tid)] if t]
    names = [tu.holding_line_name(t.name) for t in members if t.name]
    if not tokens or not names:
        return True

    def first_word(other: str) -> bool:
        theirs = tu.name_tokens(other)
        if not theirs:
            return True
        short, long_ = sorted((tokens[0], theirs[0]), key=len)
        return len(short) >= config.EtfDownloader.NAME_PREFIX_MIN and long_.startswith(short)

    return any(tu.names_match(name, n) or first_word(n) for n in names)


def matched_by_name(line: dict, ls: Listings, agrees: Callable[[int, dict], bool] | None = None) -> int | None:
    """The company a holding line with no symbol and no ISIN is by its name alone, among our valid
    listings: one company with a listing of the same name (util.names_equal - stricter than the
    FMP name search's names_match, as nothing verifies it after), else none (two companies of
    that name: "ICON PLC" is ICON plc or iCon Group). No FMP call - FMP's name search misses
    names our listings carry ("L'Oreal SA" searches for "oreal"). With `agrees` (company id, line ->
    whether the line's price agrees with it: line_price.PriceCheck.company_agrees) only the
    companies of that name it agrees with count - so a price also tells two of one name apart."""
    if line.get('asset') or line.get('isin') or not line.get('name') or company.is_instrument_line(line.get('name')):
        return None
    name = line['name']
    tokens = tu.name_tokens(tu.holding_line_name(name))
    candidates = {tid for tok in tokens for tid in ls.by_name_token.get(tok, ())}
    companies = {ls.company_of[tid] for tid in candidates if tu.names_equal(name, ls.by_id[tid].name or '')}
    if agrees is not None:
        companies = {cid for cid in companies if agrees(cid, line)}
    return next(iter(companies)) if len(companies) == 1 else None


def names_a_listing(line: dict, ls: Listings) -> bool:
    """Whether a holding line's name (as its company's, util.holding_line_name) matches any of our
    valid listings' loosely (util.names_match) - a listed company's line, even one we can't tell
    apart from another of that name."""
    name = tu.holding_line_name(line.get('name') or '')
    tokens = tu.name_tokens(name)
    return any(tu.names_match(name, tu.holding_line_name(ls.by_id[tid].name or ''))
               for tid in {tid for tok in tokens for tid in ls.by_name_token.get(tok, ())})


def _free_float(cid: int, ls: Listings) -> float | None:
    own = ls.by_id[cid].free_float if cid in ls.by_id else None
    return own if own is not None else next((t.free_float for t in ls.members[cid] if t.free_float is not None), None)


def company_float_caps(rows: list[dict], ls: Listings) -> tuple[dict[object, float], list[object], float]:
    """A fund's companies valued as float caps: ({company key: float cap}, the company key of each
    line, the fund's scale). A company's lines (share classes, listings) are one: grouped by our
    company, else by the CUSIP's issuer part (its first six characters), else the line alone."""
    keys: list[object] = []
    value: dict[object, float] = defaultdict(float)
    for i, r in enumerate(rows):
        companies = {ls.company_of[tid] for tid in matched_listings(r, ls)}
        cusip = r.get('securityCusip') or ''
        key = ('c', next(iter(companies))) if len(companies) == 1 else (('i', cusip[:6]) if len(cusip) >= 6 else ('l', i))
        keys.append(key)
        value[key] += (r.get('marketValue') or 0.0) / inclusion(r)
    ratios = [_free_float(k[1], ls) / 100 * ls.by_id[k[1]].company_market_cap / v for k, v in value.items()
              if k[0] == 'c' and v > 0 and k[1] in ls.by_id and ls.by_id[k[1]].company_market_cap and _free_float(k[1], ls)]
    if not ratios:
        raise Exception("No company to scale the fund's holdings by (no company cap and free float among its holdings)")
    scale = statistics.median(ratios)
    return {k: v * scale for k, v in value.items()}, keys, scale


def breakpoints(float_caps: list[float], coverages: list[float]) -> dict[float, tuple[float, int]]:
    """{coverage: (float cap, companies)}: the float cap of the company at which the largest ones
    make up `coverage` of the total, and how many there are down to it."""
    caps = sorted((c for c in float_caps if c > 0), reverse=True)
    total = sum(caps)
    out: dict[float, tuple[float, int]] = {}
    cumulative = 0.0
    pending = sorted(coverages)
    for n, cap in enumerate(caps, 1):
        cumulative += cap
        while pending and cumulative >= pending[0] * total:
            out[pending.pop(0)] = (cap, n)
        if not pending:
            break
    return out


def holdings_date(rows: list[dict]) -> date | None:
    """The date of a fund's FMP holdings (etf/holdings): its lines' latest updatedAt - None when
    they have none."""
    stamps = [r.get('updatedAt') for r in rows if r.get('updatedAt')]
    try:
        return datetime.fromisoformat(max(stamps)).date() if stamps else None
    except ValueError:
        return None


def summary(stats: RefreshStats) -> str:
    """The cron email's section: the breakpoints in use - each region's full-universe benchmark's
    (scripts/current_index_funds.py prints the others)."""
    lines = [f"Index funds {stats.as_of} - active breakpoints"]
    for market, coverage in sorted(full_universe_coverage().items(), key=lambda mc: mc[0] != US):
        coverage = round(float(coverage), 2)   # numeric column: a Decimal, not the float key
        point = stats.breakpoints.get((market, coverage))
        lines.append(f"- {market} {coverage:.0%}: " + (f"${point[0] / 1e9:,.1f}B ({point[1]:,} companies)" if point else "none"))
    return "\n".join(lines)


def refresh(as_of: date | None = None) -> RefreshStats:
    """Downloads every enabled index fund's holdings, stores them (with each line's company float
    cap) and the market breakpoints they give. Raises when a fund's holdings can't be fetched or
    valued - the stored snapshot and breakpoints then stay as they were."""
    funds = universe_etf.fetch_enabled()
    if not funds:
        raise Exception("No enabled index funds in universe_etf.")
    ls = our_listings()
    rows = {}
    for f in funds:
        rows[f.symbol] = api_stocks.get_etf_holdings(f.symbol)
        if not rows[f.symbol]:
            raise Exception(f"No holdings for index fund {f.symbol} - snapshot and breakpoints left as they were.")

    stats = RefreshStats()
    market_caps: dict[str, dict[object, float]] = defaultdict(dict)   # market -> company key -> float cap
    snapshots = []
    for f in sorted(funds, key=lambda f: f.market != US):              # US first: a company both hold is US
        caps, keys, scale = company_float_caps(rows[f.symbol], ls)
        stats.scale[f.symbol] = scale
        for key, cap in caps.items():
            # One of our companies counts once, in the first market holding it; issuer / line keys
            # are per fund, so only deduplicated within a market.
            if key[0] == 'c' and any(key in caps_of for caps_of in market_caps.values()):
                continue
            market_caps[f.market].setdefault(key, cap)
        when = datetime.combine(holdings_date(rows[f.symbol]) or date.today(), datetime.min.time())
        snapshots.append((f, when, [UniverseEtfHolding(
            universe_etf_id=f.id, holding_date=when, ticker_id=matched_ticker_id(r, ls),
            shares=r.get('sharesNumber'), market_value=r.get('marketValue'),
            weight=(r['weightPercentage'] / 100) if r.get('weightPercentage') is not None else None,
            symbol=r.get('asset') or None, name=r.get('name') or None, isin=r.get('isin') or None,
            cusip=r.get('securityCusip') or None, float_cap=caps[keys[i]],
        ) for i, r in enumerate(rows[f.symbol])]))

    stats.as_of = max(when for _f, when, _items in snapshots).date()
    points = []
    for market, caps in market_caps.items():
        for coverage, (cap, n) in breakpoints(list(caps.values()), config.IndexFunds.BREAKPOINT_COVERAGES).items():
            stats.breakpoints[(market, coverage)] = (cap, n)
            points.append(MarketBreakpoint(as_of_date=stats.as_of, market=market, coverage=coverage, float_cap=cap, companies=n))

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    for f, when, items in snapshots:
        universe_etf_holding.replace_snapshot(f.id, when, items)
        universe_etf.set_last_downloaded(f.id, now)
        stats.lines[f.symbol] = len(items)
    market_breakpoint.replace_for_date(stats.as_of, points)
    log.record_status(summary(stats))
    return stats


def snapshot(as_of: date | None = None, refresh_stale: bool = True) -> dict[str, tuple[str, list[dict]]]:
    """{fund: (market, lines)}: each enabled index fund's stored holdings from the latest date on or
    before as_of, as FMP-shaped lines (asset, isin, securityCusip, sharesNumber, marketValue,
    weightPercentage) with their float_cap and ticker_id. A fund with no snapshot, or one older
    than config.IndexFunds.SNAPSHOT_MAX_AGE_DAYS, is downloaded first (refresh) - unless refresh_stale is False
    (the daily company region refresh reads whatever is stored)."""
    as_of = as_of or date.today()

    def read() -> tuple[dict, bool]:
        out, stale = {}, False
        for f in universe_etf.fetch_enabled():
            items = universe_etf_holding.fetch_latest(f.id, as_of)
            if not items or (as_of - items[0].holding_date.date()).days > config.IndexFunds.SNAPSHOT_MAX_AGE_DAYS:
                stale = True
            out[f.symbol] = (f.market, [{
                'asset': h.symbol or '', 'isin': h.isin or '', 'securityCusip': h.cusip or '', 'name': h.name,
                'sharesNumber': h.shares, 'marketValue': h.market_value,
                'weightPercentage': h.weight * 100 if h.weight is not None else None,
                'float_cap': h.float_cap, 'ticker_id': h.ticker_id,
            } for h in items])
        return out, stale

    out, stale = read()
    if refresh_stale and stale and as_of >= date.today() - timedelta(days=1):
        refresh()
        out, _ = read()
    return out


def market_holdings(as_of: date | None = None) -> dict[int, dict[str, float]]:
    """{company id (company.company_id): {market: float cap}}: the markets whose index funds hold
    each company in the stored snapshot (no download), by any of its listings (matched_listings:
    FMP full symbol, then ISIN, then CUSIP), at the largest float cap a fund of that market gives
    it. The float caps are recomputed from the stored lines with today's company grouping
    (company_float_caps), not read from the snapshot: valued while Macy's was wrongly grouped under
    Mahindra, VWO's line FMP files under Macy's symbol carried Mahindra's whole float cap."""
    return by_market(*fund_holdings(as_of))


def by_market(by_fund: dict[int, dict[str, float]], market_of: dict[str, str]) -> dict[int, dict[str, float]]:
    """fund_holdings' {company id: {fund: float cap}} as {company id: {market: float cap}}, the
    largest float cap a fund of the market gives it."""
    out: dict[int, dict[str, float]] = defaultdict(dict)
    for cid, funds in by_fund.items():
        for fund, cap in funds.items():
            market = market_of[fund]
            out[cid][market] = max(out[cid].get(market, 0.0), cap)
    return out


def fund_holdings(as_of: date | None = None) -> tuple[dict[int, dict[str, float]], dict[str, str]]:
    """({company id: {fund: float cap}}, {fund: market}): each index fund holding each company in
    the stored snapshot (no download) - market_holdings by fund, for the company's market class
    (config.IndexFunds.EMERGING_FUNDS: VWO emerging, VEA developed)."""
    ls = our_listings()
    out: dict[int, dict[str, float]] = defaultdict(dict)
    market_of: dict[str, str] = {}
    for fund, (market, lines) in snapshot(as_of, refresh_stale=False).items():
        market_of[fund] = market
        if not lines:
            continue
        caps, _keys, _scale = company_float_caps(lines, ls)
        for key, cap in caps.items():
            if key[0] == 'c':
                out[key[1]][fund] = max(out[key[1]].get(fund, 0.0), cap)
    return out, market_of


def market_class_holdings(by_fund: dict[int, dict[str, float]], market_of: dict[str, str]) -> dict[int, dict[str, float]]:
    """{company id: {market class: float cap}} of the International index funds holding each company
    (fund_holdings): an emerging fund's (config.IndexFunds.EMERGING_FUNDS) is emerging, the others' developed."""
    out: dict[int, dict[str, float]] = defaultdict(dict)
    for cid, funds in by_fund.items():
        for fund, cap in funds.items():
            if market_of.get(fund) == US:
                continue
            cls = company.EMERGING if fund in config.IndexFunds.EMERGING_FUNDS else company.DEVELOPED
            out[cid][cls] = max(out[cid].get(cls, 0.0), cap)
    return out


def cutoff(market: str, coverage: float, as_of: date | None = None) -> float:
    """The market's breakpoint at this coverage from the latest snapshot on or before as_of (the
    earliest one for a date before breakpoints were kept). With none stored yet, the index funds
    are downloaded first."""
    as_of = as_of or date.today()
    found = market_breakpoint.fetch_float_cap(market, coverage, as_of)
    if found is None:
        refresh()
        found = market_breakpoint.fetch_float_cap(market, coverage, as_of)
    if found is None:
        raise Exception(f"No {market} market breakpoint at {coverage:.0%} - the index funds couldn't be read.")
    return found[1]


def full_universe_coverage() -> dict[str, float]:
    """{region: coverage} of each region's full-universe benchmark (the enabled large-cap blend /
    core row) - the large-cap line the funds' filter and the screener share with it."""
    out: dict[str, float] = {}
    for b in benchmark.fetch_all():
        if b.cap_type == 'large' and benchmark.is_blend(b):
            out.setdefault(b.region, b.market_coverage)
    if not out:
        raise Exception("No enabled large-cap blend benchmark to take the large-cap coverage from.")
    return out


def large_cutoffs(as_of: date | None = None) -> dict[str, float]:
    """{region: large-cap cutoff} as of the date: each region's full-universe benchmark's."""
    return {region: cutoff(region, coverage, as_of) for region, coverage in full_universe_coverage().items()}


def passes_large(whole_cap: float | None, float_factor: float | None, cut: float | None) -> bool:
    """The S&P / Russell way: the whole company cap reaches the cutoff, and at least
    config.IndexFunds.MIN_FLOAT_FACTOR of it floats (no factor known: not held against it)."""
    if not whole_cap or cut is None:
        return False
    return whole_cap >= cut and (float_factor is None or float_factor >= config.IndexFunds.MIN_FLOAT_FACTOR)
