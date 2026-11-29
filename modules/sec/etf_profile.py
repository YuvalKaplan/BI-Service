"""
Finds the actively managed equity funds among the SEC active ETFs (sec_active_etf) from their FMP
data, and places them - with a profile of what they hold - in the provider tables (provider,
provider_etf). The selection rules (modules/sec/etf_selection.py) then decide which of them feed
best ideas; their holdings are downloaded by modules/cron/etf_downloader.py.

Per fund, two FMP calls: etf/info (asset class, provider, description, website, AUM, NAV,
inception, sector weights) and etf/holdings. The reference for a fund's stocks is the index funds'
stored snapshot (modules/ticker/index_funds.py - universe_etf: VTI for the US, VEA + VWO for
International; downloaded on the generation day): a stock the US fund holds is US, one the international
funds hold is international, and each carries its company's float cap. A stock is large when its
float cap reaches its market's 70% breakpoint (the companies making up the top 70% of the
market's float cap), small below the 90% one, mid in between - Morningstar-style.

A fund's strategy (classify): leveraged_inverse (its N-CEN says it seeks a multiple / inverse of
an index, FMP's asset class, or its name), fund_of_funds (its N-CEN - left out), buffer and
option_income (its name - FMP files many under equity), then FMP's asset class; equity needs an
equity (or no) asset class and at least config.EtfProfile.EQUITY_MIN_WEIGHT of the fund in stock lines. Only equity
funds go in provider_etf, profiled by region (US / International / Global), cap size (large / mid /
small / smid / all), value / growth (large-cap funds, from our tickers' style_type), sector
weights (FMP's, else our tickers' sectors), country weights and emerging-market share.

Region, countries and the emerging share go by our company where a line is one (its listings, by
symbol / ISIN / CUSIP) - ADR lines aren't in the index funds, so a fund of them would otherwise
pass for US. Region is the company's region (ticker.region, primary listing - the benchmarks'
rule: Accenture is US), else the market of the index fund holding the stock; country is the
company's domicile (ticker.country), a US-region company counting as US; emerging is held by an
emerging index fund (config.IndexFunds.EMERGING_FUNDS - FTSE's view), the company's else the line's.
The index fallback matters for a new fund: its small caps aren't our tickers until its holdings
are downloaded. A fund's stocks (stock_holdings, stock_weight, the cap size) are the lines the index
funds hold, by symbol / ISIN / CUSIP, or that are one of our companies an index fund holds - an ADR
line (SNY, NVS, GSK) counts as its company's index stock: by identifiers alone, a fund holding ADRs
had too few holdings and no cap size. An equity fund whose holdings show an option or an equity-linked note is marked
(provider_etf.contracts_found, etf_selection.is_contract_line): the selection keeps it out for
good. A provider ETF no longer equity keeps its row with its
new strategy, and the selection makes it inactive. Every checked fund's strategy is kept in
sec_etf_classification, so it's checked again only after config.EtfProfile.PROFILE_REFRESH_DAYS (an active fund:
config.EtfProfile.PROFILE_REFRESH_DAYS_ACTIVE) or a newer filing. It runs right after the N-CEN update
(scripts/current_sec_active_etfs.py, by hand once a month - the SEC blocks the hosted cron's IP),
so every fund is due each time.
"""
import log
import re
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from collections import Counter, defaultdict
from modules import config
from modules.core import api_stocks
from modules.object import batch_run, provider, provider_etf, sec_active_etf, sec_etf_classification
from modules.object.batch_run import BatchRun
from modules.object.provider_etf import ProviderEtf, ACTIVE
from modules.object.sec_active_etf import SecActiveEtf
from modules.object.sec_etf_classification import SecEtfClassification
from modules.sec import etf_selection, ncen
from modules.sec.etf_selection import SelectionStats
from modules.ticker import company, index_funds


EQUITY = etf_selection.EQUITY
REGION_US, REGION_INTERNATIONAL, REGION_GLOBAL = 'US', 'International', 'Global'

# Leveraged / inverse by name (the N-CEN flag and FMP's asset class catch most): 2x, 1.5x, Bull /
# Bear, Inverse, Leveraged, "Daily Target" - not "Ultra-Short", "Short Duration" or "Short-Term" bonds.
_LEVERAGED_NAME = re.compile(r'\b\d+(\.\d+)?x\b|\bleveraged\b|\binverse\b|\bbull\b|\bbear\b|\bdaily target\b'
                             r'|\bshort (qqq|spy|s&p|nasdaq|russell|dow|bitcoin|ether)', re.IGNORECASE)
_BUFFER_NAME = re.compile(r'buffer|defined outcome|\bfloor\b|structured (alt )?protection|\bbarrier\b'
                          r'|downside (hedged|protection)|hedged equity|\bprotected\b', re.IGNORECASE)
_OPTION_INCOME_NAME = re.compile(r'covered call|options? income|premium income|buy-?write|\b0dte\b|autocallable'
                                 r'|high income|income target|option strateg|weeklypay|yieldmax|enhanced options',
                                 re.IGNORECASE)
# A holding line that isn't a stock, by words that also occur in company names (Forward Air,
# Treasury Wine Estates, SHO-BOND, Prosegur Cash) - so only for the lines no ticker of ours
# matches, after a fund or ETF FMP knows (index_funds.is_fund_line): cash and currencies (also FX
# forward legs like "GBP261015"), money-market funds and sweeps, futures, swaps, forwards and
# options by word, bills, notes and bonds. Notes, options, rights, warrants and private holdings
# described as such ("ELN", "6.25%", "C @ 390") are company.is_instrument_line, checked first.
# Never "fund" or "trust": Nippon Building Fund and Northern Trust are stocks. Stocks FMP lists by
# name only (JADE's Samsung, SK Hynix, Bajaj Finance: no symbol, ISIN or CUSIP) are everything else.
# Also FX forward and spot legs as funds name them ("KRW/USD FWD 20111018 USD", "USDTWD", "USD/HKD
# SPT" - EMEQ's were 17% of its weight), contracts for difference ("HDFC BANK LIMITED CITI ICG
# CFD"), index futures by contract month and date ("IBEX 35 INDX FUTR DEC26 XMRV 20261218"), a
# fund's own ETF subsidiaries ("ARK BITCOIN ETF HOLDCO"), money-market ("DREY INST PREF GOV MM
# INS") and collateral ("JH CTF", John Hancock's collateral trust) funds.
_CURRENCY_CODES = ('usd|eur|gbp|jpy|chf|cad|aud|nzd|hkd|sgd|cny|cnh|inr|krw|twd|sek|nok|dkk|brl|ils|aed|thb|zar|mxn'
                   '|sar|qar|kwd|idr|myr|php|pln|huf|czk|try|egp|vnd|clp|cop|pen|kzt')
_NON_STOCK_NAME = re.compile(
    r'\bcash\b|^cash[a-z]{3}$|^[a-z]{3}_cash$|\bcsh\b|money market|\bmmf\b|\bmmkt\b|\bliquidity fund\b|\bsweep\b|\bstif\b'
    r'|\b(?:prime|government|govt|treasury) money\b|\bmoney portfolio\b|\bgovt\b|\b(?:u\.?s\.?|preferred) government\b'
    r'|\bgovernment (?:mm|portfolio)\b|\binstl\b|\binstitutional funds?\b|securities lending'
    r'|treasury|\btrsr?y\b|\bt-?bills?\b|\bbills?\b|\bnotes?\b|\bbonds?\b'
    r'|\b(?:gov|govt|treas|prime|inst)\b.*\bmm\b|^jh ctf$'
    r'|\bfutures?\b|\bfut\b|\bfutr\b|\bfut(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)\d{2}\b|\bemini?\b'
    r'|\b(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)\d{2}\b.*\b20\d{6}$'
    r'|\boptions?\b|\bcall\b|\bput\b|\bswaps?\b|\bforwards?\b|\bfwd\b|\bspt\b|\bcfd\b|\bfx\b|\brepo\b|\betfs?\b'
    r'|receivable|payable|pending dividends?|\bmargin\b|collateral|\bdeposits?\b|\bbalance with\b'
    r'|net (?:other|current) assets|other assets|\bliabilities\b'
    r'|\b(us|u\.s\.|united states|canadian|australian|hong kong|singapore|new zealand|(?:new )?taiwan(?: new)?) dollars?\b'
    r'|\beuro\b|pound sterling|\b(?:uk|british) pounds?\b|\begyptian pound\b'
    r'|\bjapanese yen\b|\byen\b|\bkron[ae]\b|swiss franc|\bwon\b|\brupees?\b|\brupiah\b|\byuan\b|renminbi'
    r'|\bpesos?\b|\bbrazilian real\b|\bshekel\b|\bsheqel\b|\bdirham\b|\bbaht\b|\bdinars?\b'
    r'|\b(?:saudi(?: arabian?)?|qatari|omani) r(?:iy|i|y)als?\b|\bsouth african rand\b|\bturkish lira\b'
    r'|\bzloty\b|\bringgit\b|\bforint\b|\bkoruna\b|^[a-z]+ currency$'
    r'|^(?:' + _CURRENCY_CODES + r')(?:' + _CURRENCY_CODES + r')?$'
    r'|^[a-z]{3}\d{6}$|^[a-z]{3}/[a-z]{3}$', re.IGNORECASE)
# A US mutual fund's symbol (a money-market fund: GVMXX, PGLXX) - five letters, the fifth X
_MUTUAL_FUND_SYMBOL = re.compile(r'^[A-Z]{4}X$')


@dataclass
class IndexStock:
    fund: str            # the index fund holding it
    market: str          # 'US' | 'International'
    float_cap: float     # USD


@dataclass
class Reference:
    """Built once per run: the index funds' stocks (stored snapshot), the size breakpoints, and our
    listings and companies for region, country, emerging share and value / growth."""
    index: dict[str, IndexStock]                  # symbol / ISIN / CUSIP -> the index stock
    large_min: dict[str, float]                   # market -> float cap of the 70% breakpoint
    small_below: dict[str, float]                 # market -> float cap of the 90% breakpoint
    listings: index_funds.Listings
    style_of: dict[int, str | None]               # company id -> style_type
    fund_of: dict[int, str]                       # company id -> the index fund holding it
    stock_of: dict[int, IndexStock]               # company id -> its index stock (a line of the company not
                                                  # in the index funds by identifier - an ADR - counts as it)
    region_of: dict[int, str | None]              # company id -> region (ticker.region)
    country_of: dict[int, str | None]             # company id -> domicile (ticker.country), US for a US-region company


@dataclass
class Profile:
    strategy: str | None
    asset_class: str | None
    holdings_lines: int = 0
    stock_holdings: int = 0
    equity_weight: float | None = None
    stock_weight: float | None = None
    top10_weight: float | None = None
    us_weight: float | None = None
    region: str | None = None
    avg_float_cap: float | None = None
    large_weight: float | None = None
    mid_weight: float | None = None
    small_weight: float | None = None
    cap_size: str | None = None
    value_weight: float | None = None
    growth_weight: float | None = None
    style_coverage: float | None = None
    value_growth: str | None = None
    sector_weights: dict | None = None
    top_sector: str | None = None
    top_sector_weight: float | None = None
    country_weights: dict | None = None
    top_country: str | None = None
    top_country_weight: float | None = None
    emerging_weight: float | None = None


@dataclass
class ProfileRunStats:
    checked: int = 0
    failed: list[str] = field(default_factory=list)          # "TICKER: error"
    not_on_fmp: int = 0
    by_strategy: Counter = field(default_factory=Counter)
    equity_by_region: Counter = field(default_factory=Counter)
    equity_by_cap: Counter = field(default_factory=Counter)
    etfs_added: int = 0
    etfs_updated: int = 0
    no_longer_equity: int = 0                                 # provider ETFs whose profile isn't equity any more
    sectors_from_holdings: int = 0                            # equity funds FMP has no sector weights for
    no_country_weights: int = 0                               # equity funds too few of whose stocks are our companies
    with_contracts: int = 0                                   # equity funds whose holdings show options / equity-linked notes
    selection: SelectionStats | None = None


def _keys(line: dict) -> list[str]:
    return [k for k in (line.get('asset'), line.get('isin'), line.get('securityCusip')) if k]


def _line_company(line: dict, listings: index_funds.Listings) -> int | None:
    """The one company of ours a holding line is (its listings by symbol, ISIN or CUSIP), or None."""
    companies = {listings.company_of[tid] for tid in index_funds.matched_listings(line, listings)}
    return next(iter(companies)) if len(companies) == 1 else None


def build_reference(as_of: date | None = None) -> Reference:
    """The index funds' stocks from their stored snapshot (refreshed first when it's more than a
    week old), the 70% / 90% breakpoints per market, and our listings and companies."""
    index: dict[str, IndexStock] = {}
    fund_of: dict[int, str] = {}
    stock_of: dict[int, IndexStock] = {}
    snapshot = index_funds.snapshot(as_of)
    listings = index_funds.our_listings()
    for fund, (market, rows) in sorted(snapshot.items(), key=lambda kv: kv[1][0] != index_funds.US):  # US first
        for r in rows:
            stock = None
            if r.get('float_cap') and not company.is_instrument_line(r.get('name')):
                stock = IndexStock(fund=fund, market=market, float_cap=r['float_cap'])
                for key in _keys(r):
                    index.setdefault(key, stock)
            cid = _line_company(r, listings)
            if cid is not None:
                fund_of.setdefault(cid, fund)
                if stock is not None:
                    stock_of.setdefault(cid, stock)
    markets = {market for market, _rows in snapshot.values()}
    region_of = {cid: listings.by_id[cid].region for cid in listings.members if cid in listings.by_id}
    return Reference(
        index=index,
        large_min={m: index_funds.cutoff(m, config.EtfProfile.LARGE_COVERAGE, as_of) for m in markets},
        small_below={m: index_funds.cutoff(m, config.EtfProfile.MID_COVERAGE, as_of) for m in markets},
        listings=listings,
        style_of={cid: listings.by_id[cid].style_type for cid in listings.members if cid in listings.by_id},
        fund_of=fund_of,
        stock_of=stock_of,
        region_of=region_of,
        country_of={cid: 'US' if region_of.get(cid) == REGION_US else company.company_country(members, cid)
                    for cid, members in listings.members.items()},
    )


def classify(etf: SecActiveEtf, asset_class: str | None, equity_weight: float | None) -> str:
    """The fund's strategy - see the module docstring. Only 'equity' goes in the test tables."""
    name = etf.fund_name or ''
    ac = (asset_class or '').lower()
    if etf.is_multiple_inverse or 'leveraged' in ac or 'inverse' in ac or _LEVERAGED_NAME.search(name):
        return 'leveraged_inverse'
    if etf.is_fund_of_funds:
        return 'fund_of_funds'
    if _BUFFER_NAME.search(name):
        return 'buffer'
    if _OPTION_INCOME_NAME.search(name):
        return 'option_income'
    for word, strategy in (('fixed income', 'fixed_income'), ('bond', 'fixed_income'), ('multi', 'multi_asset'),
                           ('alternative', 'alternative'), ('commodit', 'commodity'), ('currenc', 'currency')):
        if word in ac:
            return strategy
    if not ac or 'equity' in ac or 'real estate' in ac:
        if equity_weight is not None and equity_weight >= config.EtfProfile.EQUITY_MIN_WEIGHT:
            return EQUITY
        return 'equity_mixed' if ac else 'other'
    return 'other'


def index_stock(line: dict, ref: Reference) -> IndexStock | None:
    """The index stock a holding line is: by its symbol / ISIN / CUSIP, else through its company of
    ours (an ADR line - the index funds hold the home listing)."""
    key = next((k for k in _keys(line) if k in ref.index), None)
    if key is not None:
        return ref.index[key]
    cid = _line_company(line, ref.listings)
    return ref.stock_of.get(cid) if cid is not None else None


def is_stock_line(line: dict, stock: IndexStock | None, listings: index_funds.Listings | None = None) -> bool:
    """Whether an FMP holding line is a stock: never a note, option, right or warrant described as
    one (company.is_instrument_line - first, as it may carry its issuer's symbol: "JPMORGAN CHASE
    ELN 08/27" as JPM matches VTI's JPM); one the index funds hold is; a fund or ETF FMP knows
    (index_funds.is_fund_line, with our listings) isn't; else by its symbol and name (_NON_STOCK_NAME)."""
    name = (line.get('name') or '').strip()
    if company.is_instrument_line(name):
        return False
    if stock is not None:
        return True
    if listings is not None and index_funds.is_fund_line(line, listings):
        return False
    if not name and not line.get('asset'):
        return False
    return not _MUTUAL_FUND_SYMBOL.match(line.get('asset') or '') and not _NON_STOCK_NAME.search(name)


def profile_fund(etf: SecActiveEtf, info: dict | None, holdings: list[dict], ref: Reference) -> Profile:
    """A fund's strategy and, for an equity fund, its region, cap size, value / growth, sectors,
    countries and emerging share. Weights are shares of the fund's positive holding weight."""
    asset_class = (info or {}).get('assetClass') or None
    lines = [r for r in holdings if (r.get('weightPercentage') or 0) > 0]
    total = sum(r['weightPercentage'] for r in lines)
    p = Profile(strategy=None, asset_class=asset_class, holdings_lines=len(holdings))
    matched: list[tuple[float, IndexStock | None]] = []
    stock: list[tuple[float, IndexStock]] = []
    if total > 0:
        matched = [(r['weightPercentage'] / total, index_stock(r, ref)) for r in lines]
        stock = [(w, s) for w, s in matched if s is not None]
        p.equity_weight = sum(w for (w, s), r in zip(matched, lines) if is_stock_line(r, s, ref.listings))
        p.stock_weight = sum(w for w, _ in stock)
        p.stock_holdings = len(stock)
        p.top10_weight = sum(sorted((r['weightPercentage'] / total for r in lines), reverse=True)[:10])
    p.strategy = classify(etf, asset_class, p.equity_weight)
    if p.strategy != EQUITY:
        return p

    # Each line's weight, its company of ours (or None) and its index stock (or None)
    owned = [(w, _line_company(r, ref.listings), s) for (w, s), r in zip(matched, lines)]

    # Region: each stock's company region (the benchmarks' rule), else its index fund's market
    markets, placed = _tally((w, ref.region_of.get(cid) or (s.market if s else None)) for w, cid, s in owned)
    if placed >= config.EtfProfile.MIN_COVERAGE:
        p.us_weight = markets.get(index_funds.US, 0.0) / placed
        p.region = REGION_US if p.us_weight >= config.EtfProfile.US_MIN else (REGION_INTERNATIONAL if p.us_weight <= 1 - config.EtfProfile.US_MIN else REGION_GLOBAL)

    # Emerging: held by an emerging index fund - the company (so an ADR counts), else the line itself
    funds, placed = _tally((w, ref.fund_of.get(cid) or (s.fund if s else None)) for w, cid, s in owned)
    if placed >= config.EtfProfile.MIN_COVERAGE:
        p.emerging_weight = sum(v for f, v in funds.items() if f in config.IndexFunds.EMERGING_FUNDS) / placed

    if p.stock_weight and p.stock_weight >= config.EtfProfile.MIN_COVERAGE:
        sw = p.stock_weight
        p.avg_float_cap = sum(w * s.float_cap for w, s in stock) / sw
        p.large_weight = sum(w for w, s in stock if s.float_cap >= ref.large_min[s.market]) / sw
        p.small_weight = sum(w for w, s in stock if s.float_cap < ref.small_below[s.market]) / sw
        p.mid_weight = max(0.0, 1 - p.large_weight - p.small_weight)
        p.cap_size = ('large' if p.large_weight >= config.EtfProfile.LARGE_MIN else 'small' if p.small_weight >= config.EtfProfile.SMALL_MIN
                      else 'mid' if p.mid_weight >= config.EtfProfile.MID_MIN else 'smid' if p.mid_weight + p.small_weight >= config.EtfProfile.SMID_MIN else 'all')

    if p.cap_size == 'large':  # value / growth only for large-cap funds, from our companies' style
        styled, classified = _tally((w, ref.style_of.get(cid)) for w, cid, _s in owned)
        p.style_coverage = classified / p.equity_weight if p.equity_weight else None
        if classified > 0:
            p.value_weight = styled['value'] / classified
            p.growth_weight = styled['growth'] / classified
            if p.style_coverage and p.style_coverage >= config.EtfProfile.STYLE_MIN_COVERAGE:
                p.value_growth = 'value' if p.value_weight >= config.EtfProfile.STYLE_MIN else 'growth' if p.growth_weight >= config.EtfProfile.STYLE_MIN else 'blend'

    sectors = {s.get('industry'): (s.get('exposure') or 0) / 100 for s in (info or {}).get('sectorsList') or []
               if s.get('industry') and (s.get('exposure') or 0) > 0}
    if not sectors:
        sectors = holding_sectors(owned, ref, p.equity_weight)
    if sectors:
        p.sector_weights = dict(sorted(sectors.items(), key=lambda kv: -kv[1]))
        top = next(((k, v) for k, v in p.sector_weights.items() if not k.lower().startswith('cash')), None)
        if top:
            p.top_sector, p.top_sector_weight = top

    countries = holding_countries(owned, ref, p.equity_weight)
    if countries:
        p.country_weights = dict(sorted(countries.items(), key=lambda kv: -kv[1]))
        p.top_country, p.top_country_weight = next(iter(p.country_weights.items()))
    return p


Owned = list[tuple[float, int | None, IndexStock | None]]   # (weight, company id, index stock) per line


def _tally(pairs: Iterable[tuple[float, str | None]]) -> tuple[dict[str, float], float]:
    """({key: weight} over the pairs with a key, their total weight)."""
    out: dict[str, float] = defaultdict(float)
    for w, key in pairs:
        if key:
            out[key] += w
    return out, sum(out.values())


def _company_shares(owned: Owned, of_company: Callable[[int], str | None], equity_weight: float | None,
                    min_coverage: float) -> dict[str, float]:
    """Each line resolving to one of our companies weighs in that company's of_company, as shares
    of the classified weight - {} unless that covers min_coverage of the fund's stock lines."""
    if not equity_weight:
        return {}
    weights, classified = _tally((w, of_company(cid) if cid is not None else None) for w, cid, _s in owned)
    if classified < min_coverage * equity_weight:
        return {}
    return {k: w / classified for k, w in weights.items()}


def holding_sectors(owned: Owned, ref: Reference, equity_weight: float | None) -> dict[str, float]:
    """Sector weights from our tickers when FMP has none (ticker.sector), when they cover
    config.EtfProfile.SECTOR_MIN_COVERAGE of the fund's stock lines."""
    by_id = ref.listings.by_id
    return _company_shares(owned, lambda cid: by_id[cid].sector if cid in by_id else None, equity_weight,
                           config.EtfProfile.SECTOR_MIN_COVERAGE)


def holding_countries(owned: Owned, ref: Reference, equity_weight: float | None) -> dict[str, float]:
    """Country weights from our companies (domicile; a US-region company counts as US), when they
    cover config.EtfProfile.COUNTRY_MIN_COVERAGE of the fund's stock lines."""
    return _company_shares(owned, ref.country_of.get, equity_weight, config.EtfProfile.COUNTRY_MIN_COVERAGE)


def _targets(refresh_all: bool, as_of: date) -> list[SecActiveEtf]:
    current = [e for e in sec_active_etf.fetch_current(ncen.filed_since(as_of)) if e.ticker]
    if refresh_all:
        return current
    checked = sec_etf_classification.fetch_all()
    active = {e.sec_series_id for e in provider_etf.fetch_all() if e.status == ACTIVE and e.sec_series_id}
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    out = []
    for e in current:
        c = checked.get(e.series_id)
        stale = now - timedelta(days=config.EtfProfile.PROFILE_REFRESH_DAYS_ACTIVE if e.series_id in active else config.EtfProfile.PROFILE_REFRESH_DAYS)
        if c is None or c.fmp_error or c.updated_at is None or c.updated_at < stale or (e.updated_at and c.updated_at < e.updated_at):
            out.append(e)
    return out


def _fetch(etf: SecActiveEtf) -> tuple[SecActiveEtf, dict | None, list[dict], Exception | None]:
    try:
        info = api_stocks.get_etf_info(etf.ticker)
        holdings = api_stocks.get_etf_holdings(etf.ticker)
        return etf, info, holdings, None
    except Exception as e:
        return etf, None, [], e


def _save_equity(etf: SecActiveEtf, info: dict, holdings: list[dict], p: Profile, stats: ProfileRunStats) -> None:
    provider_id = provider.ensure_by_name(info.get('etfCompany') or etf.adviser_name or etf.registrant_name or 'Unknown')
    inception = info.get('inceptionDate')
    etf_id, inserted = provider_etf.upsert_profile(ProviderEtf(
        provider_id=provider_id, sec_series_id=etf.series_id,
        region=p.region, name=info.get('name') or etf.fund_name, description=info.get('description'),
        isin=info.get('isin') or None, ticker=etf.ticker, cap_type=p.cap_size, style_type=p.value_growth,
        trading_since=datetime.fromisoformat(inception) if inception else None, website=info.get('website') or None,
        asset_class=p.asset_class, strategy=p.strategy, aum=info.get('assetsUnderManagement'), nav=info.get('nav'),
        nav_currency=info.get('navCurrency'), expense_ratio=info.get('expenseRatio'),
        holdings_lines=p.holdings_lines, stock_holdings=p.stock_holdings, equity_weight=p.equity_weight,
        stock_weight=p.stock_weight, top10_weight=p.top10_weight, us_weight=p.us_weight, avg_float_cap=p.avg_float_cap,
        large_weight=p.large_weight, mid_weight=p.mid_weight, small_weight=p.small_weight,
        value_weight=p.value_weight, growth_weight=p.growth_weight, style_coverage=p.style_coverage,
        sector_weights=p.sector_weights, top_sector=p.top_sector, top_sector_weight=p.top_sector_weight,
        country_weights=p.country_weights, top_country=p.top_country, top_country_weight=p.top_country_weight,
        emerging_weight=p.emerging_weight,
    ))
    stats.etfs_added += inserted
    stats.etfs_updated += not inserted
    if etf_selection.has_contract_lines(holdings):     # out for good (the selection's contracts rule)
        provider_etf.mark_contracts({etf_id: index_funds.holdings_date(holdings) or date.today()})
        stats.with_contracts += 1


def _apply(etf: SecActiveEtf, info: dict | None, holdings: list[dict], error: Exception | None,
           ref: Reference, provider_series: set[str], stats: ProfileRunStats) -> None:
    stats.checked += 1
    if error is not None:
        stats.failed.append(f"{etf.ticker}: {str(error)[:200]}")
        sec_etf_classification.upsert(SecEtfClassification(series_id=etf.series_id, fmp_error=str(error)[:500]))
        return
    if info is None and not holdings:
        stats.not_on_fmp += 1
        sec_etf_classification.upsert(SecEtfClassification(series_id=etf.series_id, fmp_error='Not on FMP (no info, no holdings)'))
        return
    p = profile_fund(etf, info, holdings, ref)
    stats.by_strategy[p.strategy] += 1
    sec_etf_classification.upsert(SecEtfClassification(
        series_id=etf.series_id, asset_class=p.asset_class, strategy=p.strategy,
        equity_weight=p.equity_weight, stock_weight=p.stock_weight,
        fmp_error=None if holdings else 'No holdings on FMP',
    ))
    if p.strategy == EQUITY:
        stats.equity_by_region[p.region or 'unknown'] += 1
        stats.equity_by_cap[p.cap_size or 'unknown'] += 1
        stats.sectors_from_holdings += bool(not (info or {}).get('sectorsList') and p.sector_weights)
        stats.no_country_weights += p.country_weights is None
        _save_equity(etf, info or {}, holdings, p, stats)
    elif etf.series_id in provider_series:
        provider_etf.set_strategy_by_series(etf.series_id, p.strategy)
        stats.no_longer_equity += 1


def summary(stats: ProfileRunStats) -> str:
    """The cron email's section: a title, then one short bullet per fact."""
    def counts(counter: Counter) -> str:
        return ", ".join(f"{k} {v}" for k, v in counter.most_common()) or "none"

    lines = [
        "SEC ETF profiles (FMP)",
        f"- {stats.checked:,} fund(s) checked",
        f"- {len(stats.failed)} failed" + (":" if stats.failed else ""),
        *(f"  - {f}" for f in stats.failed[:10]),
        f"- {stats.not_on_fmp:,} not on FMP",
        "- By strategy:" if stats.by_strategy else "- By strategy: none",
        *(f"  - {k} {v:,}" for k, v in stats.by_strategy.most_common()),
        f"- Equity by region: {counts(stats.equity_by_region)}",
        f"- Equity by cap size: {counts(stats.equity_by_cap)}",
        f"- Provider ETFs: {stats.etfs_added} added, {stats.etfs_updated} updated",
        f"- {stats.no_longer_equity} no longer equity",
        f"- {stats.sectors_from_holdings} with sector weights from our tickers",
        f"- {stats.no_country_weights} without country weights",
        f"- {stats.with_contracts} holding options / equity-linked notes (out for good)",
    ]
    return "\n".join(lines)


def run(refresh_all: bool = False, as_of: date | None = None) -> ProfileRunStats:
    """
    Checks the current SEC active ETFs due for a profile (never checked, a newer filing, or
    config.EtfProfile.PROFILE_REFRESH_DAYS - an active fund: config.EtfProfile.PROFILE_REFRESH_DAYS_ACTIVE - since the last check;
    every one with refresh_all), saves each one's strategy, and places the equity funds, profiled,
    in provider_etf (new ones pending). Then the selection rules set every provider ETF's status -
    funds no longer equity, or no longer on the SEC list, become inactive there.

    Raises when the index funds' snapshot can't be read or more than config.EtfProfile.MAX_FAILED_SHARE of the
    funds fail.
    """
    today = as_of or date.today()
    batch_run_id = batch_run.insert(BatchRun(process='sec_etf_profiles', activation='auto'))
    log.record_status(f"Starting SEC ETF profiles batch job ID {batch_run_id}{' (all funds)' if refresh_all else ''}")
    stats = ProfileRunStats()
    try:
        targets = _targets(refresh_all, today)
        log.record_status(f"{len(targets)} SEC active ETF(s) due for a profile.")
        if targets:
            ref = build_reference(today)
            provider_series = {e.sec_series_id for e in provider_etf.fetch_all() if e.sec_series_id}
            pool = ThreadPoolExecutor(max_workers=config.EtfProfile.FETCH_WORKERS)
            try:
                for n, (etf, info, holdings, error) in enumerate(pool.map(_fetch, targets), 1):
                    _apply(etf, info, holdings, error, ref, provider_series, stats)
                    if n % 250 == 0:
                        print(f"[etf_profile] {n}/{len(targets)} funds checked")
            finally:
                pool.shutdown(wait=True, cancel_futures=True)

        if len(stats.failed) > max(config.EtfProfile.MIN_FAILED_TO_RAISE, config.EtfProfile.MAX_FAILED_SHARE * len(targets)):
            log.record_status(summary(stats))
            raise Exception(f"{len(stats.failed)} of {len(targets)} fund profiles failed - first: {stats.failed[0]}")
        stats.selection = etf_selection.run(today)
        log.record_status(summary(stats))
        batch_run.update_completed_at(batch_run_id)
        log.record_status("SEC ETF profiles completed.\n")
        return stats

    except Exception as e:
        log.record_error(f"Error in etf_profile: {e}")
        raise
