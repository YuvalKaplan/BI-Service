"""
Company-level facts derived from a company's listings (a master ticker plus its share-class /
cross-listing siblings, or a standalone ticker).

FMP reports the *whole company's* market cap on every listing, so listings are never summed.
Instead one listing — the company's primary listing — is the source of both its market cap and
its region, and is the company's master ticker. Listings are ordered (ordered_listings), best
candidate first, by:

  1. activity — a listing with no market cap in the last config.Company.ACTIVE_DAYS (e.g. an old ticker left
     behind by a ticker change) ranks after every active one,
  2. share line — ordinary shares before preferred / note / depositary / when-issued / unit lines,
     and before a thin line (thin_lines: a sliver of the company's main line's turnover on the
     same country's exchanges — a unit, note or preferred FMP names like the company itself),
  3. market (util.market_tier) — the domicile country's own market, then a wider home market
     (Dutch/Luxembourg holding companies listed in Paris, Milan, …), then a US listing (US-listed,
     foreign-domiciled companies such as Eaton or Medtronic), then other countries' exchanges,
     then venues with no country of their own (OTC, LSE's International Order Book),
  4. currency — a line quoted in its exchange's own currency before one quoted in another
     (Hong Kong's RMB counters, mirrored foreign lines),
  5. the master, then (before a master exists) the highest cap, then the lowest id.

A company's cap on a given date is the first listing in that order with a value near the date
(cap_near_date); company_market_cap is the same rule applied to each listing's latest value.
"""
import re
from collections import defaultdict
from collections.abc import Container
from datetime import date, timedelta
from modules import config
from modules.object import ticker as ticker_obj
from modules.object import ticker_value
from modules.object.ticker import Ticker
from modules.ticker import util as tu
from modules.ticker.pricing import closest_value_for_date

US = 'US'
INTERNATIONAL = 'International'
GLOBAL = 'Global'                   # a provider ETF's region when it's neither mostly US nor mostly International
REGIONS = (US, INTERNATIONAL)       # a company's regions - and the parts a Global ETF is measured in
DEVELOPED = 'developed'
EMERGING = 'emerging'
MARKET_CLASSES = (DEVELOPED, EMERGING)   # a company's market (ticker.market_class) - the International benchmark's split


# Lines that aren't the company's common equity. FMP reports the parent company's full market
# cap on many of them (Bank of America on a Merrill Lynch note, Corteva on an EIDP preferred),
# so one admitted to the benchmark counts the company a second time.
_NON_EQUITY_NAME = re.compile(
    r'\b(pfd|preferred|pref|preference|cumulative|cum|notes?|debentures?|bonds?|obligations?|subordinated|'
    r'when[- ]issued|warrants?|rights|units|partizipationsschein|partizipsch|participation|genussschein)\b|%',
    re.IGNORECASE)
_NON_EQUITY_SYMBOL = re.compile(r'-P[A-Z]?$')  # preferred series, e.g. FITB-PM, ENB-PA
# FMP cuts some note / preferred names right after a coupon or series number, leaving a bare
# number behind a legal-form or security word: "TransCanada PipeLines Limited 6" (its 6.50%
# notes), "KKR Group Finance Co. IX LLC 4.", "Southern Company (The) Series 2", "... PARRS A 2029",
# "... PFD 1". A company named with a number ("Phillips 66") doesn't have such a word before it.
_TRUNCATED_COUPON_NAME = re.compile(
    r'\b(limited|ltd|llc|inc|corp|corporation|company|co|series|nts?|pfd|due|[a-z])\.?\s+\d+(\.\d*)?$', re.IGNORECASE)
# A bare "DR" only at the end of a name ("Airports of Thailand PCL DR", SGX's Thai receipts): "Dr." starts names
# (Dr. Reddy's, Dr. Ing. h.c. F. Porsche).
_DEPOSITARY_NAME = re.compile(r'\b(depositary|depository|adrs?|ads|gdrs?|cdrs?|sdrs?|edrs?)\b|\bdrs?\s*$', re.IGNORECASE)
# A fund holding line that is another security than shares, by words describing the security
# rather than the company - it often carries its issuer's or underlying's symbol / CUSIP
# ("JPMORGAN CHASE ELN 08/27" as JPM, "Alphabet Inc 6.25% 05/15/2029", "NOV26 AVGO C @ 390"):
# equity-linked notes ("ELN", or a coupon then month / year: "WELLS FARGO BANK 7.5 1/27"),
# coupons and maturity dates, option codes (also OCC "META  261016C00820000" and "NDX_1"), rights
# and warrants, private holdings (SPVs, PBC share series, convertible preferreds), lock-up lines.
# Unlike etf_profile's other non-stock words (cash, forward, treasury, bond...), which also occur
# in company names (Forward Air, Treasury Wine Estates), these are safe before a line is matched
# to our tickers: none hit a company among the 19,602 matched lines checked (Oct 2026).
_INSTRUMENT_LINE_NAME = re.compile(
    r'\beln\b|\s\d+(?:\.\d+)?\s+\d{1,2}/\d{2}$|%|\b\d{1,2}/\d{1,2}/\d{2,4}\b'
    r'|\s[cp] @ \d|\b\d{6}[cp]\d{8}\b|^[a-z]{2,5}_\d+$'
    r'|\brights?\b|\bwts\b|\bwarrants?\b'
    r'|\bspv\b|\bpbc\b.*\bseries\b|\bcvt pfd\b|\block[- ]?up\b', re.IGNORECASE)

_KRX_EXCHANGES = {'KSC', 'KOE'}
# Colombia's preference shares trade on BVC as PF + the ordinary symbol (PFCIBEST, PFAVAL, PFGRUPSURA).
_BVC_EXCHANGE, _BVC_PREFERRED_PREFIX = 'BVC', 'PF'


def is_non_equity_line(symbol: str | None, name: str | None, exchange: str | None, free_float: float | None = None) -> bool:
    """Preferred, note/bond, when-issued, warrant/right, unit or participation-certificate line
    rather than the company's ordinary shares. Korean preferred shares carry no marker in their
    FMP name; by KRX convention they're the codes not ending in 0 (005935 vs common 005930, 02826K).
    Colombian ones are PF + the ordinary symbol on BVC (PFCIBEST, named like Grupo Cibest itself).
    FMP names some notes exactly like their issuer (Algonquin's AQNB, Brookfield Renewable's BEPI)
    but reports no equity float for them: a listing's `free_float` (ticker.free_float) of 0 marks
    one — the only sign when the issuer's own shares aren't registered to compare turnover with."""
    if exchange in _KRX_EXCHANGES and symbol and not symbol.endswith('0'):
        return True
    if exchange == _BVC_EXCHANGE and symbol and symbol.upper().startswith(_BVC_PREFERRED_PREFIX):
        return True
    if free_float == 0:
        return True
    return bool((name and (_NON_EQUITY_NAME.search(name) or _TRUNCATED_COUPON_NAME.search(name)))
                or (symbol and _NON_EQUITY_SYMBOL.search(symbol)))


def is_depositary_line(name: str | None) -> bool:
    """A depositary receipt (ADR/ADS, GDR, and the Canadian/Singapore CDRs/SDRs of foreign
    companies) as far as its FMP name says so — many ADRs' names carry no marker."""
    return bool(name and _DEPOSITARY_NAME.search(name))


def is_instrument_line(name: str | None) -> bool:
    """A fund holding line that is a note, option, right, warrant or private holding rather than
    shares (_INSTRUMENT_LINE_NAME) - never matched to our tickers (index_funds.matched_listings),
    whatever symbol it carries."""
    return bool(name and _INSTRUMENT_LINE_NAME.search(name.strip()))


def is_secondary_line(t: Ticker) -> bool:
    return is_non_equity_line(t.symbol, t.name, t.exchange, t.free_float) or is_depositary_line(t.name)


def turnover_group_key(t: Ticker) -> tuple:
    """The lines a listing's turnover is compared with (thin_lines): the same country's exchanges
    in the same currency — NYSE, NASDAQ and AMEX together, NSE with BSE, XETRA with Frankfurt —
    or, on a venue with no country of its own (OTC, LSE's order book), that venue only."""
    return (tu.listing_country(t.symbol, t.exchange) or t.exchange, tu.listing_currency(t.exchange, t.currency))


def thin_lines(members: list[Ticker]) -> set[int]:
    """Ids of the company's listings trading under config.Company.THIN_TURNOVER_SHARE of its busiest ordinary
    line on the same country's exchanges, in the same currency (turnover_group_key,
    ticker.average_turnover). FMP names some unit, note and preferred lines exactly like the
    company and stamps its whole market cap on them — Southern Company's 2025 corporate units
    SOMN, ANZ's capital notes AN3PJ, Comcast's exchangeable debentures CCZ (on NYSE, against the
    shares on NASDAQ) — so neither name nor symbol tells them from the ordinary shares, but their
    turnover does. A thinly traded share class (Carlsberg A, McCormick's voting shares) or venue
    (BSE against NSE) ranks behind the main one too. A line with no turnover recorded is never thin."""
    busiest: dict[tuple, float] = {}
    for t in members:
        if t.average_turnover and not is_secondary_line(t):
            key = turnover_group_key(t)
            busiest[key] = max(busiest.get(key, 0.0), t.average_turnover)
    return {t.id for t in members
            if t.average_turnover is not None
            and t.average_turnover < config.Company.THIN_TURNOVER_SHARE * busiest.get(turnover_group_key(t), 0.0)}


def is_foreign_currency_line(t: Ticker) -> bool:
    """Quoted in a currency other than its exchange's (when FMP's currency for it is known)."""
    own = tu.normalize_currency(t.currency)
    return bool(own) and own != tu.currency_for_exchange(t.exchange)


def _company_country(members: list[Ticker], master_id: int | None) -> str | None:
    master = next((t for t in members if t.id == master_id), None)
    if master and master.country:
        return master.country
    return next((t.country for t in members if t.country), None)


def company_country(members: list[Ticker], master_id: int | None) -> str | None:
    return _company_country(members, master_id)


def company_id(t: Ticker, known_ids: Container[int]) -> int:
    """The id a listing's company is keyed by: its master's, or its own when it has no master
    or the master isn't among known_ids (e.g. an invalid master filtered out)."""
    mid = t.master_ticker_id
    return mid if mid is not None and mid in known_ids else t.id


def listing_index(listings: list[Ticker], full_symbol: dict[int, str]) -> tuple[dict, dict, dict]:
    """Listing ids by FMP full symbol, ISIN and CUSIP - how an FMP fund holding line (asset,
    isin, securityCusip) is matched to our listings, in that order."""
    by_sym, by_isin, by_cusip = defaultdict(set), defaultdict(set), defaultdict(set)
    for t in listings:
        by_sym[full_symbol[t.id]].add(t.id)
        if t.isin:
            by_isin[t.isin].add(t.id)
        if t.cusip:
            by_cusip[t.cusip].add(t.id)
    return by_sym, by_isin, by_cusip


def ordered_listings(
    members: list[Ticker],
    master_id: int | None,
    caps: dict[int, float] | None = None,
    latest_dates: dict[int, date] | None = None,
    as_of: date | None = None,
    active_days: int = config.Company.ACTIVE_DAYS,
) -> list[Ticker]:
    """The company's listings, best primary-listing candidate first (see module docstring).
    latest_dates ({ticker_id: latest ticker_value date}) enables the activity rule; without
    it every listing counts as active."""
    caps = caps or {}
    country = _company_country(members, master_id)
    cutoff = (as_of or date.today()) - timedelta(days=active_days)
    thin = thin_lines(members)

    def inactive(t: Ticker) -> int:
        if latest_dates is None:
            return 0
        d = latest_dates.get(t.id)
        return 0 if d is not None and d >= cutoff else 1

    def key(t: Ticker):
        tier = tu.market_tier(country, t.symbol, t.exchange)
        # Before a master exists (election), the foreign/OTC tiers fall back to the
        # highest-cap listing, as the election rule always did.
        within_tier = -(caps.get(t.id) or 0.0) if (master_id is None and tier >= 3) else 0.0
        return (inactive(t), 1 if is_secondary_line(t) or t.id in thin else 0, tier, 1 if is_foreign_currency_line(t) else 0,
                0 if t.id == master_id else 1, within_tier, t.id)

    return sorted(members, key=key)


def primary_listing(
    members: list[Ticker],
    master_id: int | None,
    caps: dict[int, float] | None = None,
    latest_dates: dict[int, date] | None = None,
    active_days: int = config.Company.ACTIVE_DAYS,
) -> Ticker:
    return ordered_listings(members, master_id, caps, latest_dates, active_days=active_days)[0]


def is_home_listing(t: Ticker, members: list[Ticker], master_id: int | None) -> bool:
    """Whether `t` trades in its company's home market (util.market_tier 0 or 1)."""
    return tu.market_tier(_company_country(members, master_id), t.symbol, t.exchange) <= 1


def company_market_cap(
    members: list[Ticker],
    master_id: int | None,
    caps: dict[int, float],
    latest_dates: dict[int, date] | None = None,
) -> float | None:
    """The primary listing's latest market cap, else the next listing (in primary order) that has one."""
    for t in ordered_listings(members, master_id, caps, latest_dates):
        if caps.get(t.id):
            return caps[t.id]
    return None


def cap_near_date(
    members: list[Ticker],
    master_id: int | None,
    values: dict[int, dict[date, float]],
    target: date,
    window: int,
) -> float | None:
    """The company's market cap as of `target`: the value closest to `target` (within ±window
    days) of the first listing, in primary order, that has one. Activity is judged as of
    `target`, so a ticker that has since been renamed still counts on its own dates."""
    latest_dates = {tid: max(d for d in vals if d <= target + timedelta(days=window))
                    for tid, vals in values.items() if any(d <= target + timedelta(days=window) for d in vals)}
    for t in ordered_listings(members, master_id, latest_dates=latest_dates, as_of=target):
        series = values.get(t.id)
        if series:
            v = closest_value_for_date(series, target, window_days=window)
            if v:
                return v
    return None


def company_caps_as_of(master_ids: list[int], target: date, window: int) -> dict[int, float]:
    """{master_id: the company's market cap as of `target`} (cap_near_date over all its listings'
    stored values within ±window days). Masters with no listing value near the date are absent —
    callers fall back to the stored company_market_cap."""
    if not master_ids:
        return {}
    groups = ticker_obj.fetch_group_members(list(master_ids))
    ids = [t.id for ms in groups.values() for t in ms]
    values = ticker_value.fetch_market_caps_between(ids, target - timedelta(days=window), target + timedelta(days=window))
    out: dict[int, float] = {}
    for mid, members in groups.items():
        if len(members) < 2:
            continue
        cap = cap_near_date(members, mid, {t.id: values[t.id] for t in members if t.id in values}, target, window)
        if cap:
            out[mid] = cap
    return out


def _country_region(country: str | None) -> str | None:
    if not country or country in config.Markets.TAX_HAVEN_COUNTRIES:
        return None
    return US if country == US else INTERNATIONAL


def region(
    members: list[Ticker],
    master_id: int | None,
    latest_dates: dict[int, date] | None = None,
    index_markets: dict[str, float] | None = None,
) -> tuple[str, str]:
    """(region, how it was decided): 'US' | 'International', the first rule that decides:

      1. 'index' - the index funds holding the company (index_markets, {market: float cap} from
         index_funds.market_holdings: VTI = US, VEA / VWO = International), the index families'
         own country assignment (CRSP, FTSE). Held by both: the market with config.Company.INDEX_MARKET_DOMINANCE
         times the other's float cap, else the next rule. This keeps the US-run companies
         incorporated abroad US (Accenture, Linde, Medtronic, Chubb) and makes the foreign ones
         listed only in the US International (PDD, Trip.com, SQM).
      2. 'country' - FMP's country (ticker.country: the headquarters' country) unless a tax haven
         (config.Markets.TAX_HAVEN_COUNTRIES). Decides the companies no index fund holds: CRSP leaves out
         foreign companies listed only in the US (ARM, Spotify, MercadoLibre, NXP) - and some US
         ones (partnerships, BDCs, low-float companies, new listings), which FMP files as US.
      3. 'isin' - the country of incorporation in an ordinary listing's ISIN (depositary lines
         carry the depositary's), unless a tax haven.
      4. 'exchange' - the master listing on a US exchange, or a US company's master on a venue
         with no country of its own (OTC, LSE's order book). The stored master (realigned to the
         primary listing with config.Master.REALIGN_ACTIVE_DAYS) rather than primary_listing's 30 days:
         a home line not valued for a month (Banco de Chile in Santiago) mustn't hand the region
         to its ADR while it stays the master."""
    held = {m: cap for m, cap in (index_markets or {}).items()}
    if len(held) == 1:
        return next(iter(held)), 'index'
    if held:
        us, intl = held.get(US, 0.0), max((c for m, c in held.items() if m != US), default=0.0)
        if us >= config.Company.INDEX_MARKET_DOMINANCE * intl and us > 0:
            return US, 'index'
        if intl >= config.Company.INDEX_MARKET_DOMINANCE * us and intl > 0:
            return INTERNATIONAL, 'index'

    by_country = _country_region(_company_country(members, master_id))
    if by_country:
        return by_country, 'country'

    for t in ordered_listings(members, master_id, latest_dates=latest_dates):
        if not is_secondary_line(t) and (by_isin := _country_region(tu.isin_country(t.isin))):
            return by_isin, 'isin'

    master = next((t for t in members if t.id == master_id), None) or primary_listing(members, master_id, latest_dates=latest_dates)
    if master.exchange in config.Markets.US_LISTING_EXCHANGES and not tu.is_iob_line(master.symbol, master.exchange):
        return US, 'exchange'
    if tu.listing_country(master.symbol, master.exchange) is None and _company_country(members, master_id) == US:
        return US, 'exchange'
    return INTERNATIONAL, 'exchange'


def market_class(
    members: list[Ticker],
    master_id: int | None,
    region_: str,
    latest_dates: dict[int, date] | None = None,
    index_classes: dict[str, float] | None = None,
    country_classes: dict[str, str] | None = None,
) -> tuple[str | None, str]:
    """(market class, how it was decided): 'developed' | 'emerging' (None: undecided), the first rule
    that decides - FTSE's view, the index family behind the International index funds (Korea is
    developed):

      0. 'us' - a US company is developed (only International is split).
      1. 'index' - the International index funds holding the company (index_classes, {market class:
         float cap} - config.IndexFunds.EMERGING_FUNDS (VWO) emerging, the others (VEA) developed).
         Held by both: the class with config.Company.INDEX_MARKET_DOMINANCE times the other's float cap,
         else the next rule.
      2. 'country' - its country (ticker.country, the region rule's) in country_classes: each
         country's class among the companies the index funds decide (index_country_classes) -
         derived each run, so it follows FTSE's reclassifications. A tax haven or a country no index
         fund holds a company of (frontier markets) doesn't decide.
      3. 'isin' - the same, for an ordinary listing's ISIN country.
    Else None: the company is measured against the International blend, as a company of neither
    style is against the US blend."""
    if region_ == US:
        return DEVELOPED, 'us'
    held = {c: cap for c, cap in (index_classes or {}).items() if cap and cap > 0}
    if len(held) == 1:
        return next(iter(held)), 'index'
    if held:
        dev, em = held.get(DEVELOPED, 0.0), held.get(EMERGING, 0.0)
        if dev >= config.Company.INDEX_MARKET_DOMINANCE * em:
            return DEVELOPED, 'index'
        if em >= config.Company.INDEX_MARKET_DOMINANCE * dev:
            return EMERGING, 'index'
    classes = country_classes or {}
    country = _company_country(members, master_id)
    if country and country not in config.Markets.TAX_HAVEN_COUNTRIES and country in classes:
        return classes[country], 'country'
    for t in ordered_listings(members, master_id, latest_dates=latest_dates):
        c = tu.isin_country(t.isin)
        if not is_secondary_line(t) and c and c not in config.Markets.TAX_HAVEN_COUNTRIES and c in classes:
            return classes[c], 'isin'
    return None, 'none'


def index_country_classes(decided: list[tuple[str | None, str, float]]) -> dict[str, str]:
    """{country: market class} from the companies the index funds decide: decided is [(country,
    market class, float cap)], and each country takes the class holding most of its float cap. A
    tax haven is no country of its own (Bermuda / Cayman companies are run from anywhere), and
    neither is the US: an International company's US country or ISIN is its depositary receipt's or
    a Delaware holding's (YPF, Kaspi, MercadoLibre), which says nothing of its market."""
    caps: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for country, cls, cap in decided:
        if country and country != US and country not in config.Markets.TAX_HAVEN_COUNTRIES:
            caps[country][cls] += cap or 0.0
    return {country: max(by_class, key=lambda c: by_class[c]) for country, by_class in caps.items() if any(by_class.values())}
