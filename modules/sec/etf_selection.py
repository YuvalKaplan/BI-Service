"""
Which provider ETFs feed best ideas: the selection rules, applied to every provider_etf row
(the SEC active ETF list's actively managed equity funds, modules/sec/etf_profile.py).

The rules keep out the funds whose holdings wouldn't express a manager's stock picks within a
broad large-cap market: derivative strategies, funds named after an index, equal-weighted funds,
non-transparent funds (whose holdings are months old), single-country funds,
sector and thematic funds, very small funds and funds mostly outside the large-cap universe our benchmarks measure. Each is a
test with a round level, not one fitted to the pool of the day. An ETF is active when it is still on
the current SEC list, its profile still finds it an equity fund, and:
  1. its holdings have never shown a derivative contract (contracts): an option - FMP lists
     them as "AAPL US 10/16/26 C340", "SPY 11/17/2026 762.29 C", "SPY CALL USD 12/04/2026",
     "JPMORGAN CHASE + CO NOV26 355 CALL", "NOV26 AVGO C @ 390" or an OCC code
     ("USAR  261016C00020000") - or an equity-linked note ("WELLS FARGO ELN 10/27", "Wells Fargo &
     Co 147.40% 12/15/2026" - a level of config.EtfSelection.ELN_MIN_LEVEL or more before a date, never a bill's
     coupon). Covered-call and other option-income funds hold the stocks of an ordinary fund, but
     their weights follow the option book. Once seen (provider_etf.contracts_found - in a holdings
     download or a profile's holdings) the fund is out for good;
  2. its region is US, International or Global (config.EtfSelection.REGIONS). A Global fund (neither
     mostly US nor mostly International - etf_profile) is measured as two parts, its US companies
     and its International ones, each like an ETF of that region (best_ideas_generator.parts_of):
     its region bet, and the benchmarks' splits (US value / growth, International developed /
     emerging), would skew one ranking of both;
  3. its cap size is large or all (config.EtfSelection.CAP_TYPES);
  4. it holds config.EtfSelection.MIN_STOCK_HOLDINGS to config.EtfSelection.MAX_STOCK_HOLDINGS[region] stocks (lines matched to the index
     funds' stocks) - international managers spread over more names; a Global fund its two parts'
     limits together (holdings_range);
  5. no sector is more than config.EtfSelection.MAX_SECTOR_EXCESS above its reference weight: the highest weight that
     sector has in our most specific benchmarks - each region's blend, or its parts where it's
     split: US value and growth, International developed and emerging (sector_reference). A growth
     fund may hold as much technology as the growth benchmark, a value fund as much finance as the
     value one, an emerging-markets fund as much as the emerging one, plus the margin; a sector
     theme exceeds them all. Measured on the fund's latest stored holdings, by our tickers'
     sectors;
  6. its top country is at most config.EtfSelection.MAX_TOP_COUNTRY_WEIGHT of the fund - a single-country fund - unless
     it's a US fund whose top country is the US (our companies' domicile, a US-region company
     counting as US); a Global fund's top country outside the US at most that share of its
     International part (international_top_country). Half, not a third: an emerging-markets
     fund holds 25-45% in Taiwan or China as its benchmark does, a single-country fund 80-100%;
  7. (none since Nov 2026 - emerging markets) an International fund's emerging-market share is no
     rule: the International blend is split into developed and emerging benchmarks, each company
     measured against its own market's, so an emerging-markets fund's best ideas are its stock picks,
     not its region bet (the reason the emerging-market funds were left out until then);
  8. at least config.EtfSelection.MIN_COVERAGE_ENTRY of its stock weight is in companies of its region's blend
     benchmark (coverage) - a fund mostly in mid and small caps, or outside the benchmarks' universe,
     has best ideas the benchmark can't measure. An active fund stays while at config.EtfSelection.MIN_COVERAGE_STAY,
     so it doesn't drop in and out around one level; a fund not yet active, or never measured
     while active, needs the entry level. Measured on the fund's latest stored holdings, every
     company through its current master; a Global fund each part against its region's blend, the
     lower of the two stored;
  9. its latest stored holdings (provider_etf_holding) are at most config.EtfSelection.MAX_HOLDINGS_AGE_DAYS old
     (fresh). FMP refreshes nearly every fund each trading day: on a generation day 97% of the
     files are at most 2 days old, and most that pass a week are feeds that stalled (Oct - Dec 2026).
     Not tighter: FMP is sometimes 4-5 days late with a whole fund family. Best ideas and the
     valuation pass look back as far;
 10. its name carries no index provider's brand (index - names_index: Dow Jones, S&P, MSCI, FTSE,
     Russell, STOXX, Nasdaq, ... or the word "index"), the provider's own name left out first
     ("Russell Investments" is a manager, its "Russell Investments Russell 1000 Index ETF" would
     still fail). A fund named after an index tracks it, even when its N-CEN doesn't call it an
     index fund: UMMA, "Wahed Dow Jones Islamic World", mirrors the Dow Jones Islamic Market
     International Titans 100 - its overweights are the index's screen, not a manager's picks. Not
     the FMP description: it paraphrases ("does not endeavor to mirror ... any index" matched);
 11. a Global fund's parts each hold as many companies as an ETF of their region must (parts -
     rule 4's limits, counted on the latest stored holdings by company region): a part of a few
     stocks would make nearly all of them best ideas. A fund short in either region is out;
 12. it isn't an equal-weighted fund (equal_weight): its name or FMP description says it weights
     its holdings equally (says_equal_weight - "Equal Weight", "equally weighted", "equal
     weighting") and its latest stored holdings are flat - the 90th percentile company weight under
     config.EtfSelection.MIN_WEIGHT_SPREAD times the 10th (weight_spread). Its weights are the method's,
     not the manager's: every overweight is the same size less the company's benchmark weight, so
     its best ideas are its smallest companies, ranked by price drift since the last rebalance
     (ROE). The text alone isn't enough - FMP paraphrases (CBSE "mirrors" an equal-weight world
     index it can't, with 38 US stocks), and some funds equal-weight only part of the book (ROPE)
     or drift far from it (GPT) - and flat holdings alone aren't either: many concentrated managers
     size their 20-40 picks about the same, by choice (Parnassus, Touchstone, Segall Bryant);
 13. it publishes its holdings daily (transparent): no prospectus of its own filed within
     config.Prospectus.WINDOW_DAYS carries the non-transparent ETF legend (modules/sec/prospectus.py).
     A non-transparent fund (ActiveShares, proxy portfolio, tracking basket: Fidelity FBCG, T. Rowe
     Price TCHP, American Century FDG) discloses its holdings quarterly, a month or two late, and
     FMP re-dates that file with every refresh - rule 9 can't see its holdings are months old;
 14. its name names no theme (thematic - names_theme: artificial intelligence / AI, technology,
     internet, digital, robotics, innovation, disruption, transformation, megatrends, "thematic",
     consumer, policy, congressional trading, ...), the provider's own name left out first. A
     diversified thematic fund (AI enablers, disrupters, megatrends) can pass every holdings test -
     its sectors within rule 5, most of it in the benchmark - yet its overweights are its theme's,
     not a manager's picks within the market. Sector words are left to rule 5, which the holdings
     decide; "AI-Enhanced" / "AI-Powered" name a method (QRAFT), not a theme. Nor does its FMP
     description say it invests in themes or trends (describes_theme: "thematic", "theme(s)",
     "megatrends", transformative / secular / structural / long-term / powerful / macro trends):
     a thematic fund whose name doesn't say so (Grizzle Growth's "growth themes", Gerber
     Kawasaki's "thematic macro opportunities", Dana Unconstrained's "transformative trends").
     Bare "trends" is research wording ("macroeconomic trends", "price trends"). Unlike rule 10,
     a paraphrase errs toward exclusion here, accepted (Tema Durable Quality's "thematic universe");
 15. its assets under management (provider_etf.aum, FMP's, refreshed by the monthly profile) are at
     least config.EtfSelection.MIN_AUM_ENTRY to become active, config.EtfSelection.MIN_AUM_STAY to stay
     (aum - aum_level; a band, as rule 8's, so a fund near the line doesn't drop in and out). One
     level for every region, not a percentile per group: same-size funds are treated alike, and the
     line doesn't move with the other funds. Every ETF's best ideas count alike, so a small,
     concentrated fund's top positions (one stock at 8-15%) score as much as a large manager's.
     Not the N-CEN's net assets: a fiscal-year average, up to a year old;
 16. its holdings really update (unchanged - is_unchanged): FMP re-dates some funds' files daily with
     the same contents - every line's shares and market value identical - which rule 9 can't see
     (EQTY from September 2026, AMOM from November; rule 13's funds do it by design). Out once
     files dated config.EtfSelection.UNCHANGED_DAYS apart are identical. One new file doesn't bring
     it back - it may be a quarterly or monthly update: it has to update regularly for
     config.EtfSelection.UNCHANGED_RETURN_DAYS from the first file that differs, without another
     such stretch. A fund that doesn't trade isn't unchanged: its market values move;
 17. it is in the quarter's pool (quarterly). New funds join only at the first generation of a calendar
     quarter, when the market split is recalculated and every position goes back to its target
     (an investor's suggestion, Dec 2026): in between, the funds' changes come from their managers'
     convictions, not from a new set of managers. The pool is set by the holdings download's selection
     (run(admit=True)) on the eve of that generation - so the pre-generation check previews the new
     funds - and again on the day itself (pool_opening): every ETF passing the other rules, and a
     pool member whose feed is merely late that day (rule 9). provider_etf.admitted_on is the
     generation day of the latest pool an ETF was in; the pool is those carrying the latest one.
     Between quarters a member failing a rule is out at once and back once it passes; an ETF outside
     the pool that passes the rest waits, inactive (or pending before its first download), still
     downloaded.
A fund that moved to another trust is on the list twice under one ticker until its old series
drops off (BRIF, TGLR): only the one with the latest filing can be active - the other fails
'duplicate' (they'd download the same holdings and count twice in the funds).
Otherwise it's inactive - except a fund that passes everything but has no holdings stored yet,
which stays pending until its first download (the holdings rules - sector, coverage, parts,
equal weight, unchanged - wait for it). The holdings download (modules/cron/etf_downloader.py) fetches the
active and pending funds, and those failing only the rules its holdings decide (HOLDINGS_RULES:
freshness, unchanged, sector, coverage, parts, equal weight - download_targets) or waiting for the
next pool, so a pool member comes back as soon as FMP refreshes it or its holdings change (an
unchanged one after rule 16's wait).

run() follows every profile run (the monthly SEC list update, by hand) and holdings download (the
daily run days). It also sets each ETF's benchmark_id - its region's enabled large-cap blend /
core benchmark, which the market best ideas compare it with (with its split, if any: US value /
growth, International developed / emerging); none for a Global fund, whose parts each take their
region's (benchmark_ids) - and stores
the measures behind rules 5, 8 and 12 (sector_excess, excess_sector, benchmark_coverage,
weight_spread).
"""
import log
import re
import statistics
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta
from modules import config
from modules.cron import schedule
from modules.object import benchmark, provider, provider_etf, provider_etf_holding, sec_active_etf
from modules.object.provider_etf import ProviderEtf, ACTIVE, INACTIVE, PENDING
from modules.sec import ncen, prospectus
from modules.ticker import company, index_funds


EQUITY = 'equity'   # the profile's strategy for an actively managed equity fund (etf_profile.classify)
RULES = ('sec', 'duplicate', 'equity', 'index', 'thematic', 'transparent', 'contracts', 'region', 'cap', 'aum', 'holdings', 'parts', 'sector',
         'country', 'coverage', 'equal_weight', 'unchanged', 'fresh', 'quarterly')
HOLDINGS_RULES = {'fresh', 'unchanged', 'sector', 'coverage', 'parts', 'equal_weight'}    # decided by the stored holdings: checked again on each download
QUARTERLY = 'quarterly'     # rule 17: not in the current quarterly pool

_MONTH = r'(?:JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)'
_DATE = r'(?:\b\d{1,2}/\d{1,2}/\d{2,4}\b|\b' + _MONTH + r'\d{2}\b)'
_OCC_CODE = re.compile(r'\b[A-Z][A-Z0-9.]{0,5}\s*\d{6}[CP]\d{8}\b', re.IGNORECASE)
_OPTION_NAME = re.compile(
    _DATE + r'.*(?:\s[CP]\s?\d+(?:\.\d+)?$|\s\d+(?:\.\d+)?\s[CP]$|\b(?:CALL|PUT)S?\b)'
    r'|\b(?:CALL|PUT)S?\b.*' + _DATE + r'|\s[CP] @ \d', re.IGNORECASE)
_ELN_NAME = re.compile(r'\beln\b', re.IGNORECASE)
_ELN_LEVEL = re.compile(r'(\d+(?:\.\d+)?)%\s+\d{1,2}/\d{1,2}/\d{2,4}\b')
# An index provider's brand (or "index") in a fund's name (rule 10). "SP Funds" isn't S&P.
_INDEX_BRAND = re.compile(
    r'\bdow jones\b|\bs\s?&\s?p\b|\bstandard (?:&|and) poor|\bmsci\b|\bftse\b|\brussell\b|\bstoxx\b|\bnasdaq\b'
    r'|\bnyse\b|\bsolactive\b|\bcrsp\b|\bmorningstar\b|\bbloomberg\b|\bindxx\b|\bindex\b', re.IGNORECASE)
# A theme in a fund's name (rule 14): technology, AI and innovation themes, consumer themes, policy
# and politics. "AI-Enhanced" / "AI-Powered" / "AI-Driven" describe a method, not a theme. Sector
# words are left to the sector rule (5), which the holdings decide.
_THEME = re.compile(
    r'\bartificial intelligence\b|\bAI\b(?![- ](?:enhanced|powered|driven))|\btechnolog|\btech\b|\binternet\b'
    r'|\bdigital\b|\brobot|\bautomation\b|\bsemiconductor|\bcloud\b|\bcyber|\bblockchain\b|\bcrypto|\bfintech\b'
    r'|\bmetaverse\b|\bnext ?gen\b|\bnextg\b|\bnext generation\b|\binnovat|\bdisrupt|\btransform|\bmegatrends?\b'
    r'|\bthematic\b|\bsupercycle\b|\belectrification\b|\bconsumer\b|\bconsumption\b|\bpolicy\b|\bmonopoly\b'
    r'|\bcongressional\b|\bdemocratic\b|\brepublicans?\b|\bgod bless america\b', re.IGNORECASE)
# A fund's FMP description saying it invests in themes or trends (rule 14): "thematic", "theme(s)",
# "megatrends", or trends qualified as transformative / secular / structural / long-term / powerful /
# macro. Bare "trends" is research wording ("macroeconomic trends", "price trends"), not a theme.
_THEME_DESCRIPTION = re.compile(
    r'\bthematic\b|\bthemes?\b|\bmegatrends?\b'
    r'|\b(?:transformative|secular|structural|long-term|powerful|macro)\s+(?:growth\s+)?trends?\b', re.IGNORECASE)
# Equal weighting in a fund's name or description (rule 12): "Equal Weight", "equal-weighted",
# "equally weighted", "equal weighting", "equal weights its holdings".
_EQUAL_WEIGHT = re.compile(r'\bequal(?:ly)?[- ]weight(?:s|ed|ing)?\b', re.IGNORECASE)


def names_index(name: str | None, provider_name: str | None = None) -> bool:
    """Whether a fund's name carries an index provider's brand once its provider's own name is
    taken out (rule 10)."""
    rest = name or ''
    if provider_name and provider_name.strip():
        rest = re.sub(re.escape(provider_name.strip()), ' ', rest, flags=re.IGNORECASE)
    return bool(_INDEX_BRAND.search(rest))


def names_theme(name: str | None, provider_name: str | None = None) -> bool:
    """Whether a fund's name names a theme once its provider's own name is taken out (rule 14:
    "Innovator ETFs" is a fund company)."""
    rest = name or ''
    if provider_name and provider_name.strip():
        rest = re.sub(re.escape(provider_name.strip()), ' ', rest, flags=re.IGNORECASE)
    return bool(_THEME.search(rest))


def describes_theme(description: str | None) -> bool:
    """Whether a fund's FMP description says it invests in themes or trends (rule 14)."""
    return bool(_THEME_DESCRIPTION.search(description or ''))


def says_equal_weight(name: str | None, description: str | None) -> bool:
    """Whether a fund's name or FMP description says it weights its holdings equally (rule 12)."""
    return bool(_EQUAL_WEIGHT.search(name or '') or _EQUAL_WEIGHT.search(description or ''))


def weight_spread(weights: list[float]) -> float | None:
    """The 90th percentile weight over the 10th (interpolated, as SQL's percentile_cont): 1.0 for
    equal weights (rule 12). None for fewer than two weights."""
    if len(weights) < 2:
        return None
    deciles = statistics.quantiles(weights, n=10, method='inclusive')
    return deciles[8] / deciles[0] if deciles[0] > 0 else None


def is_contract_line(symbol: str | None, name: str | None) -> bool:
    """An FMP holdings line that is an option contract or an equity-linked note (rule 1). Treasury
    bills, money-market funds, currency forwards ("AUD999999 10/02/2026") and rights carry dates
    too, but no strike, call / put or note level."""
    s, n = (symbol or '').strip(), (name or '').strip()
    if _OCC_CODE.search(s) or _OCC_CODE.search(n) or _OPTION_NAME.search(n) or _ELN_NAME.search(n):
        return True
    level = _ELN_LEVEL.search(n)
    return bool(level and float(level.group(1)) >= config.EtfSelection.ELN_MIN_LEVEL)


def has_contract_lines(lines: list[dict]) -> bool:
    """Whether any of FMP's holdings lines (etf/holdings rows) is a contract."""
    return any(is_contract_line(r.get('asset'), r.get('name')) for r in lines)


@dataclass
class HoldingsMeasures:
    """Rules 5, 8, 11 and 12 on an ETF's latest stored holdings, rule 16 on its recent ones."""
    sector_excess: float | None = None        # its sector's weight most above that sector's reference weight
    excess_sector: str | None = None
    benchmark_coverage: float | None = None   # stock weight in its region's blend benchmark companies (a
                                              # Global ETF: the lower of its two parts')
    part_holdings: dict[str, int] = field(default_factory=dict)   # a Global ETF's companies per part
    weight_spread: float | None = None        # its 90th percentile company weight over its 10th (1 = equal)
    unchanged: bool = False                   # its files were only re-dated (is_unchanged)


@dataclass
class Evaluated:
    etf: ProviderEtf
    failed: list[str]
    latest: date | None     # its latest stored holdings date
    status: str
    benchmark_id: int | None
    measures: HoldingsMeasures = field(default_factory=HoldingsMeasures)
    admitted_on: date | None = None     # the latest quarterly pool it is (or was) in


@dataclass
class SelectionStats:
    as_of: date
    by_status: Counter = field(default_factory=Counter)
    activated: list[str] = field(default_factory=list)
    deactivated: list[str] = field(default_factory=list)         # "TICKER (rules)"
    changed: int = 0
    pool_set: date | None = None                                 # the generation this run set the quarterly pool for
    joined: list[str] = field(default_factory=list)              # ... and the ETFs new to it
    waiting: list[str] = field(default_factory=list)             # pass every other rule, wait for the next pool


def coverage_level(etf: ProviderEtf) -> float:
    """The coverage an ETF needs: the stay level when it's active and was measured while active
    (benchmark_coverage stored), else the entry level."""
    return config.EtfSelection.MIN_COVERAGE_STAY if etf.status == ACTIVE and etf.benchmark_coverage is not None else config.EtfSelection.MIN_COVERAGE_ENTRY


def aum_level(etf: ProviderEtf) -> float:
    """The assets an ETF needs (rule 15): the stay level when it's active, else the entry level."""
    return config.EtfSelection.MIN_AUM_STAY if etf.status == ACTIVE else config.EtfSelection.MIN_AUM_ENTRY


def failed_rules(etf: ProviderEtf, current_series: set[str], latest: date | None, as_of: date,
                 superseded: bool = False, measures: HoldingsMeasures | None = None,
                 provider_name: str | None = None, non_transparent: bool = False) -> list[str]:
    """The rules the ETF fails (RULES order); an unknown value fails, except that the holdings
    measures wait for the first holdings download. superseded: another ETF with its ticker has a
    later filing. provider_name: its provider's, left out of the index-name test. non_transparent:
    its prospectus carries the non-transparent ETF legend (prospectus.non_transparent_series)."""
    m = measures or HoldingsMeasures()
    failed = []
    if not etf.sec_series_id or etf.sec_series_id not in current_series:
        failed.append('sec')
    if superseded:
        failed.append('duplicate')
    if etf.strategy != EQUITY:
        failed.append('equity')
    if names_index(etf.name, provider_name):
        failed.append('index')
    if names_theme(etf.name, provider_name) or describes_theme(etf.description):
        failed.append('thematic')
    if non_transparent:
        failed.append('transparent')
    if etf.contracts_found is not None:
        failed.append('contracts')
    if etf.region not in config.EtfSelection.REGIONS:
        failed.append('region')
    if etf.cap_type not in config.EtfSelection.CAP_TYPES:
        failed.append('cap')
    if etf.aum is None or etf.aum < aum_level(etf):
        failed.append('aum')
    limits = holdings_range(etf.region)
    if etf.stock_holdings is None or limits is None or not limits[0] <= etf.stock_holdings <= limits[1]:
        failed.append('holdings')
    if etf.region == company.GLOBAL and latest is not None and not parts_pass(m.part_holdings):
        failed.append('parts')
    if latest is not None and (m.sector_excess is None or m.sector_excess > config.EtfSelection.MAX_SECTOR_EXCESS):
        failed.append('sector')
    if etf.region == company.GLOBAL:
        top = international_top_country(etf)
        if top is None or top > config.EtfSelection.MAX_TOP_COUNTRY_WEIGHT:
            failed.append('country')
    else:
        single_country = etf.top_country_weight is None or etf.top_country_weight > config.EtfSelection.MAX_TOP_COUNTRY_WEIGHT
        if single_country and not (etf.region == company.US and etf.top_country == company.US):
            failed.append('country')
    if latest is not None and (m.benchmark_coverage is None or m.benchmark_coverage < coverage_level(etf)):
        failed.append('coverage')
    if latest is not None and says_equal_weight(etf.name, etf.description) and (
            m.weight_spread is None or m.weight_spread < config.EtfSelection.MIN_WEIGHT_SPREAD):
        failed.append('equal_weight')
    if m.unchanged:
        failed.append('unchanged')
    if latest is None or latest < as_of - timedelta(days=config.EtfSelection.MAX_HOLDINGS_AGE_DAYS):
        failed.append('fresh')
    return failed


def is_unchanged(files: list[tuple[date, str]], as_of: date) -> bool:
    """Whether an ETF's holdings aren't really updated (rule 16). files: its stored (date, contents),
    oldest first (provider_etf_holding.fetch_contents). True from a stretch of identical files
    config.EtfSelection.UNCHANGED_DAYS long until config.EtfSelection.UNCHANGED_RETURN_DAYS after the
    first file that differs. The wait starts at that file, not at the stretch's last one: a gap
    in the files is no evidence of updates."""
    start = None        # the current stretch's first file
    changed = None      # the first file after the latest long stretch
    long_stretch = False
    previous = None
    for day, contents in files:
        if contents != previous:
            if long_stretch:
                changed = day
            start, previous, long_stretch = day, contents, False
        elif start is not None and (day - start).days >= config.EtfSelection.UNCHANGED_DAYS:
            long_stretch = True
    return long_stretch or (changed is not None and (as_of - changed).days < config.EtfSelection.UNCHANGED_RETURN_DAYS)


def holdings_range(region: str | None) -> tuple[int, int] | None:
    """(fewest, most) stocks an ETF of the region may hold (rule 4): a Global ETF's are its two
    parts' (rule 11) together. None for an unknown region."""
    if region == company.GLOBAL:
        return (len(company.REGIONS) * config.EtfSelection.MIN_STOCK_HOLDINGS,
                sum(config.EtfSelection.MAX_STOCK_HOLDINGS[r] for r in company.REGIONS))
    most = config.EtfSelection.MAX_STOCK_HOLDINGS.get(region or '')
    return None if most is None else (config.EtfSelection.MIN_STOCK_HOLDINGS, most)


def parts_pass(part_holdings: dict[str, int]) -> bool:
    """Whether each part of a Global ETF holds as many companies as an ETF of its region must
    (rule 11)."""
    return all(holdings_range(r)[0] <= part_holdings.get(r, 0) <= holdings_range(r)[1] for r in company.REGIONS)


def international_top_country(etf: ProviderEtf) -> float | None:
    """A Global ETF's top country's share of its International part (rule 6): of its country
    weights, US (every US-region company) left out."""
    weights = [v for k, v in (etf.country_weights or {}).items() if k != company.US and v and v > 0]
    total = sum(weights)
    return max(weights) / total if total > 0 else None


def pool_date(etfs: list[ProviderEtf]) -> date | None:
    """The generation day the current quarterly pool was set for (rule 17); None before the first."""
    return max((e.admitted_on for e in etfs if e.admitted_on), default=None)


def pool_opening(today: date, current: date | None) -> date | None:
    """The generation day whose quarterly pool a run today sets (rule 17): the one it prepares (today's
    or tomorrow's), when it is the first of its quarter since the current pool - or the current pool's
    own, set on the eve and checked again on the day. None: the pool is closed."""
    generation = schedule.upcoming_generation(today)
    if generation is None or current is None or generation == current:
        return generation
    later = generation > current and schedule.generation_quarter(generation) != schedule.generation_quarter(current)
    return generation if later else None


def next_pool(as_of: date) -> date | None:
    """The next generation day that takes new ETFs in, from as_of on (the SEC list reminder)."""
    current = pool_date(provider_etf.fetch_all())
    days = schedule.generation_days_between(as_of, as_of + timedelta(days=100))     # over a quarter
    return next((d for d in days if pool_opening(d, current)), None)


def status_for(failed: list[str], latest: date | None) -> str:
    if not failed:
        return ACTIVE
    if latest is None and set(failed) <= {'fresh', QUARTERLY}:
        return PENDING      # passes everything it can before its first holdings download
    return INACTIVE


def benchmark_ids() -> dict[str, int]:
    """{region: id} of each region's enabled large-cap blend / core benchmark (an ETF's benchmark_id;
    a Global ETF's parts take their region's - best_ideas_generator.parts_of)."""
    out: dict[str, int] = {}
    for b in benchmark.fetch_all():
        if b.cap_type == 'large' and benchmark.is_blend(b):
            out.setdefault(b.region, b.id)
    return out


def sector_reference(weights: dict[int, dict[int, tuple[float, str | None]]], blend_ids: dict[str, int]) -> dict[str, float]:
    """{sector: its highest weight in our most specific benchmarks}: each region's blend, or its
    parts where the blend is split (US value / growth, International developed / emerging).
    weights: {benchmark_id: {company: (weight, sector)}} of the latest snapshots."""
    references = set(weights)
    for blend_id in blend_ids.values():
        if any(b.id in weights for b in benchmark.fetch_split(blend_id)):
            references.discard(blend_id)
    out: dict[str, float] = {}
    for bid in references:
        total = sum(w for w, _ in weights[bid].values()) or 1.0
        by_sector: dict[str, float] = defaultdict(float)
        for w, sector in weights[bid].values():
            if sector:
                by_sector[sector] += w / total
        for sector, w in by_sector.items():
            out[sector] = max(out.get(sector, 0.0), w)
    return out


def holdings_measures(as_of: date) -> dict[int, HoldingsMeasures]:
    """{provider_etf_id: rules 5, 8, 11 and 12 on its latest stored holdings}: its resolved stock
    lines (positive weight) by company (current master) and sector (ours), against the benchmarks'
    latest snapshots on or before as_of; and rule 16 on its files of the last
    config.EtfSelection.UNCHANGED_LOOK_BACK_DAYS."""
    blend_ids = benchmark_ids()
    bench = benchmark.fetch_latest_company_weights(as_of)
    reference = sector_reference(bench, blend_ids)
    blend_companies = {region: set(bench.get(bid, {})) for region, bid in blend_ids.items()}
    by_etf: dict[int, list[tuple[int, float, str | None, str | None]]] = defaultdict(list)
    regions: dict[int, str | None] = {}
    for etf_id, region, company_id, weight, sector, company_region in provider_etf_holding.fetch_latest_company_weights():
        by_etf[etf_id].append((company_id, weight, sector, company_region))
        regions[etf_id] = region
    out: dict[int, HoldingsMeasures] = {}
    for etf_id, lines in by_etf.items():
        total = sum(w for _, w, _, _ in lines)
        m = HoldingsMeasures()
        out[etf_id] = m
        if total <= 0:
            continue
        by_company: dict[int, float] = defaultdict(float)     # a company's share classes together
        for c, w, _, _ in lines:
            by_company[c] += w
        m.weight_spread = weight_spread(list(by_company.values()))
        sectors: dict[str, float] = defaultdict(float)
        for _, w, sector, _ in lines:
            if sector:
                sectors[sector] += w / total
        if sectors:
            m.excess_sector = max(sectors, key=lambda s: sectors[s] - reference.get(s, 0.0))
            m.sector_excess = sectors[m.excess_sector] - reference.get(m.excess_sector, 0.0)
        if regions[etf_id] == company.GLOBAL:
            # Each part - the companies of one region - measured as an ETF of that region
            parts = {r: [(c, w) for c, w, _, cr in lines if cr == r] for r in company.REGIONS}
            m.part_holdings = {r: len({c for c, _ in part}) for r, part in parts.items()}
            coverages = [_coverage(part, blend_companies.get(r)) for r, part in parts.items()]
            m.benchmark_coverage = None if any(c is None for c in coverages) else min(c for c in coverages if c is not None)
        else:
            m.benchmark_coverage = _coverage([(c, w) for c, w, _, _ in lines], blend_companies.get(regions[etf_id] or ''))
    since = as_of - timedelta(days=config.EtfSelection.UNCHANGED_LOOK_BACK_DAYS)
    for etf_id, files in provider_etf_holding.fetch_contents(since, as_of).items():
        out.setdefault(etf_id, HoldingsMeasures()).unchanged = is_unchanged(files, as_of)
    return out


def _coverage(lines: list[tuple[int, float]], companies: set[int] | None) -> float | None:
    """The share of the lines' weight in the benchmark's companies (rule 8); None without either."""
    total = sum(w for _, w in lines)
    return sum(w for c, w in lines if c in companies) / total if companies and total > 0 else None


def _newest_by_ticker(etfs: list[ProviderEtf], filed: dict[str, date]) -> dict[str, int | None]:
    """{ticker: id of the ETF with that ticker and the latest filing (current series first)}."""
    ranked = sorted(etfs, key=lambda e: (e.sec_series_id in filed, filed.get(e.sec_series_id or '') or date.min, e.id or 0))
    return {(e.ticker or '').upper(): e.id for e in ranked if e.ticker}   # the last - the newest - wins


def evaluate(as_of: date | None = None, admit: bool = False) -> list[Evaluated]:
    """Every provider ETF with the rules it fails and the status and benchmark they give it. admit:
    the run may set the quarterly pool when it is due (rule 17)."""
    today = as_of or date.today()
    filed = {e.series_id: e.filing_date for e in sec_active_etf.fetch_current(ncen.filed_since(today))}
    non_transparent = prospectus.non_transparent_series(today)
    latest_dates = provider_etf_holding.fetch_latest_dates()
    benchmarks = benchmark_ids()
    measures = holdings_measures(today)
    etfs = provider_etf.fetch_all()
    providers = {p.id: p.name for p in provider.fetch_by_ids(sorted({e.provider_id for e in etfs if e.provider_id}))}
    newest = _newest_by_ticker(etfs, filed)
    current_pool = pool_date(etfs)
    opening = pool_opening(today, current_pool) if admit else None
    out = []
    for etf in etfs:
        latest = latest_dates.get(etf.id) if etf.id is not None else None
        m = measures.get(etf.id, HoldingsMeasures()) if etf.id is not None else HoldingsMeasures()
        superseded = bool(etf.ticker) and newest.get((etf.ticker or '').upper()) != etf.id
        failed = failed_rules(etf, set(filed), latest, today, superseded, m, providers.get(etf.provider_id),
                              etf.sec_series_id in non_transparent)
        member = current_pool is None or etf.admitted_on == current_pool     # no pool yet: nobody waits for one
        admitted_on = etf.admitted_on
        if opening is not None:
            if not failed or (member and latest is not None and failed == ['fresh']):
                admitted_on = opening
        elif not member:
            failed.append(QUARTERLY)
        out.append(Evaluated(etf=etf, failed=failed, latest=latest, status=status_for(failed, latest),
                             benchmark_id=benchmarks.get(etf.region or ''), measures=m, admitted_on=admitted_on))
    return out


def download_targets(as_of: date | None = None) -> list[Evaluated]:
    """The ETFs whose holdings are downloaded: those failing only rules their holdings decide, in the
    quarterly pool or waiting for the next."""
    return [e for e in evaluate(as_of) if set(e.failed) <= HOLDINGS_RULES | {QUARTERLY} and e.etf.ticker]


def _same(a: float | None, b: float | None) -> bool:
    return a == b if a is None or b is None else abs(a - b) < 1e-9


def _changed(e: Evaluated) -> bool:
    etf, m = e.etf, e.measures
    return (e.status != etf.status or e.benchmark_id != etf.benchmark_id or m.excess_sector != etf.excess_sector
            or not _same(m.sector_excess, etf.sector_excess) or not _same(m.benchmark_coverage, etf.benchmark_coverage)
            or not _same(m.weight_spread, etf.weight_spread) or e.admitted_on != etf.admitted_on)


def run(as_of: date | None = None, admit: bool = False) -> SelectionStats:
    """Applies the rules to every provider ETF and writes the statuses, benchmarks, holdings measures
    and pool dates that changed. admit: sets the quarterly pool when it is due (rule 17) - the holdings
    download's run only, which has the new funds' holdings."""
    today = as_of or date.today()
    stats = SelectionStats(as_of=today)
    changes: list[provider_etf.SelectionUpdate] = []
    evaluated = evaluate(today, admit)
    current_pool = pool_date([e.etf for e in evaluated])
    stats.pool_set = pool_opening(today, current_pool) if admit else None
    for e in evaluated:
        stats.by_status[e.status] += 1
        label = e.etf.ticker or e.etf.name or str(e.etf.id)
        if e.failed == [QUARTERLY]:
            stats.waiting.append(label)
        if stats.pool_set and e.admitted_on == stats.pool_set and e.etf.admitted_on != current_pool:
            stats.joined.append(label)
        if e.etf.id is None or not _changed(e):
            continue
        m = e.measures
        changes.append(provider_etf.SelectionUpdate(
            id=e.etf.id, status=e.status, benchmark_id=e.benchmark_id, sector_excess=m.sector_excess,
            excess_sector=m.excess_sector, benchmark_coverage=m.benchmark_coverage,
            weight_spread=m.weight_spread, admitted_on=e.admitted_on))
        if e.status == e.etf.status:
            continue
        stats.changed += 1
        if e.status == ACTIVE:
            stats.activated.append(label)
        elif e.etf.status == ACTIVE:
            stats.deactivated.append(f"{label} ({', '.join(e.failed) or e.status})")
    provider_etf.update_selection(changes)
    log.record_status(summary(stats))
    return stats


def summary(stats: SelectionStats) -> str:
    """The cron email's section: a title, then one short bullet per fact."""
    lines = [
        f"ETF selection {stats.as_of}",
        f"- {stats.by_status[ACTIVE]} active",
        f"- {stats.by_status[PENDING]} pending",
        f"- {stats.by_status[INACTIVE]} inactive",
        f"- {stats.changed} changed status",
    ]
    if stats.pool_set:
        lines.append(f"- Quarterly pool set for the {stats.pool_set} recalculation, {len(stats.joined)} new: {', '.join(sorted(stats.joined)) or 'none'}")
    if stats.waiting:
        lines.append(f"- Waiting for the next quarterly pool ({len(stats.waiting)}): {', '.join(sorted(stats.waiting))}")
    if stats.activated:
        lines.append(f"- Activated ({len(stats.activated)}): {', '.join(sorted(stats.activated))}")
    if stats.deactivated:
        lines.append(f"- Deactivated ({len(stats.deactivated)}):")
        lines += [f"  - {d}" for d in sorted(stats.deactivated)]
    return "\n".join(lines)
