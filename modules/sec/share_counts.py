"""
Shares outstanding from US filers' cover pages (sec_share_count), and the share counts they decide.

FMP has no single consistent share count: its live quote (profile, quote, market-capitalization)
and its daily market-cap history - the one we store - each use their own, and either can be the
wrong one, or count only some of a company's classes (Tesla, Dec 2026: history 18% under the
quote and the SEC; Vivmark: both off). The SEC cover page of every 10-Q / 10-K states the shares
outstanding of each class of common stock on a recent date (dei:EntityCommonStockSharesOutstanding)
- the company's own count, independent of FMP.

run() reads, for the screened companies' US-exchange listings in US dollars with a CIK, each
CIK's latest 10-Q / 10-K (config.SecShares.FORMS; the submissions JSON, then the filing's
rendered cover page R1.htm - 50-120 KB, its unit in the header: "shares in Millions") and stores
the classes' total. Then decide() lets it settle every listing whose stored history is
config.SecShares.TRIGGER_FACTOR or more off it:
  - the quote agrees with the SEC (config.SecShares.TOLERANCE): the quote's count becomes the
    listing's verified count (ticker.verified_shares) and the history is rewritten to it;
  - else, when the quote and the history disagree too (by config.SecShares.TRIGGER_FACTOR), the
    company has a single class and the SEC's count is within config.SecShares.MAX_ALONE_FACTOR of
    one of them: the SEC's count does (further off it counts something else: a 10-Q filer whose
    US line trades receipts states ordinary shares - BeOne, 13 to an ADS);
  - else nothing - the quote and the history agreeing against the SEC is most often a count that
    changed since the cover date (a merger) or classes worth different amounts (Berkshire's A
    share is 1,500 B shares; summed classes are the company only when they are worth the same).
A history that agrees with the SEC, or that it can't settle, is left as it is.

Run by hand monthly with the SEC list (scripts/current_sec_active_etfs.py) - the SEC blocks the
hosted cron's IP. The weekly profile refresh (refresh.verify_share_count) and the generation day's
check (modules/ticker/share_check.py) read the stored counts.
"""
import json
import re
import log
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from html import unescape
from modules import config
from modules.core.db import db_pool_instance
from modules.object import screener_company, sec_share_count, ticker
from modules.object.sec_share_count import SecShareCount
from modules.object.ticker import Ticker
from modules.sec import edgar
from modules.ticker import company, master, pricing
from modules.ticker import util as tu
from modules.ticker.resolver import TickerResolver

_SHARE_UNIT = re.compile(r'shares in (thousands|millions|billions)', re.I)   # not "$ in Billions" (a 10-K's public float)
_UNITS = {'thousands': 1e3, 'millions': 1e6, 'billions': 1e9}
_ROW = re.compile(r'<tr[^>]*>(.*?)</tr>', re.S)
_CELL = re.compile(r'<t[dh][^>]*>(.*?)</t[dh]>', re.S)
_DATE = re.compile(r'([A-Z][a-z]{2})\.? (\d{1,2}), (\d{4})')


@dataclass
class ShareCountRunStats:
    companies: int = 0                                  # CIKs read (screened companies' US-dollar US listings)
    no_report: int = 0                                  # ... with no 10-Q / 10-K (20-F / 40-F filers, new listings)
    new: int = 0                                        # new filings read
    stored: int = 0                                     # ... with a count, stored
    no_count: list[str] = field(default_factory=list)   # "symbol accession" cover pages without one
    failed: list[str] = field(default_factory=list)     # "cik: error"
    decided: list[str] = field(default_factory=list)    # listings whose verified count the SEC set or changed
    left: list[str] = field(default_factory=list)       # listings off the SEC that it can't settle


def _text(cell: str) -> str:
    return unescape(re.sub(r'<[^>]+>', ' ', cell)).replace('\xa0', ' ').strip()


def parse_cover_page(html: str) -> tuple[float, int, date | None] | None:
    """(shares of every class together, classes, the count's date) from a rendered cover page
    (R1.htm), or None when it states no count. The unit is the header's ("shares in Millions";
    a 10-K's "$ in Billions" is its public float's); the count's date is the latest date in the
    header (the period end comes first). Rows under a dei_LegalEntityAxis section are another
    registrant's - a utility's combined 10-Q lists each subsidiary's shares (Southern: Alabama
    Power, Georgia Power, ...) - and are left out; a class section (StatementClassOfStockAxis) is
    the filer's own again."""
    rows = _ROW.findall(html)
    if not rows:
        return None
    header = ' '.join(_text(c) for r in rows[:2] for c in _CELL.findall(r))
    unit_match = _SHARE_UNIT.search(header)
    unit = _UNITS[unit_match.group(1).lower()] if unit_match else 1.0
    dates = [datetime.strptime(' '.join(m.groups()), '%b %d %Y').date() for m in _DATE.finditer(header)]
    counts = []
    other_registrant = False
    for r in rows:
        if 'dei_LegalEntityAxis' in r:
            other_registrant = True
        elif 'StatementClassOfStockAxis' in r:
            other_registrant = False
        if other_registrant or 'dei_EntityCommonStockSharesOutstanding' not in r:
            continue
        values = [_text(c).replace(',', '') for c in _CELL.findall(r)[1:]]
        number = next((v for v in values if re.fullmatch(r'\d+(\.\d+)?', v)), None)
        if number is not None:
            counts.append(float(number) * unit)
    if not counts or sum(counts) <= 0:
        return None
    return sum(counts), len(counts), max(dates) if dates else None


def latest_report(cik: str) -> tuple[str, str, date] | None:
    """(form, accession, filing date) of the CIK's latest 10-Q / 10-K, or None."""
    recent = json.loads(edgar.get(f'https://data.sec.gov/submissions/CIK{int(cik):010d}.json'))['filings']['recent']
    for i, form in enumerate(recent['form']):
        if form in config.SecShares.FORMS:
            return form, recent['accessionNumber'][i], date.fromisoformat(recent['filingDate'][i])
    return None


def read_filing(cik: str, accession: str) -> tuple[float, int, date | None] | None:
    html = edgar.get(f'https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession.replace("-", "")}/R1.htm')
    return parse_cover_page(html.decode('utf-8', 'ignore'))


def is_sec_listing(t: Ticker) -> bool:
    """A listing the SEC count speaks for: a company's master (its primary listing; _targets) and an
    ordinary-share line with a CIK on a US exchange, in US dollars - the 10-Q / 10-K filer's own
    shares, priced as they are counted."""
    return (bool(t.cik) and not t.invalid and t.master_ticker_id is None and t.exchange in config.Markets.US_LISTING_EXCHANGES
            and tu.listing_currency(t.exchange, t.currency) == 'USD' and not company.is_secondary_line(t))


def current_count(t: Ticker, as_of: date | None = None) -> SecShareCount | None:
    """The listing's stored SEC count filed within config.SecShares.MAX_AGE_DAYS, if it is an SEC listing."""
    if not is_sec_listing(t):
        return None
    since = (as_of or date.today()) - timedelta(days=config.SecShares.MAX_AGE_DAYS)
    return sec_share_count.fetch_latest_for_cik(t.cik, since)


def agrees(a: float | None, b: float | None, tolerance: float = config.SecShares.TOLERANCE) -> bool:
    return bool(a) and bool(b) and a > 0 and b > 0 and max(a, b) / min(a, b) <= 1 + tolerance


def is_comparable(sec_shares: float, counts: list[float | None]) -> bool:
    """Whether an SEC count is within config.SecShares.MAX_ALONE_FACTOR of one of FMP's counts - the
    same shares, not ordinary shares behind receipts or the listed class of an Up-C."""
    return any(agrees(sec_shares, c, config.SecShares.MAX_ALONE_FACTOR - 1) for c in counts if c)


def decide(stored: float, quote: float | None, sec: SecShareCount) -> tuple[float | None, str]:
    """(the share count to verify, why) for a listing whose stored history (stored: its share
    count) is off the SEC's count; (None, why) when the SEC can't settle it (the module's docstring)."""
    if agrees(quote, sec.shares):
        return quote, f"quote ({quote:,.0f}) and SEC ({sec.shares:,.0f}, {sec.form_type} {sec.filing_date}) agree against the history ({stored:,.0f})"
    if agrees(quote, stored, config.SecShares.TRIGGER_FACTOR - 1):
        return None, (f"FMP's quote ({quote:,.0f}) and history ({stored:,.0f}) agree against the SEC ({sec.shares:,.0f}"
                      f"{f' over {sec.classes} classes' if sec.classes > 1 else ''}, {sec.form_type} {sec.filing_date})")
    if sec.classes == 1 and is_comparable(sec.shares, [stored, quote]):
        return sec.shares, (f"SEC count {sec.shares:,.0f} ({sec.form_type} {sec.filing_date}) against the history ({stored:,.0f})"
                            + (f" and the quote ({quote:,.0f})" if quote else ""))
    return None, (f"SEC {sec.shares:,.0f} over {sec.classes} classes ({sec.form_type} {sec.filing_date}) agrees with neither "
                  f"the history ({stored:,.0f}) nor the quote ({f'{quote:,.0f}' if quote else '-'})")


def _targets(as_of: date) -> list[Ticker]:
    """The SEC listings of the companies in the latest screen on or before as_of that are their
    company's master (its primary listing - what sets the company's cap): a sibling can be a
    preferred, a note or a unit FMP names like the company (Affiliated Managers Group's notes,
    Bitmine's preferred), whose price times the company's share count is meaningless."""
    screen_date = screener_company.fetch_latest_date(as_of)
    if screen_date is None:
        return []
    with db_pool_instance.get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT t.id FROM ticker t JOIN screener_company sc ON sc.ticker_id = COALESCE(t.master_ticker_id, t.id) "
            "WHERE sc.screen_date = %s AND t.master_ticker_id IS NULL AND t.cik IS NOT NULL AND t.exchange = ANY(%s) AND t.invalid IS NULL;",
            (screen_date, list(config.Markets.US_LISTING_EXCHANGES)))
        ids = [r[0] for r in cur.fetchall()]
    return [t for t in ticker.fetch_by_ids(ids) if is_sec_listing(t)]


def _quote_shares(ticker_ids: list[int]) -> dict[int, float]:
    """Each listing's share count in its latest stored screen (the quote's: market cap / price)."""
    with db_pool_instance.get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT ON (ticker_id) ticker_id, market_cap / price FROM screener_listing "
            "WHERE ticker_id = ANY(%s) AND market_cap > 0 AND price > 0 ORDER BY ticker_id, screen_date DESC;",
            (ticker_ids,))
        return {r[0]: r[1] for r in cur.fetchall()}


def _stored_shares(ticker_ids: list[int]) -> dict[int, float]:
    """Each listing's share count in its latest stored value (market cap / price; US-dollar listings)."""
    with db_pool_instance.get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT ON (ticker_id) ticker_id, market_cap / stock_price FROM ticker_value "
            "WHERE ticker_id = ANY(%s) AND market_cap > 0 AND stock_price > 0 ORDER BY ticker_id, value_date DESC;",
            (ticker_ids,))
        return {r[0]: r[1] for r in cur.fetchall()}


def summary(stats: ShareCountRunStats) -> str:
    """The run's report: a title, then one short bullet per fact."""
    lines = [
        "Share counts (SEC 10-Q / 10-K cover pages)",
        f"- {stats.companies} companies, {stats.no_report} with no 10-Q / 10-K",
        f"- {stats.new} new filing(s) read, {stats.stored} stored, {len(stats.no_count)} without a count",
    ]
    if stats.failed:
        lines.append(f"- {len(stats.failed)} failed (read again next run):")
        lines += [f"  - {f}" for f in stats.failed[:10]]
    lines.append(f"- {len(stats.decided)} share count(s) verified by the SEC" + (":" if stats.decided else ""))
    lines += [f"  - {d}" for d in stats.decided]
    if stats.left:
        lines.append(f"- {len(stats.left)} off the SEC, not settled:")
        lines += [f"  - {d}" for d in stats.left]
    return "\n".join(lines)


def apply(as_of: date | None = None, stats: ShareCountRunStats | None = None) -> ShareCountRunStats:
    """Lets the stored SEC counts settle the screened companies' SEC listings whose stored history
    is config.SecShares.TRIGGER_FACTOR or more off them (decide()); rewrites each settled history and
    refreshes the company caps."""
    today = as_of or date.today()
    stats = stats or ShareCountRunStats()
    targets = _targets(today)
    since = today - timedelta(days=config.SecShares.MAX_AGE_DAYS)
    counts = sec_share_count.fetch_latest(since)
    ids = [t.id for t in targets]
    stored, quote = _stored_shares(ids), _quote_shares(ids)
    resolver = TickerResolver(TickerResolver.POPULATE_TICKER)
    changed = False
    for t in targets:
        sec, have = counts.get(t.cik), stored.get(t.id)
        if not sec or not have or agrees(have, sec.shares, config.SecShares.TRIGGER_FACTOR - 1):
            continue
        verified, why = decide(have, quote.get(t.id), sec)
        label = f"{t.symbol}:{t.exchange} {t.name}"
        if verified is None:
            stats.left.append(f"{label} - {why}")
            continue
        if t.verified_shares and abs(verified / t.verified_shares - 1) < config.Refresh.SAME_SHARES_TOLERANCE:
            continue
        ticker.update_verified_shares(t.id, verified)
        result = pricing.resync_value_history(
            t.id, resolver.get_full_symbol(t), tu.listing_currency(t.exchange, t.currency), verified_shares=verified)
        stats.decided.append(f"{label} - {verified:,.0f} shares: {why}; history rewritten ({result})")
        log.record_notice(f"SEC share counts: {label} verified at {verified:,.0f} shares ({why}), value history rewritten ({result}).")
        changed = True
    if changed:
        master.refresh_company_data()
    return stats


def run(as_of: date | None = None) -> ShareCountRunStats:
    """Stores each screened company's latest 10-Q / 10-K count not stored yet, then apply().
    A filing that can't be read is read again next run.

    Raises when more than config.SecShares.MAX_FAILED_SHARE of the companies fail."""
    today = as_of or date.today()
    stats = ShareCountRunStats()
    log.record_status("Starting the SEC share counts")
    try:
        targets = _targets(today)
        ciks = sorted({t.cik for t in targets})
        symbol = {t.cik: t.symbol for t in targets}
        stats.companies = len(ciks)
        stored = sec_share_count.fetch_accessions()
        items: list[SecShareCount] = []
        for cik in ciks:
            try:
                report = latest_report(cik)
                if report is None:
                    stats.no_report += 1
                    continue
                form, accession, filed = report
                if accession in stored:
                    continue
                stats.new += 1
                parsed = read_filing(cik, accession)
                if parsed is None:
                    stats.no_count.append(f"{symbol[cik]} {accession}")
                    continue
                shares, classes, as_of_date = parsed
                items.append(SecShareCount(cik=cik, accession_number=accession, form_type=form, filing_date=filed,
                                           as_of_date=as_of_date, shares=shares, classes=classes))
            except Exception as e:
                stats.failed.append(f"{cik} ({symbol[cik]}): {str(e)[:300]}")
        sec_share_count.upsert_many(items)
        stats.stored = len(items)
        if len(stats.failed) > max(config.SecShares.MIN_FAILED_TO_RAISE, config.SecShares.MAX_FAILED_SHARE * stats.companies):
            raise Exception(f"{len(stats.failed)} of {stats.companies} companies' SEC share counts failed - first: {stats.failed[0]}")
        apply(today, stats)
        log.record_status(summary(stats))
        return stats

    except Exception as e:
        log.record_error(f"Error in share_counts: {e}")
        raise
