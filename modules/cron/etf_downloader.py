"""
The provider ETFs' holdings from FMP (etf/holdings), on the daily run days.

Downloads every ETF the selection rules make a download target (modules/sec/etf_selection.py:
the active and pending ETFs, and those failing only the freshness rule - so a fund comes back as
soon as FMP refreshes it), resolves each line to a ticker, and stores the lines under FMP's
holdings date (their latest updatedAt), replacing any stored for that date. An ETF whose lines
include an option or an equity-linked note (etf_selection.is_contract_line) is marked
(provider_etf.contracts_found) - the selection keeps it out for good. Then the selection runs
again on the new holdings.

A line's ticker, first match wins:
  1. one of our tickers by FMP symbol, ISIN or CUSIP (index_funds.matched_ticker_id) - no FMP call;
     never for a note, option, right or warrant described as one (company.is_instrument_line:
     "JPMORGAN CHASE ELN 08/27" carries JPM's symbol, "Alphabet Inc 6.25% 05/15/2029" GOOGL's).
     FMP maps some lines to another company and gives them its symbol, ISIN and CUSIP (PIEQ's
     "ERSTE GROUP BANK AG" as Emergent BioSolutions' EBS): a match whose company isn't named like
     the line at all (index_funds.names_agree) and that the price check refutes is misidentified,
     and the line goes on by its name alone (line_price.name_only) - steps 3 to 5;
  2. none for a line that isn't a stock or has no positive weight (a short or an accrual): those
     instrument lines, a fund or ETF FMP knows (one of our tickers marked invalid as one - MAGS,
     XLV, a money-market fund), cash, currencies, money-market funds, derivatives by word
     (etf_profile.is_stock_line). An ETF line seen for the first time is registered as one at
     step 4 and counts as a non-stock from the next run;
  3. a line with no symbol and no ISIN: the one company of ours with a listing of that name
     (index_funds.matched_by_name - "VOLVO AB COMMON STOCK SEK" is AB Volvo) whose price agrees with
     the line's (line_price.PriceCheck - names can't tell apart companies of one name: JIG's
     "TAIWAN SEMICONDUCTOR" at $342 is TSMC's ADR, not 5425.TWO) - no FMP call, every run, before
     the previous holdings: the FMP name search's looser match carried wrong companies over for
     good ("Vale SA" as Valeo, "U-Haul Holding Co" as Haulotte, "Target Corp" as an OTC Target
     Group - Nov 2026);
  4. the same line (symbol, ISIN, CUSIP, name) in the ETF's previous holdings: its ticker - this
     covers the stocks FMP lists by name only that step 3 can't tell apart; checked as step 1 / 3
     match (_agrees), else resolved again at step 5 at once;
  5. a line left unresolved in the previous holdings is tried again only with retry_unresolved (by
     default on the generation day - modules/cron/schedule.py - before the generators); else it is
     resolved from FMP (TickerResolver.resolve_fmp_line: its symbol's profile when its ISIN / CUSIP
     agree, or its name and the price check, else its ISIN, else a verified name search whose
     candidates' profile prices must pass the price check), registering
     a new ticker with its ESG - the ticker maintenance that follows (profiles, values, masters,
     style) takes it from there.
A stock line left unresolved is counted as a private holding (unlisted) when its own lines say so
(unlisted - CNEQ's VAST Data series, Figure AI): it can never be a best idea, but it isn't a miss
of ours either; the email lists both.
"""
import log
import re
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from modules import config
from modules.core import api_stocks
from modules.cron import schedule
from modules.object import batch_run, provider_etf, provider_etf_holding
from modules.object.batch_run import BatchRun
from modules.object.provider_etf_holding import ProviderEtfHolding
from modules.sec import etf_profile, etf_selection
from modules.sec.etf_selection import Evaluated, SelectionStats
from modules.ticker import index_funds, line_price
from modules.ticker import util as tu
from modules.ticker.index_funds import Listings
from modules.ticker.line_price import PriceCheck
from modules.ticker.resolver import TickerResolver


LineKey = tuple[str | None, str | None, str | None, str | None]   # symbol, ISIN, CUSIP, name
# How a line got its ticker (or didn't), in the summary's order
MATCHED, CARRIED, RESOLVED, UNRESOLVED, UNLISTED, NOT_STOCK = (
    'matched', 'carried', 'resolved', 'unresolved', 'unlisted', 'not_stock')

# A private company's shares as funds name them: a share series ("VAST DATA SERIES 'B' PREFERRED",
# "DATABRICKS, INC. SERIES K"), preferred, a partnership / LLC / public benefit corporation
# ("2026 VDC LP", "OPEN AI GROUP PBC"); and placeholder identifiers ("DUMMYALG1").
_PRIVATE_NAME = re.compile(r"\bseries\s+['\"]?[a-z0-9-]+|\bpreferred\b|\bpfd\b|\bpbc\b|\b(?:lp|llc)\b", re.IGNORECASE)
_PLACEHOLDER_ID = re.compile(r'dummy', re.IGNORECASE)


@dataclass
class DownloadStats:
    as_of: date
    retry_unresolved: bool
    targets: int = 0
    stored: int = 0                                           # ETFs whose holdings were stored
    no_date: list[str] = field(default_factory=list)         # FMP lines without a date: not stored
    failed: list[str] = field(default_factory=list)          # "TICKER: error" - no holdings on FMP included
    lines: int = 0
    outcomes: Counter = field(default_factory=Counter)        # MATCHED ... NOT_STOCK -> lines
    unresolved_weight: dict[str, float] = field(default_factory=dict)   # ETF ticker -> its unresolved stock weight
    unlisted_weight: dict[str, float] = field(default_factory=dict)     # ETF ticker -> its private holdings' weight (unlisted)
    contracts: dict[int, date] = field(default_factory=dict)  # ETF id -> holdings date showing contracts
    contracts_new: list[str] = field(default_factory=list)   # ETFs whose holdings show contracts for the first time
    price_rejected: list[str] = field(default_factory=list)  # carried-over tickers the price check refutes
    misidentified: list[str] = field(default_factory=list)   # lines FMP gave another company's symbol / ISIN / CUSIP
    selection: SelectionStats | None = None


def _line_key(line: dict) -> LineKey:
    return (line.get('asset') or None, line.get('isin') or None, line.get('securityCusip') or None, line.get('name') or None)


def _previous(etf_id: int, listings: Listings) -> dict[LineKey, int | None]:
    """The ETF's previous lines -> their ticker (None: unresolved), a ticker no longer valid dropped."""
    out: dict[LineKey, int | None] = {}
    for h in provider_etf_holding.fetch_latest_lines(etf_id):
        t = listings.by_id.get(h.ticker_id) if h.ticker_id is not None else None
        if h.ticker_id is None or (t is not None and not t.invalid):
            out[(h.symbol, h.isin, h.cusip, h.name)] = h.ticker_id
    return out


def _identified(line: dict) -> bool:
    return bool(line.get('asset') or line.get('isin'))


def _agrees(line: dict, tid: int, listings: Listings, check: PriceCheck) -> bool:
    """Whether ticker `tid` stands as the line's: a line FMP identifies (a symbol or an ISIN)
    unless its name isn't the company's at all (index_funds.names_agree) and the price check
    refutes it - FMP maps some lines to another company with that company's identifiers; a line
    with neither (the name and perhaps a CUSIP) only while the price check passes it."""
    if _identified(line):
        return index_funds.names_agree(line, tid, listings) or check.company_agrees(tid, line)
    return check.company_agrees(tid, line)


def _resolve(line: dict, previous: dict[LineKey, int | None], listings: Listings, resolver: TickerResolver,
             retry: bool, check: PriceCheck, stats: DownloadStats | None = None) -> tuple[int | None, str]:
    """The line's ticker and how it got it (see the module docstring)."""
    key = _line_key(line)
    tid = index_funds.matched_ticker_id(line, listings)
    if tid is not None:
        if _agrees(line, tid, listings, check):
            return tid, MATCHED
        # misidentified: FMP's symbol / ISIN / CUSIP are another company's - only the name is the
        # fund's ("ERSTE GROUP BANK AG" with Emergent BioSolutions' EBS and ISIN), so it is resolved
        # by that name alone (the previous holdings still by the line's full key)
        if stats is not None:
            stats.misidentified.append(f"{line.get('name')} (not {_label(listings, tid)})")
        line = line_price.name_only(line)
    if (line.get('weightPercentage') or 0) <= 0 or not etf_profile.is_stock_line(line, None, listings):
        return None, NOT_STOCK
    tid = index_funds.matched_by_name(line, listings, check.company_agrees)
    if tid is not None:
        return tid, MATCHED
    carried = previous.get(key)
    if carried is not None:
        # a carried-over ticker is checked as a match is; one refuted is resolved again from FMP
        # below (not left unresolved until the generation day)
        if _agrees(line, carried, listings, check):
            return carried, CARRIED
        if stats is not None:
            stats.price_rejected.append(f"{line.get('name')} (carried {_label(listings, carried)})")
    elif key in previous and not retry:
        return None, UNRESOLVED
    fmp_key = _line_key(line)
    try:
        tid = resolver.resolve_fmp_line(*fmp_key, accept=lambda profile: check.profile_agrees(profile, line))
    except Exception as e:
        log.record_notice(f"Could not resolve holding line {fmp_key}: {e}")
        tid = None
    return tid, RESOLVED if tid is not None else UNRESOLVED


def _label(listings: Listings, tid: int) -> str:
    t = listings.by_id.get(tid)
    return f"{t.symbol}/{t.exchange}" if t else str(tid)


def unlisted(rows: list[dict], outcomes: list[str], listings: Listings) -> set[int]:
    """Which of an ETF's unresolved lines (outcomes[i] == UNRESOLVED) are private holdings rather
    than listed stocks we failed to resolve - lines with no symbol and no ISIN that:
      - are named as a private company's shares (_PRIVATE_NAME) or carry a placeholder CUSIP;
      - share their first name word with such a line ("VAST DATA COMMON STOCK" beside "VAST DATA
        SERIES 'B' PREFERRED");
      - or carry no CUSIP either and match none of our listings' names (index_funds.names_a_listing
        - so not "TELE2 AB-B SHS"), in a fund that holds private companies (a line named as
        their shares) and identifies its listed holdings: its resolved stock lines (not named as
        private shares - CNEQ's "ANTHROPIC PBC") carry a symbol, ISIN or CUSIP for
        config.EtfDownloader.UNLISTED_IDENTIFIED_SHARE of their weight (CNEQ's "FIGURE AI",
        ARKW's "KALSHI INC."). A fund naming some listed stocks only by name (JIG's "EPIROC AB", ABLG)
        gets none by this rule: a miss of ours must stay counted as one.
    Read from the lines and our listings alone, no FMP call, so a line carried over unresolved is
    told apart the same way every day."""
    def weight(r: dict) -> float:
        return max(r.get('weightPercentage') or 0, 0)

    resolved = [r for r, o in zip(rows, outcomes)
                if o in (MATCHED, CARRIED, RESOLVED) and not _PRIVATE_NAME.search(r.get('name') or '')]
    total = sum(weight(r) for r in resolved)
    identified = sum(weight(r) for r in resolved if r.get('asset') or r.get('isin') or r.get('securityCusip'))
    identifies = total > 0 and identified / total >= config.EtfDownloader.UNLISTED_IDENTIFIED_SHARE

    candidates = [i for i, o in enumerate(outcomes) if o == UNRESOLVED and not rows[i].get('asset') and not rows[i].get('isin')]

    def first_word(r: dict) -> str | None:
        tokens = tu.name_tokens(r.get('name') or '')
        return tokens[0] if tokens else None

    marked = {i for i in candidates if _PRIVATE_NAME.search(rows[i].get('name') or '')
              or _PLACEHOLDER_ID.search(rows[i].get('securityCusip') or '')}
    marked_words = {first_word(rows[i]) for i in marked} - {None}
    # stock lines only: "DREYFUS INSTITUTIONAL PREFERRED GOVERNMENT MONEY M" is no private company
    holds_private = bool(marked) or any(o in (MATCHED, CARRIED, RESOLVED) and _PRIVATE_NAME.search(r.get('name') or '')
                                        and not r.get('asset') and not r.get('isin') for r, o in zip(rows, outcomes))
    return {i for i in candidates if i in marked or first_word(rows[i]) in marked_words
            or (holds_private and identifies and not rows[i].get('securityCusip')
                and not index_funds.names_a_listing(rows[i], listings))}


def _fetch(target: Evaluated) -> tuple[Evaluated, list[dict], Exception | None]:
    try:
        return target, api_stocks.get_etf_holdings(target.etf.ticker or ''), None
    except Exception as e:
        return target, [], e


def _store(target: Evaluated, rows: list[dict], listings: Listings, resolver: TickerResolver, check: PriceCheck,
           stats: DownloadStats) -> None:
    etf = target.etf
    label = etf.ticker or str(etf.id)
    day = index_funds.holdings_date(rows)
    if day is None:
        stats.no_date.append(label)
        return
    assert etf.id is not None
    if etf_selection.has_contract_lines(rows):
        stats.contracts[etf.id] = day
        if etf.contracts_found is None:
            stats.contracts_new.append(label)
    previous = _previous(etf.id, listings)
    resolved = [_resolve(r, previous, listings, resolver, stats.retry_unresolved, check, stats) for r in rows]
    private = unlisted(rows, [outcome for _, outcome in resolved], listings)
    lines = []
    unresolved_weight = unlisted_weight = 0.0
    for i, (r, (tid, outcome)) in enumerate(zip(rows, resolved)):
        if i in private:
            outcome = UNLISTED
        stats.outcomes[outcome] += 1
        weight = (r['weightPercentage'] / 100) if r.get('weightPercentage') is not None else None
        if outcome == UNRESOLVED and weight:
            unresolved_weight += weight
        elif outcome == UNLISTED and weight:
            unlisted_weight += weight
        lines.append(ProviderEtfHolding(
            id=None, created_at=None, provider_etf_id=etf.id,
            holding_date=datetime.combine(day, datetime.min.time()), ticker_id=tid,
            shares=r.get('sharesNumber'), market_value=r.get('marketValue'), weight=weight,
            symbol=r.get('asset') or None, name=r.get('name') or None, isin=r.get('isin') or None,
            cusip=r.get('securityCusip') or None,
        ))
    provider_etf_holding.replace_holdings(etf.id, datetime.combine(day, datetime.min.time()), lines)
    provider_etf.set_last_downloaded(etf.id, datetime.now(timezone.utc).replace(tzinfo=None))
    stats.stored += 1
    stats.lines += len(lines)
    if unresolved_weight > 0:
        stats.unresolved_weight[label] = unresolved_weight
    if unlisted_weight > 0:
        stats.unlisted_weight[label] = unlisted_weight


def summary(stats: DownloadStats) -> str:
    """The cron email's section: a title, then one short bullet per fact."""
    lines = [
        f"Provider ETF holdings (FMP) {stats.as_of}{' - unresolved lines retried' if stats.retry_unresolved else ''}",
        f"- {stats.stored} of {stats.targets} ETF(s) stored",
        f"- {len(stats.no_date)} without a holdings date" + (f": {', '.join(stats.no_date[:10])}" if stats.no_date else ""),
        f"- {len(stats.failed)} failed" + (":" if stats.failed else ""),
        *(f"  - {f}" for f in stats.failed[:10]),
        f"- {stats.lines:,} lines:",
        f"  - {stats.outcomes[MATCHED]:,} matched to our tickers",
        f"  - {stats.outcomes[CARRIED]:,} carried over",
        f"  - {stats.outcomes[RESOLVED]:,} resolved from FMP",
        f"  - {stats.outcomes[UNRESOLVED]:,} stock line(s) unresolved",
        f"  - {stats.outcomes[UNLISTED]:,} private holding(s) - unlisted",
        f"  - {stats.outcomes[NOT_STOCK]:,} not stocks",
    ]
    if stats.contracts_new:
        lines.append(f"- Holdings showing options / equity-linked notes for the first time (out for good): "
                     f"{', '.join(sorted(stats.contracts_new))}")
    if stats.misidentified:
        lines.append(f"- {len(set(stats.misidentified))} line(s) with another company's symbol / ISIN (name and price disagree), "
                     f"resolved by name:")
        lines += [f"  - {r}" for r in sorted(set(stats.misidentified))[:10]]
    if stats.price_rejected:
        lines.append(f"- {len(set(stats.price_rejected))} carried-over ticker(s) refuted by the line's price, resolved again:")
        lines += [f"  - {r}" for r in sorted(set(stats.price_rejected))[:10]]
    worst = sorted(stats.unresolved_weight.items(), key=lambda kv: -kv[1])[:5]
    if worst:
        lines.append("- Most unresolved stock weight:")
        lines += [f"  - {t} {w:.1%}" for t, w in worst]
    most_private = sorted(stats.unlisted_weight.items(), key=lambda kv: -kv[1])[:5]
    if most_private:
        lines.append("- Most private holdings' weight (unlisted):")
        lines += [f"  - {t} {w:.1%}" for t, w in most_private]
    return "\n".join(lines)


def run(as_of: date | None = None, retry_unresolved: bool | None = None) -> DownloadStats:
    """
    Downloads, resolves and stores the holdings of every download target, then applies the
    selection rules. Raises - so the cron emails the failure - when more than config.EtfDownloader.MAX_FAILED_SHARE of
    the targets fail or come back empty. Lines left unresolved before are tried again with
    retry_unresolved - by default on the generation day (the cron passes its own).
    """
    today = as_of or date.today()
    retry = schedule.is_generation_day(today) if retry_unresolved is None else retry_unresolved
    batch_run_id = batch_run.insert(BatchRun(process='etf_downloader', activation='auto'))
    stats = DownloadStats(as_of=today, retry_unresolved=retry)
    try:
        targets = etf_selection.download_targets(today)
        stats.targets = len(targets)
        log.record_status(f"Running ETF holdings download batch job ID {batch_run_id} - {len(targets)} ETF(s).")
        if targets:
            listings = index_funds.our_listings()
            resolver = TickerResolver(TickerResolver.POPULATE_TICKER)
            check = PriceCheck(listings, today)
            pool = ThreadPoolExecutor(max_workers=config.EtfDownloader.FETCH_WORKERS)
            try:
                for n, (target, rows, error) in enumerate(pool.map(_fetch, targets), 1):
                    label = target.etf.ticker or str(target.etf.id)
                    if error is not None:
                        stats.failed.append(f"{label}: {str(error)[:200]}")
                    elif not rows:
                        stats.failed.append(f"{label}: no holdings on FMP")
                    else:
                        try:
                            _store(target, rows, listings, resolver, check, stats)
                        except Exception as e:
                            stats.failed.append(f"{label}: {str(e)[:200]}")
                    if n % 50 == 0:
                        print(f"[etf_downloader] {n}/{len(targets)} ETFs")
            finally:
                pool.shutdown(wait=True, cancel_futures=True)

        if len(stats.failed) > max(config.EtfDownloader.MIN_FAILED_TO_RAISE, config.EtfDownloader.MAX_FAILED_SHARE * len(targets)):
            log.record_status(summary(stats))
            raise Exception(f"{len(stats.failed)} of {len(targets)} ETF holdings downloads failed - first: {stats.failed[0]}")
        provider_etf.mark_contracts(stats.contracts)
        stats.selection = etf_selection.run(today, admit=True)
        log.record_status(summary(stats))
        batch_run.update_completed_at(batch_run_id)
        return stats

    except Exception as e:
        log.record_error(f"Error in the ETF holdings download: {e}")
        raise
