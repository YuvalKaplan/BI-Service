import log
from dataclasses import dataclass, field
from datetime import date, timedelta
from modules import config
from modules.core import api_stocks
from modules.cron import screener
from modules.cron.screener import describe, row_symbol
from modules.object import batch_run, ticker, ticker_value, screener_listing, screener_company
from modules.object.screener_listing import ScreenerListing, LINE_HOME, LINE_FOREIGN
from modules.object.ticker import Ticker
from modules.object.screener_company import ScreenerCompany
from modules.ticker import company, identity, valuation
from modules.ticker import util as tu


@dataclass
class CompanyBuildStats:
    screen_date: date
    home_lines: int = 0
    home_attached: list[str] = field(default_factory=list)       # home lines the screener left unregistered, attached here (valid now)
    home_unregistered: list[str] = field(default_factory=list)   # left out: home line whose ticker is still invalid (or missing)
    no_value: list[str] = field(default_factory=list)            # left out: no market cap stored for the screen date
    non_equity: list[str] = field(default_factory=list)          # left out: a note / preferred line (company.is_non_equity_line)
    foreign_duplicates: list[str] = field(default_factory=list)  # skipped: foreign line of a company already in
    foreign_currency: list[str] = field(default_factory=list)    # skipped: foreign line quoted in another currency
    foreign_us_issued: list[str] = field(default_factory=list)   # skipped: foreign line with a US ISIN (a US security's mirror)
    foreign_depositary: list[str] = field(default_factory=list)  # skipped: foreign depositary receipt (a home company's mirror)
    foreign_admitted: list[str] = field(default_factory=list)    # foreign line admitted (company not found elsewhere)
    foreign_home_left_out: list[str] = field(default_factory=list)  # skipped: foreign line of a company whose home line was left out
    duplicate_companies: list[str] = field(default_factory=list) # dropped by the company-level duplicate guard
    us_companies: int = 0
    intl_companies: int = 0


def summary(stats: CompanyBuildStats) -> str:
    """The cron email's section: a title, then one short bullet per fact."""
    return "\n".join([
        f"Company builder {stats.screen_date}",
        f"- {stats.us_companies:,} US companies",
        f"- {stats.intl_companies:,} International companies",
        f"- {len(stats.no_value):,} listings without a validated value (or invalid) left out",
        *([f"- {len(stats.home_attached):,} home lines attached to their ticker, valid again since the screener ran:",
           *(f"  {x}" for x in stats.home_attached)] if stats.home_attached else []),
        *([f"- {len(stats.home_unregistered):,} home lines left out - their ticker is invalid (the company is in "
           f"the benchmarks only through another valid listing):",
           *(f"  {x}" for x in stats.home_unregistered)] if stats.home_unregistered else []),
        f"- {len(stats.non_equity):,} note/preferred lines left out",
        f"- {len(stats.foreign_admitted):,} foreign lines admitted",
        f"- {len(stats.foreign_duplicates):,} foreign duplicate lines skipped",
        f"- {len(stats.foreign_currency):,} other-currency lines skipped",
        f"- {len(stats.foreign_us_issued):,} US-issued foreign lines skipped",
        f"- {len(stats.foreign_depositary):,} foreign depositary receipts skipped",
        f"- {len(stats.duplicate_companies):,} duplicate companies dropped",
        *([f"- {len(stats.foreign_home_left_out):,} foreign lines skipped - their company's home line was left out "
           f"(the company is in no benchmark this week; best ideas impute its weight):",
           *(f"  {x}" for x in stats.foreign_home_left_out)] if stats.foreign_home_left_out else []),
    ])


def _attach_home_lines(home: list[ScreenerListing], screen_date: date, stats: CompanyBuildStats) -> None:
    """
    The home lines the screener left without a ticker: their ticker was flagged invalid when it
    registered them. On the generation day the screener runs before the valuation pass
    revalidates the flagged tickers (pricing: a market-cap mismatch FMP has since revised, a
    share count verified), so a ticker cleared minutes later stayed out of the screen - Devon,
    QXO, Vivmark and Orkla were in no benchmark on 1 Dec 2026. Each is attached to its
    (symbol, exchange) ticker when that is valid now (screener.register_listings) and valued for
    the screen date; one still invalid is listed (home_unregistered).
    """
    unattached = [l for l in home if not l.ticker_id and l.market_cap and l.market_cap > 0]
    if not unattached:
        return
    by_key = {(t.symbol, t.exchange): t for t in ticker.fetch_by_symbols(sorted({row_symbol(l.symbol) for l in unattached}))}
    valid: list[ScreenerListing] = []
    for l in unattached:
        t = by_key.get((row_symbol(l.symbol), l.exchange))
        if t is not None and not t.invalid:
            valid.append(l)
        else:
            stats.home_unregistered.append(f"{describe(l)} — " + (f"invalid: {t.invalid[:80]}" if t is not None else "no ticker"))
    if not valid:
        return
    screener.register_listings(valid)
    attached = [l for l in valid if l.ticker_id]
    stats.home_attached = [describe(l) for l in attached]
    valuation.store_values(valuation.targets_for_listings(attached), screen_date)
    log.record_status(f"Attached {len(attached)} home lines the screener had left unregistered (their ticker valid again).")


def _listing_caps(
    listings: list[ScreenerListing],
    screen_date: date,
    require_value: bool,
    stats: CompanyBuildStats,
) -> dict[int, tuple[str, float]]:
    """
    {ticker_id: (exchange, market cap in USD)} for the registered listings: the latest validated
    value stored on screen_date or up to config.CompanyBuilder.VALUE_WINDOW_DAYS before it — a market closed on the
    screen date (all of JPX on a Japanese holiday) keeps its last close. Without one (withheld
    in its grace period all week) the listing is left out when require_value (live: a snapshot
    needs a genuinely validated value); the sim passes False and falls back to the latest stored
    value — it re-fetches each listing's whole history anyway, so one bad data point mustn't
    throw a company out of every historical generation day. A listing flagged invalid is always left out,
    and so is a note or preferred line by its current data (company.is_non_equity_line: FMP reports
    no equity float for it, or its name is cut after a coupon) — the screener classified it by the
    screen's name alone, and a company screened only through such a line (Algonquin via its
    notes AQNB, whose FMP cap is the note's price x the company's shares) isn't a large-cap company.
    """
    ids = [l.ticker_id for l in listings if l.ticker_id]
    tickers_by_id = {t.id: t for t in ticker.fetch_by_ids(ids)}
    invalid = {tid: t.invalid for tid, t in tickers_by_id.items() if t.invalid}
    recent = ticker_value.fetch_market_caps_between(ids, screen_date - timedelta(days=config.CompanyBuilder.VALUE_WINDOW_DAYS), screen_date)
    latest = {} if require_value else ticker_value.fetch_latest_values(ids)
    out: dict[int, tuple[str, float]] = {}
    for l in listings:
        if not l.ticker_id:
            continue
        if l.ticker_id in invalid:
            stats.no_value.append(f"{describe(l)} — invalid: {invalid[l.ticker_id][:80]}")
            continue
        t = tickers_by_id.get(l.ticker_id)
        if t and company.is_non_equity_line(t.symbol, t.name, t.exchange, t.free_float):
            stats.non_equity.append(f"{describe(l)} — {t.name}" + (" (no equity float)" if t.free_float == 0 else ""))
            continue
        values = recent.get(l.ticker_id)
        cap = values[max(values)] if values else None
        if cap is None and l.ticker_id in latest:
            cap = latest[l.ticker_id][1]
        if cap is None:
            stats.no_value.append(describe(l))
            continue
        out[l.ticker_id] = (l.exchange, cap)
    return out


def _company_index(tickers: list[Ticker]) -> tuple[dict[int, Ticker], dict[int, int]]:
    by_id = {t.id: t for t in tickers}
    return by_id, {t.id: company.company_id(t, by_id) for t in tickers}


def _screen_foreign_lines(
    foreign: list[ScreenerListing],
    admitted_ids: set[int],
    stats: CompanyBuildStats,
    screened_ids: set[int] | None = None,
) -> list[ScreenerListing]:
    """
    Returns the foreign lines (LINE_FOREIGN) to admit: those whose company isn't already in —
    not a listing of an admitted company (after the master sync), no ISIN shared with
    one, no company name (depositary descriptors cut) matching one of the same domicile — nor
    of a company whose home line is in the screen (`screened_ids`) but was left out (invalid,
    no validated value: foreign_home_left_out): a mirror doesn't stand in for it (Meta, Dec 2026 -
    its NASDAQ line flagged invalid, its Canadian receipt META.TO entered the International
    benchmark at the receipts' own $53B; best ideas impute such a company's weight) — and
    whose FMP currency is their exchange's (a line quoted in another currency is a mirror of
    another market's data: Toyota on LSE in JPY), and whose ISIN isn't a US one (a US-issued
    security traded abroad is a mirror of one traded in the US - PCG6 in Frankfurt is Pacific Gas
    & Electric's preferred PCG-PA, under PG&E's whole cap; a company's own US line comes in as a
    home line), and that isn't a depositary receipt (company.is_depositary_line: a receipt abroad
    always mirrors a company listed at home - SGX's Thai receipts, Delta Electronics (Thailand)'s
    TDED under the whole company's $67B, aren't matched to their Bangkok line by name or ISIN; a
    company's own US receipt is a home line). What's left is a company listed only outside its
    domicile: dsm-firmenich (CH) in Amsterdam, Prada (IT) in Hong Kong.
    """
    all_t = ticker.fetch_all()
    by_id, company_of = _company_index(all_t)
    by_pair = {(t.symbol, t.exchange): t for t in all_t}
    admitted = {company_of[tid] for tid in admitted_ids if tid in company_of}
    # The companies of the home lines left out (an invalid listing is left out of the master sync,
    # so it's a company of its own, and its old siblings may form another group)
    left_out = {company_of[tid] for tid in (screened_ids or set()) - admitted_ids if tid in company_of} - admitted
    members: dict[int, list[Ticker]] = {}
    for t in all_t:
        if company_of[t.id] in admitted or company_of[t.id] in left_out:
            members.setdefault(company_of[t.id], []).append(t)
    isin_company = {t.isin: cid for cid, ms in members.items() for t in ms if t.isin}
    names_by_key: dict[tuple[str, str], list[tuple[str, int]]] = {}
    for cid, ms in members.items():
        for t in ms:
            toks = tu.name_tokens(identity.core_name(t.name))
            if toks and t.name:
                names_by_key.setdefault((t.country or '', toks[0]), []).append((identity.core_name(t.name), cid))

    def skip(l: ScreenerListing, cid: int, why: str) -> None:
        if cid in admitted:
            stats.foreign_duplicates.append(f"{describe(l)} — {why}")
        else:
            master = by_id[cid]
            stats.foreign_home_left_out.append(f"{describe(l)} — {why}; home line {master.symbol}:{master.exchange} left out"
                                               + (f" (invalid: {master.invalid[:60]})" if master.invalid else ""))

    to_add: list[ScreenerListing] = []
    for l in foreign:
        symbol, exchange = row_symbol(l.symbol), l.exchange
        country, core = l.country or '', identity.core_name(l.company_name)
        known = by_pair.get((symbol, exchange))
        toks = tu.name_tokens(core)
        if known and company_of.get(known.id) in admitted:
            master = by_id[company_of[known.id]]
            skip(l, company_of[known.id], f"listing of {master.symbol}:{master.exchange}")
            continue
        if known and known.isin and known.isin in isin_company:
            skip(l, isin_company[known.isin], f"ISIN {known.isin}")
            continue
        match = next(((n, cid) for n, cid in names_by_key.get((country, toks[0]), []) if tu.names_match(core, n)), None) if toks else None
        if match:
            skip(l, match[1], f"name matches {match[0]}")
            continue
        if company.is_depositary_line(known.name if known else None) or company.is_depositary_line(l.company_name):
            stats.foreign_depositary.append(f"{describe(l)} — {known.name if known else l.company_name}")
            continue
        currency = known.currency if known and known.currency else None
        isin = known.isin if known and known.isin else None
        if currency is None or isin is None:
            profile = api_stocks.get_stock_profile(l.symbol)
            if isinstance(profile, dict):
                currency = currency or profile.get('currency')
                isin = isin or profile.get('isin')
        if tu.isin_country(isin) == company.US:
            stats.foreign_us_issued.append(f"{describe(l)} — ISIN {isin}")
            continue
        if tu.normalize_currency(currency) != tu.currency_for_exchange(exchange):
            stats.foreign_currency.append(f"{describe(l)} — quoted in {currency}")
            continue
        stats.foreign_admitted.append(describe(l))
        to_add.append(l)
    return to_add


def _one_row_per_company(listing_caps: dict[int, tuple[str, float]]) -> list[tuple[int, str, float]]:
    """
    [(company_ticker_id, region, market_cap_usd)], one row per company. FMP reports the whole
    company's market cap on every listing, so listings are never summed — the company's cap is
    its master's company_market_cap (taken from its primary listing by
    master.refresh_company_data), else the listing's own value; its region is the company's.
    """
    tickers_by_id = {t.id: t for t in ticker.fetch_by_ids(list(listing_caps))}
    missing_masters = {
        t.master_ticker_id for t in tickers_by_id.values() if t.master_ticker_id
    } - set(tickers_by_id.keys())
    if missing_masters:
        tickers_by_id.update({t.id: t for t in ticker.fetch_by_ids(list(missing_masters))})

    out: dict[int, tuple[int, str, float]] = {}
    for tid, (exchange, market_cap) in listing_caps.items():
        t = tickers_by_id.get(tid)
        cid = company.company_id(t, tickers_by_id) if t else tid
        if cid in out:
            continue
        c = tickers_by_id.get(cid)
        cap = (c.company_market_cap if c and c.company_market_cap else None) or market_cap
        region = (c.region if c else None) or (company.US if exchange in config.Markets.US_LISTING_EXCHANGES else company.INTERNATIONAL)
        out[cid] = (cid, region, cap)
    return list(out.values())


def drop_duplicate_companies(
    rows: list[tuple[int, str, float]],
    stats: CompanyBuildStats | None = None,
    as_of: date | None = None,
) -> list[tuple[int, str, float]]:
    """
    Last safety net — companies the master sync failed to merge. rows: [(company_id, region,
    market_cap)]. Keeps one row per real company: companies anchored in their home market (or
    domiciled where we screen no exchange) first, then the rest by market (a US listing, another
    country's exchange, OTC), each by cap; each dropped when identity.duplicate_evidence ties it
    to a company already kept — across both regions, so a company can't sit in the US
    benchmark via its ADR and in the International one via its home listing. Caps are compared
    over the config.CompanyBuilder.RECENT_CAP_DAYS up to as_of (default today).
    """
    if not rows:
        return rows
    groups = ticker.fetch_group_members([cid for cid, _r, _mc in rows])
    ids = [t.id for ms in groups.values() for t in ms]
    as_of = as_of or date.today()
    recent = ticker_value.fetch_market_caps_between(ids, as_of - timedelta(days=config.CompanyBuilder.RECENT_CAP_DAYS), as_of)
    latest_dates = {tid: max(vals) for tid, vals in recent.items() if vals}
    views = identity.build_views({cid: ms for cid, ms in groups.items() if ms}, recent, latest_dates)

    def anchored(cid: int) -> bool:
        v = views.get(cid)
        return v is None or v.home or not tu.has_screened_home(v.country, config.Screener.SCREENER_EXCHANGES)

    kept: list[tuple[int, str, float]] = []
    index: dict[tuple[str, str], list[int]] = {}
    def order(r: tuple[int, str, float]):
        v = views.get(r[0])
        return (0 if anchored(r[0]) else 1, v.tier if v else 4, -r[2], r[0])

    for row in sorted(rows, key=order):
        cid = row[0]
        v = views.get(cid)
        if v is None:
            kept.append(row)
            continue
        keys = identity.blocking_keys(v) | {('isin', i) for i in v.isins}
        candidates = {k for key in keys for k in index.get(key, [])}
        hit = next(((k, ev) for k in sorted(candidates) if (ev := identity.duplicate_evidence(views[k], v, anchored(cid)))), None)
        if hit:
            k, ev = hit
            msg = f"{v.name} ({v.country}, {row[1]}, ${row[2] / 1e9:,.1f}B) — duplicate of {views[k].name} ({ev})"
            log.record_notice(f"Company duplicate guard: {msg}")
            if stats is not None:
                stats.duplicate_companies.append(msg)
            continue
        kept.append(row)
        for key in keys:
            index.setdefault(key, []).append(cid)
    return kept


def run(screen_date: date | None = None, require_value: bool = True) -> CompanyBuildStats:
    """
    Builds the screened companies (one row per company) from the stored screen (the latest on or before today
    by default) and stores it in screener_company. Must follow the master sync, which links the
    listings the screener registered to their companies:
      0. the home-market lines the screener left unregistered, attached if their ticker is valid
         again (_attach_home_lines);
      1. the home-market lines with a recent market cap as of the screen date (_listing_caps);
      2. the foreign lines that duplicate no company already in (_screen_foreign_lines),
         registered and valued here (screener.register_listings, valuation.store_values);
      3. one row per company, at its company market cap and region (_one_row_per_company);
      4. the duplicate guard across all companies (drop_duplicate_companies).
    No market-cap floor is applied here: each benchmark applies its own cutoff (its market's
    breakpoint at its market_coverage — benchmark_generator.select_holdings).

    Raises — so the cron stops before the generators — when there's no stored screen or no
    company comes out (the stored companies are then left unchanged).
    """
    batch_run_id = batch_run.insert(batch_run.BatchRun(process='company_builder', activation='auto'))
    log.record_status(f"Starting Company Builder batch job ID {batch_run_id}")
    try:
        screen_date = screen_date or screener_listing.fetch_latest_date(up_to=date.today())
        if screen_date is None:
            raise Exception("No stored screen — run the screener first.")
        listings = screener_listing.fetch_for_date(screen_date)
        stats = CompanyBuildStats(screen_date=screen_date)
        home = [l for l in listings if l.line_type == LINE_HOME]
        foreign = [l for l in listings if l.line_type == LINE_FOREIGN]
        stats.home_lines = len(home)

        _attach_home_lines(home, screen_date, stats)
        caps = _listing_caps(home, screen_date, require_value, stats)
        extra = _screen_foreign_lines(foreign, set(caps), stats, {l.ticker_id for l in home if l.ticker_id})
        if extra:
            screener.register_listings(extra)
            valuation.store_values(valuation.targets_for_listings(extra), screen_date)
            caps.update(_listing_caps(extra, screen_date, require_value, stats))
        log.record_status(
            f"Screen {screen_date}: {len(caps)} listings with a value ({len(stats.no_value)} without); foreign lines: "
            f"{len(stats.foreign_duplicates)} duplicates of companies already in, "
            f"{len(stats.foreign_currency)} quoted in another currency, {len(stats.foreign_admitted)} admitted."
        )

        rows = _one_row_per_company(caps)
        kept = drop_duplicate_companies(rows, stats, screen_date)
        if len(kept) < len(rows):
            log.record_status(f"Dropped {len(rows) - len(kept)} duplicate companies (see notices).")
        if not kept:
            raise Exception(f"No companies to store — no market caps could be validated for {screen_date}. Stored companies left unchanged.")

        screener_company.replace_for_date(screen_date, [
            ScreenerCompany(screen_date=screen_date, ticker_id=cid, region=region, market_cap=cap)
            for cid, region, cap in kept
        ])
        stats.us_companies = sum(1 for _cid, region, _cap in kept if region == company.US)
        stats.intl_companies = len(kept) - stats.us_companies
        log.record_status(f"Companies {screen_date}: {stats.us_companies} US, {stats.intl_companies} International.")

        batch_run.update_completed_at(batch_run_id)
        log.record_status("Company Builder completed.\n")
        return stats

    except Exception as e:
        log.record_error(f"Error in company_builder: {e}")
        raise
