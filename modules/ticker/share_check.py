"""
The screened companies' live quote against their stored history (screener_share_check).

FMP's live quote and its daily market-cap history each carry their own share count; the history
is what we store and validate day by day, so a wrong count in it passes every check while it
stays steady. Where the two are far apart (config.ShareCheck.UNCONFIRMED_FACTOR, 1.5x) one of them
is badly wrong and nothing in FMP says which: Anthropic, Dec 2026, quote 13.8B shares, history
7.7B, newly listed, no financials yet.

run() compares, for every master listing among the home lines of a stored screen, the screen's
quote cap with the stored cap of that date (both in US dollars), and lets a source independent of
both decide each such gap:
  1. the SEC cover page (share_counts.current_count, a US filer's US-dollar listing): agreeing
     with the history settles it; agreeing with the quote makes the quote's count the listing's
     verified count, and the history is rewritten to it;
  2. else FMP's quarterly financials (weighted shares), the same way.
A gap neither settles is unconfirmed: best ideas leave the company out (best_ideas_generator,
the 'unconfirmed' note) until a later check finds the gap closed or decided, and the emails list
it. Nothing is chosen by hand.

On the generation day after the free-float step (its fixes land first), before the company
builder; by hand: scripts/current_share_check.py.
"""
import log
from dataclasses import dataclass, field
from datetime import date, timedelta
from modules import config
from modules.core import api_stocks
from modules.core.db import db_pool_instance
from modules.object import screener_listing, screener_share_check, ticker
from modules.object.screener_share_check import ScreenerShareCheck, SEC, FINANCIALS
from modules.sec import share_counts
from modules.ticker import master, pricing
from modules.ticker import util as tu
from modules.ticker.resolver import TickerResolver


@dataclass
class ShareCheckStats:
    screen_date: date | None = None
    checked: int = 0                                        # master home lines with a quote and a stored value
    no_rate: int = 0                                        # ... left out: no exchange rate
    decided: list[str] = field(default_factory=list)       # gaps a source settled
    verified: list[str] = field(default_factory=list)      # ... on the quote's side: history rewritten
    unconfirmed: list[str] = field(default_factory=list)   # gaps nothing settled: out of best ideas


def _rows(screen_date: date) -> list[tuple]:
    """(ticker_id, quote cap, quote price, stored cap USD, stored price) of the screen's master home lines."""
    with db_pool_instance.get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT t.id, sl.market_cap, sl.price, v.market_cap, v.stock_price "
            "FROM screener_listing sl JOIN ticker t ON t.id = sl.ticker_id "
            "JOIN ticker_value v ON v.ticker_id = t.id AND v.value_date = sl.screen_date "
            "WHERE sl.screen_date = %s AND sl.line_type = 'home' AND t.master_ticker_id IS NULL "
            "AND t.invalid IS NULL AND sl.market_cap > 0 AND sl.price > 0 "
            "AND v.market_cap > 0 AND v.stock_price > 0;",
            (screen_date,))
        return cur.fetchall()


def _usd_rate(currency: str | None, on: date) -> float | None:
    if not currency or currency == 'USD':
        return 1.0
    rates = pricing.fetch_historic_usd_rates(currency, on - timedelta(days=config.Pricing.FX_RATE_LOOKBACK_DAYS), on)
    return pricing.closest_value_for_date(rates, on) if isinstance(rates, dict) and rates else None


def label(t: ticker.Ticker) -> str:
    return f"{t.symbol}:{t.exchange} {t.name}"


def summary(stats: ShareCheckStats) -> str:
    """The check's report: a title, then one short bullet per fact."""
    lines = [f"Share counts: quote against history ({stats.screen_date}, gaps of {config.ShareCheck.UNCONFIRMED_FACTOR}x or more)",
             f"- {stats.checked} companies checked" + (f", {stats.no_rate} without an exchange rate" if stats.no_rate else "")]
    if stats.unconfirmed:
        lines.append(f"- {len(stats.unconfirmed)} UNCONFIRMED - left out of best ideas until settled:")
        lines += [f"  - {u}" for u in stats.unconfirmed]
    lines.append(f"- {len(stats.decided)} settled by the SEC or FMP's financials" + (":" if stats.decided else ""))
    lines += [f"  - {d}" for d in stats.decided]
    if stats.verified:
        lines.append(f"- {len(stats.verified)} on the quote's side, history rewritten:")
        lines += [f"  - {v}" for v in stats.verified]
    return "\n".join(lines)


def run(screen_date: date | None = None) -> ShareCheckStats:
    """Checks the latest stored screen on or before screen_date (default: today) and stores its gaps."""
    screen_date = screener_listing.fetch_latest_date(screen_date or date.today())
    stats = ShareCheckStats(screen_date=screen_date)
    if screen_date is None:
        return stats
    rows = _rows(screen_date)
    by_id = {t.id: t for t in ticker.fetch_by_ids([r[0] for r in rows])}
    resolver = TickerResolver(TickerResolver.POPULATE_TICKER)
    items: list[ScreenerShareCheck] = []
    rewritten = False
    for tid, q_cap, q_price, s_cap, s_price in rows:
        t = by_id[tid]
        currency = tu.listing_currency(t.exchange, t.currency)
        rate = _usd_rate(tu.normalize_currency(currency), screen_date)
        if not rate:
            stats.no_rate += 1
            continue
        stats.checked += 1
        quote_cap = q_cap * rate
        if max(quote_cap, s_cap) / min(quote_cap, s_cap) < config.ShareCheck.UNCONFIRMED_FACTOR:
            continue
        unit = tu.minor_unit_factor(currency)
        quote_shares = q_cap / q_price                  # FMP's unit (the profile's: 1/100 for a pence line), as verified_shares
        quote_real = quote_shares * unit
        stored_real = s_cap / (s_price / unit * rate)
        gap = f"quote ${quote_cap / 1e9:,.1f}B ({quote_real / 1e9:,.2f}B shares), history ${s_cap / 1e9:,.1f}B ({stored_real / 1e9:,.2f}B shares)"

        decided_by, verified, why = None, None, None
        sources = []
        sec = share_counts.current_count(t, screen_date)
        if sec is not None:
            sources.append((SEC, f"SEC {sec.shares / 1e9:,.2f}B ({sec.form_type} {sec.filing_date})", sec.shares))
        if sec is None or not share_counts.is_comparable(sec.shares, [stored_real, quote_real]):
            # No SEC count, or one counting other shares (ordinary shares behind traded receipts):
            # the financials decide.
            financial = api_stocks.get_quarterly_weighted_shares(resolver.get_full_symbol(t))
            if financial:
                sources.append((FINANCIALS, f"FMP financials {financial / 1e9:,.2f}B", financial))
        for kind, text, count in sources:
            if share_counts.agrees(count, stored_real, config.ShareCheck.TOLERANCE):
                decided_by, why = kind, f"{text} agrees with the history"
            elif share_counts.agrees(count, quote_real, config.ShareCheck.TOLERANCE):
                decided_by, verified, why = kind, quote_shares, f"{text} agrees with the quote"
            if decided_by:
                break
        source = sources[-1] if sources else None

        items.append(ScreenerShareCheck(screen_date=screen_date, ticker_id=tid, quote_cap=quote_cap, stored_cap=s_cap,
                                        decided_by=decided_by, verified_shares=verified))
        if decided_by is None:
            stats.unconfirmed.append(f"{label(t)} - {gap}" + (f"; {source[1]} agrees with neither" if source else "; no SEC count or financials"))
        elif verified is None:
            stats.decided.append(f"{label(t)} - {gap}; {why}")
        else:
            ticker.update_verified_shares(t.id, verified)
            result = pricing.resync_value_history(t.id, resolver.get_full_symbol(t), currency, verified_shares=verified)
            stats.verified.append(f"{label(t)} - {gap}; {why}; history rewritten ({result})")
            log.record_notice(f"Share check: {label(t)} verified at {verified:,.0f} shares ({why}), value history rewritten ({result}).")
            rewritten = True
    screener_share_check.replace_for_date(screen_date, items)
    if rewritten:
        master.refresh_company_data()
    log.record_status(summary(stats))
    return stats


def unconfirmed_companies(as_of: date) -> set[int]:
    """The companies (current master ids) the latest check on or before as_of left unconfirmed."""
    return set(screener_share_check.fetch_unconfirmed(as_of, config.ShareCheck.MAX_AGE_DAYS))
