import log
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from modules import config
from modules.core import api_stocks
from modules.object import ticker, ticker_value
from modules.object.ticker import Ticker
from modules.sec import share_counts
from modules.ticker import company, pricing
from modules.ticker import util as tu
from modules.ticker.resolver import TickerResolver, profile_invalid_reason, NOT_TRADING

UPDATED, INVALID, STILL_INVALID = 'updated', 'invalid', 'still_invalid'
# Invalid states that can end, so their tickers are re-checked with the stale ones: a listing
# registered before its first trade (Anthropic's NASDAQ line, the day before its IPO on 19 Nov
# 2026 - never re-checked, its Canadian receipt stood in for it in the benchmark) or suspended.
RECHECK_REASONS = (NOT_TRADING,)


def refresh_ticker_profiles(include_invalid: bool = False, recheck_reasons: list[str] | None = None) -> tuple[int, int, int]:
    """
    Refreshes full ticker profile data (isin/cusip/cik/name/industry/sector/country/currency/
    is_actively_trading) from FMP for every ticker whose profile hasn't been checked within
    the last week (ticker.fetch_stale_tickers) — the single shared implementation used by
    scripts/data_fill_ticker_profile.py, scripts/sim_prep_data.py, and the live cron's daily run
    step, so all three go over the exact same ticker list rather than each having their own
    narrower variant (e.g. the old cik-only backfill).

    A ticker is flagged invalid if its profile turns out to be crypto, a fund/ETF, or no
    longer actively trading (resolver.profile_invalid_reason — the resolver's rule at
    registration). A ticker whose profile lookup itself returns an invalid/error response is also
    marked invalid (rather than merely logged and retried forever), since fetch_stale_tickers()
    already excludes already-invalid tickers by default — pass include_invalid=True to retry
    them too (a ticker that checks out fine on retry has its invalid flag cleared); one marked
    not trading (RECHECK_REASONS) is always retried, and counted only if newly invalid. With
    recheck_reasons only the tickers marked invalid for one of those reasons are checked, however
    recently (after a rule change: the old name rule's 'Fund or ETF' — include_invalid would also
    clear the price-mismatch flags without repairing those histories).

    config.Refresh.WORKERS tickers at a time: each one's profile call, share-count checks and database writes are
    round trips, so one at a time runs far below FMP's rate limit (a full refresh of ~7,000
    tickers took about 3.5 hours).

    Returns (total_checked, updated, marked_invalid).
    """
    resolver = TickerResolver(TickerResolver.POPULATE_TICKER)
    if recheck_reasons:
        tickers = ticker.fetch_invalid_for(recheck_reasons)
    else:
        tickers = ticker.fetch_stale_tickers(include_invalid=include_invalid, recheck_reasons=RECHECK_REASONS)

    today = date.today()
    stored_values = ticker_value.fetch_price_and_cap_series_between([t.id for t in tickers], config.Pricing.VALUE_HISTORY_START, today)
    # Full symbols first, in this thread: the resolver loads FMP's exchange list on first use.
    targets = [(t, resolver.get_full_symbol(t)) for t in tickers]

    with ThreadPoolExecutor(max_workers=config.Refresh.WORKERS) as executor:
        results = list(executor.map(lambda target: _refresh_one(*target, stored_values.get(target[0].id), today), targets))

    updated = sum(1 for outcome, _ in results if outcome == UPDATED)
    marked_invalid = sum(1 for outcome, _ in results if outcome == INVALID)
    resynced = sum(1 for _, rewritten in results if rewritten)
    log.record_status(
        f"Ticker profile refresh: {updated} updated, {marked_invalid} marked invalid, "
        f"{resynced} value histories rewritten (currency change or far off the profile), out of {len(tickers)} checked."
    )
    return len(tickers), updated, marked_invalid


def _refresh_one(t: Ticker, full_symbol: str, stored: tuple[dict[date, float], dict[date, float]] | None,
                 today: date) -> tuple[str, bool]:
    """Refreshes one ticker's profile (see refresh_ticker_profiles): (UPDATED or INVALID, whether
    its value history was rewritten)."""
    profile = api_stocks.get_stock_profile(full_symbol)
    if not isinstance(profile, dict):
        log.record_notice(f"Ticker profile refresh: no profile for '{full_symbol}': {profile}")
        ticker.update_invalid(t.id, "Profile lookup failed")
        return INVALID, False

    name = profile.get('companyName')
    is_active = profile.get('isActivelyTrading')
    invalid_reason = profile_invalid_reason(profile, full_symbol)

    updated_ticker = Ticker(
        id=t.id,
        symbol=t.symbol,
        isin=profile.get('isin') or t.isin,
        cusip=profile.get('cusip') or t.cusip,
        # A profile that identifies the security (an ISIN) but carries no CIK means it has none:
        # a stored CIK is FMP's old data (Mahindra's LSE GDR kept Macy's, which grouped Macy's
        # under Mahindra). Kept only when FMP's answer is too thin to tell.
        cik=profile.get('cik') or (None if profile.get('isin') else t.cik),
        name=name or t.name,
        exchange=t.exchange,
        industry=profile.get('industry') or t.industry,
        sector=profile.get('sector') or t.sector,
        country=profile.get('country') or t.country,
        currency=profile.get('currency') or t.currency,
        source=t.source,
        type_from=t.type_from,
        is_actively_trading=bool(is_active) if is_active is not None else None,
        average_turnover=tu.profile_turnover(profile),
    )
    ticker.update(updated_ticker)  # stamps updated_at

    ticker.update_invalid(t.id, invalid_reason)  # clears it if the retry now checks out fine
    if invalid_reason:
        return (STILL_INVALID if t.invalid == invalid_reason else INVALID), False
    if t.invalid:
        log.record_notice(f"Ticker profile refresh: {full_symbol} valid again (was: {t.invalid})")

    # Values are converted to USD from the listing's currency (util.listing_currency):
    # when that changes, the stored history was converted from the old one.
    new_currency = tu.listing_currency(t.exchange, updated_ticker.currency)
    if new_currency != tu.listing_currency(t.exchange, t.currency):
        result = pricing.resync_value_history(t.id, full_symbol, new_currency, verified_shares=t.verified_shares)
        log.record_notice(
            f"Ticker profile refresh: {full_symbol} currency {t.currency} -> {updated_ticker.currency}, "
            f"value history rewritten ({result})."
        )
        return UPDATED, True
    if (reason := stored_cap_off_profile(stored, profile, new_currency, today)):
        # A history FMP carries on a wrong share count throughout shows no jump for the
        # glitch filter to catch (Uniper's new XETRA line at 8.7B shares against 416M);
        # the profile fetched here anyway is the reference to rewrite it against.
        result = pricing.resync_value_history(
            t.id, full_symbol, new_currency, reference_shares=profile['marketCap'] / profile['price'],
            verified_shares=t.verified_shares)
        log.record_notice(f"Ticker profile refresh: {full_symbol} {reason}, value history rewritten ({result}).")
        return UPDATED, True
    verified, why = verify_share_count(t, full_symbol, profile, stored, new_currency, today)
    if why:
        ticker.update_verified_shares(t.id, verified)
        result = pricing.resync_value_history(t.id, full_symbol, new_currency, verified_shares=verified)
        log.record_notice(f"Ticker profile refresh: {full_symbol} {why}, value history rewritten ({result}).")
        return UPDATED, True
    return UPDATED, False


def _latest_usd_rate(currency: str | None, today: date) -> float | None:
    if not currency or currency == 'USD':
        return 1.0
    rates = pricing.fetch_historic_usd_rates(currency, today - timedelta(days=config.Pricing.FX_RATE_LOOKBACK_DAYS), today)
    return rates[max(rates)] if isinstance(rates, dict) and rates else None


def stored_shares_off_profile(
    stored: tuple[dict[date, float], dict[date, float]] | None, profile: dict, currency: str | None, today: date,
) -> bool:
    """Whether the latest config.Refresh.SHARES_CHECK_POINTS stored market caps (USD; `stored` = ({date: cap},
    {date: price})) all imply a share count between SHARE_COUNT_TOLERANCE- and
    REFERENCE_FACTOR-fold off the profile's, on the same side — FMP's history carried on another
    count than its quote throughout (Rocket Companies: 3.79B against 2.82B), too close for the
    glitch filter; stored_cap_off_profile handles REFERENCE_FACTOR and beyond."""
    cap, price = profile.get('marketCap'), profile.get('price')
    if not stored or not cap or not price or cap <= 0 or price <= 0:
        return False
    rate = _latest_usd_rate(currency, today)
    if not rate:
        return False
    shares = cap / price
    caps, prices = stored
    recent = sorted(d for d, v in caps.items() if v and v > 0 and prices.get(d))[-config.Refresh.SHARES_CHECK_POINTS:]
    if len(recent) < config.Refresh.SHARES_CHECK_POINTS:
        return False
    ratios = [caps[d] / (prices[d] * rate) / shares for d in recent]
    return (all(config.Pricing.SHARE_COUNT_TOLERANCE <= r < config.Pricing.REFERENCE_FACTOR for r in ratios)
            or all(config.Pricing.SHARE_COUNT_TOLERANCE <= 1 / r < config.Pricing.REFERENCE_FACTOR for r in ratios))


def _history_share_count(t: Ticker, full_symbol: str, currency: str | None, rate: float, today: date) -> float | None:
    """The share count FMP's own market-cap history implies over its last config.Refresh.HISTORY_COUNT_DAYS
    (median of cap / price) — not our stored history, which a verified count has rewritten."""
    if t.verified_shares is None:
        return None   # nothing rewritten: the stored history is FMP's (the caller uses it)
    history = pricing.fetch_price_and_market_cap_history(
        full_symbol, today - timedelta(days=config.Refresh.HISTORY_COUNT_DAYS), today, currency, log_outliers=False)
    if isinstance(history, str):
        return None
    counts = sorted(cap / (price * rate) for price, cap in history.values() if price and cap and price > 0 and cap > 0)
    return counts[len(counts) // 2] if counts else None


def index_backs_quote(
    t: Ticker, full_symbol: str, profile: dict, stored: tuple[dict[date, float], dict[date, float]] | None,
    currency: str | None, today: date,
) -> bool:
    """Whether the index funds refute FMP's history in favour of the quote's (higher) share count.

    An index can't hold more of a company than the whole company (free_float's cap check), so the
    index funds' float shares — ticker.float_factor (their float cap over our company cap,
    modules/ticker/free_float.py) times our latest stored share count — at config.Refresh.INDEX_OVER_HISTORY x
    FMP's history count or more mean the history is on too few shares; they back the quote when
    they also fit within its count (config.Refresh.INDEX_TOLERANCE). Omnicom and Devon Energy after their mergers:
    history and financials on the old count, the quote and the index on the new one. The history
    count is read from FMP (_history_share_count) once a verified count has rewritten our stored
    history, so the answer doesn't flip with that rewrite.

    Holding float, not the whole company, the index can refute a count as too low but never as too
    high. Comparing its float cap with the quote's cap x FMP's free float, as this used to, proved
    nothing: FMP's free float is its float shares over the same quote count, so the
    count cancels out, and Tesla's quote at 3.95B shares (its financials and history: 3.24B) was
    verified on it and invalidated against FMP's correct history. Only for a company's own row (a
    master or standalone ticker), the cap the factor was measured against."""
    if t.master_ticker_id is not None or not t.float_factor or not stored or not stored[0]:
        return False
    cap, price, rate = profile.get('marketCap'), profile.get('price'), _latest_usd_rate(currency, today)
    if not cap or not price or cap <= 0 or price <= 0 or not rate:
        return False
    caps, prices = stored
    dated = [d for d in sorted(caps) if caps[d] and caps[d] > 0 and prices.get(d)]
    if not dated:
        return False
    stored_count = caps[dated[-1]] / (prices[dated[-1]] * rate)
    index_float_shares = t.float_factor * stored_count
    quote_count = cap / price
    history_count = _history_share_count(t, full_symbol, currency, rate, today) or stored_count
    return (index_float_shares >= config.Refresh.INDEX_OVER_HISTORY * history_count
            and index_float_shares <= quote_count * (1 + config.Refresh.INDEX_TOLERANCE))


def verify_share_count(
    t: Ticker, full_symbol: str, profile: dict, stored: tuple[dict[date, float], dict[date, float]] | None,
    currency: str | None, today: date,
) -> tuple[float | None, str | None]:
    """(the ticker's verified_shares after this check, what changed — None when nothing did).

    When the stored history is off the profile's share count (stored_shares_off_profile), or the
    ticker already has a verified count, a second source breaks the tie: for a US filer's
    US-dollar listing its latest 10-Q / 10-K cover page alone (share_counts.current_count, within
    config.SecShares.TOLERANCE; a verified count it backs is kept when the quote moves off it);
    else FMP's quarterly financials (their weighted share count within
    config.Refresh.FINANCIALS_TOLERANCE of the profile's), else the index funds
    (index_backs_quote). Either makes the profile's count verified — two sources
    against FMP's history, which pricing.clean_market_caps then repairs on every fetch. The profile
    isn't trusted alone: it can be the wrong side (SABESP), and then the financials and the index
    agree with the history instead. A verified count follows the profile while a second source
    agrees, and is cleared when neither does. A line quoted in pence has a profile
    count 1/100 of the real one (FMP's unit), which is allowed for. Preferred / note / unit /
    depositary lines are left out: their quote and financials are the parent company's (Duke
    Energy's units DUKU), and they never set a company's cap."""
    if company.is_secondary_line(t):
        return None, ("verified share count cleared (not an ordinary-share line)" if t.verified_shares is not None else None)
    cap, price = profile.get('marketCap'), profile.get('price')
    if not cap or not price or cap <= 0 or price <= 0:
        return t.verified_shares, None
    shares = cap / price
    if t.verified_shares is None and not stored_shares_off_profile(stored, profile, currency, today):
        return None, None
    sec = share_counts.current_count(t, today)
    if sec is not None and not share_counts.is_comparable(sec.shares, [shares, t.verified_shares]):
        sec = None      # counts other shares (ordinary shares behind traded receipts): the other sources decide
    if sec is not None:
        # A US filer's US-dollar listing: its latest 10-Q / 10-K cover page decides alone.
        if share_counts.agrees(shares, sec.shares):
            witness = 'SEC filing'
        elif t.verified_shares and share_counts.agrees(t.verified_shares, sec.shares):
            return t.verified_shares, None      # the SEC backs the verified count, not the quote (share_counts.apply)
        else:
            witness = None
    elif ((financial := api_stocks.get_quarterly_weighted_shares(full_symbol))
          and abs(financial / (shares * tu.minor_unit_factor(profile.get('currency'))) - 1) <= config.Refresh.FINANCIALS_TOLERANCE):
        witness = 'financials'
    elif index_backs_quote(t, full_symbol, profile, stored, currency, today):
        witness = 'index funds'
    else:
        witness = None
    if witness:
        if t.verified_shares and abs(shares / t.verified_shares - 1) < config.Refresh.SAME_SHARES_TOLERANCE:
            return t.verified_shares, None
        verb = 'set' if t.verified_shares is None else f'updated from {t.verified_shares:,.0f}'
        return shares, f"verified share count {verb} to {shares:,.0f} (quote and {witness} agree against FMP's history)"
    if t.verified_shares is not None:
        return None, "verified share count cleared (no second source - SEC, financials, index funds - agrees with the quote)"
    return None, None


def stored_cap_off_profile(
    stored: tuple[dict[date, float], dict[date, float]] | None, profile: dict, currency: str | None, today: date,
) -> str | None:
    """Why some stored market caps (USD; `stored` = ({date: cap}, {date: price})) are
    config.Pricing.REFERENCE_FACTOR-fold off what the profile's share count (market cap / price) gives at
    that date's stored price — converted at the latest FX rate, close enough for a 3-fold test —
    or None when none are, or data is missing. Catches a history on a wrong share count
    throughout (no jump for the glitch filter) and DuPont-like steps just under its threshold."""
    cap, price = profile.get('marketCap'), profile.get('price')
    if not stored or not cap or not price or cap <= 0 or price <= 0:
        return None
    rate = 1.0
    if currency and currency != 'USD':
        rates = pricing.fetch_historic_usd_rates(currency, today - timedelta(days=config.Pricing.FX_RATE_LOOKBACK_DAYS), today)
        if isinstance(rates, str) or not rates:
            return None
        rate = rates[max(rates)]
    shares = cap / price
    caps, prices = stored
    off = sorted(d for d, v in caps.items()
                 if v and v > 0 and prices.get(d) and max(v, prices[d] * shares * rate) / min(v, prices[d] * shares * rate) >= config.Pricing.REFERENCE_FACTOR)
    if not off:
        return None
    return f"{len(off)} stored cap(s) {off[0]} .. {off[-1]} 2.5x+ off the profile's share count"
