"""
Read-only report of the holdings download's price check on name matches (modules/ticker/line_price.py,
modules/cron/etf_downloader.py): over each active or pending ETF's latest holdings,

  - the stored name-only resolutions (lines with no symbol and no ISIN that carry a ticker): how
    many the check rejects - the next download resolves them again - and, for each rejected one,
    the company our own listings now give by name with the check (index_funds.matched_by_name)
    and the first FMP name-search candidate whose profile passes it (FMP calls, nothing stored);
  - a control: the lines resolved by symbol or ISIN (their ticker is right by identifier), checked
    the same way - any rejected there is the check's own error (a quote unit, an ADR ratio, a stale
    price), not a wrong match.

Database: SELECTs only. FMP: FX rates, and name searches / profiles for the rejected lines.
Writes .output/name_price_check.csv.

Usage:
    python scripts/debug_name_price_check.py --dev
    python scripts/debug_name_price_check.py --prod
"""
import atexit
import csv
import os
from collections import Counter
from modules import config
from modules.core.db import db_pool_instance
from modules.object.exit import cleanup
from modules.ticker import index_funds, line_price
from modules.ticker import util as tu
from modules.ticker.resolver import TickerResolver

atexit.register(cleanup)

OUTPUT = os.path.join('.output', 'name_price_check.csv')
FMP_LOOKUP = True   # look up the rejected lines' FMP name-search candidates (a few calls each)


def bucket(r: float | None) -> str:
    if r is None:
        return 'no price'
    for edge in (1.05, 1.15, 1.5, 2, 5):
        if r <= edge:
            return f"<= {edge}"
    return '> 5'


if __name__ == '__main__':
    with db_pool_instance.get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                WITH latest AS (SELECT provider_etf_id, MAX(holding_date) AS holding_date
                                FROM provider_etf_holding GROUP BY provider_etf_id)
                SELECT pe.ticker, h.ticker_id, h.symbol, h.name, h.isin, h.cusip, h.weight, h.shares, h.market_value
                FROM provider_etf_holding h
                JOIN latest l ON l.provider_etf_id = h.provider_etf_id AND l.holding_date = h.holding_date
                JOIN provider_etf pe ON pe.id = h.provider_etf_id
                WHERE pe.status IN ('active', 'pending') AND h.ticker_id IS NOT NULL;
            """)
            rows = cur.fetchall()

    listings = index_funds.our_listings()
    check = line_price.PriceCheck(listings)
    resolver = TickerResolver(TickerResolver.POPULATE_TICKER)
    tol = config.EtfDownloader.PRICE_TOLERANCE

    def label(tid: int | None) -> str:
        t = listings.by_id.get(tid) if tid is not None else None
        return f"{t.symbol}/{t.exchange} {t.name}" if t else ('' if tid is None else f"{tid} (not valid)")

    def fmp_pick(line: dict) -> str:
        """The FMP name-search candidates tried, as the download tries them: each rejected one
        (x), then the first the check passes - with its ISIN, to see which company it is."""
        tried = []
        for symbol in tu.name_search_candidates(tu.holding_line_name(line['name']))[:config.Resolver.NAME_CANDIDATES]:
            profile = resolver._fmp_profile(symbol)
            if profile is None:
                continue
            if check.profile_agrees(profile, line):
                return ' '.join(tried + [f"{symbol} {profile.get('companyName')} ({profile.get('price')} "
                                         f"{profile.get('currency')}, ISIN {profile.get('isin')})"])
            tried.append(f"x {symbol} ({profile.get('price')} {profile.get('currency')})")
        return ' '.join(tried)

    named, control = Counter(), Counter()
    control_rejected: list[tuple] = []
    out = []
    for etf, tid, symbol, name, isin, cusip, weight, shares, mv in rows:
        line = {'asset': symbol, 'name': name, 'isin': isin, 'securityCusip': cusip, 'sharesNumber': shares, 'marketValue': mv}
        price = line_price.implied_price(line)
        ratios = check.company_ratios(tid, price) if price else []
        ratio = min(r for r, _ in ratios) if ratios else None
        rejected = not check.company_agrees(tid, line)
        if symbol or isin:
            control[bucket(ratio)] += 1
            if rejected:
                control_rejected.append((etf, symbol, isin, name, price, ratio, label(tid)))
            continue
        named[bucket(ratio)] += 1
        invalid = tid not in listings.company_of
        out.append([etf, name, cusip, weight, round(price, 4) if price else None,
                    label(tid) + (f" [invalid: {(listings.by_id[tid].invalid or '')[:30]}]" if invalid and tid in listings.by_id else ''),
                    round(ratio, 3) if ratio else None, rejected,
                    label(index_funds.matched_by_name(line, listings, check.company_agrees)) if rejected or invalid else '',
                    fmp_pick(line) if (rejected or invalid) and FMP_LOOKUP else ''])

    os.makedirs('.output', exist_ok=True)
    with open(OUTPUT, 'w', newline='', encoding='utf-8') as f:
        w = csv.writer(f)
        w.writerow(['etf', 'name', 'cusip', 'weight', 'implied_price_usd', 'stored_ticker', 'price_ratio', 'rejected',
                    'own_name_match_now', 'fmp_candidate_passing'])
        w.writerows(sorted(out, key=lambda r: (not r[7], r[1] or '')))

    order = ['<= 1.05', '<= 1.15', '<= 1.5', '<= 2', '<= 5', '> 5', 'no price']
    total = sum(named.values())
    print(f"Price tolerance {tol}x. Stored name-only resolutions (no symbol, no ISIN): {total} line(s)")
    for b in order:
        print(f"  {b:9s} {named[b]:5d}")
    rejected = [r for r in out if r[7]]
    print(f"Rejected by the check: {len(rejected)} line(s), {len({r[1] for r in rejected})} distinct name(s)\n")
    for r in rejected:
        print(f"  {r[0]:6s} {r[1][:34]:34s} ${r[4]:<10} stored {r[5][:40]:40s} x{r[6]}"
              f"\n         own-name now: {r[8] or '-'} | FMP: {r[9] or '-'}")
    stale = [r for r in out if not r[7] and '[invalid' in r[5]]
    print(f"\nStored ticker no longer valid - the download drops the carry-over and resolves these again, "
          f"with the check: {len(stale)}")
    for r in stale:
        print(f"  {r[0]:6s} {r[1][:34]:34s} ${r[4]:<10} stored {r[5][:60]}"
              f"\n         own-name now: {r[8] or '-'} | FMP: {r[9] or '-'}")
    print(f"\nControl - lines resolved by symbol or ISIN: {sum(control.values())}")
    for b in order:
        print(f"  {b:9s} {control[b]:5d}")
    print(f"Control lines the check would reject: {len(control_rejected)}")
    for etf, symbol, isin, name, price, ratio, lab in sorted(control_rejected, key=lambda x: -x[5])[:40]:
        print(f"  {etf:6s} {(symbol or '-'):10.10s} {(name or '-')[:30]:30s} ${price:<10.4f} x{(ratio or 0):<8.2f} {lab[:50]}")
    print(f"\nAll name-only lines in {OUTPUT}")
