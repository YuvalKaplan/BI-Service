"""
Read-only report of the provider ETF holding lines left unresolved - the "stock line(s)
unresolved" and "private holding(s) - unlisted" of the cron email (modules/cron/etf_downloader.py):
in each active or pending ETF's latest holdings, the lines with no ticker, a positive weight, that
etf_profile.is_stock_line takes for a stock (not a fund FMP knows, cash, a currency, a derivative,
a note...), each marked unlisted where etf_downloader.unlisted takes it for a private holding.

Lines are grouped across ETFs (FMP's symbol / name / ISIN / CUSIP), heaviest first, each with the
tickers of ours it points at by FMP symbol, ISIN or CUSIP, valid or not, and why an invalid one
is - a stock we have but marked invalid shows up here - and the company of ours its name alone
matches (index_funds.matched_by_name: the next download takes it). The email shows only the ETFs
with the most weight; this is the full list behind it.

Writes .output/unresolved_lines.csv.

Usage:
    python scripts/debug_unresolved_lines.py --dev
    python scripts/debug_unresolved_lines.py --prod
"""
import atexit
import csv
import os
from collections import defaultdict
from modules.core.db import db_pool_instance
from modules.cron import etf_downloader
from modules.object import ticker
from modules.object.exit import cleanup
from modules.sec import etf_profile
from modules.ticker import index_funds
from modules.ticker.resolver import TickerResolver

atexit.register(cleanup)

OUTPUT = os.path.join('.output', 'unresolved_lines.csv')
TOP = 40   # lines printed (all go to the CSV)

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
                WHERE pe.status IN ('active', 'pending');
            """)
            rows = cur.fetchall()

    listings = index_funds.our_listings()
    resolver = TickerResolver(TickerResolver.POPULATE_TICKER)
    ours: dict[str, list] = defaultdict(list)   # FMP full symbol / ISIN / CUSIP -> our tickers, valid or not
    for t in ticker.fetch_all():
        for key in {resolver.get_full_symbol(t), t.isin, t.cusip}:
            if key:
                ours[key].append(t)

    by_etf: dict[str, list] = defaultdict(list)
    for etf, tid, symbol, name, isin, cusip, weight, shares, market_value in rows:
        by_etf[etf].append((tid, {'asset': symbol, 'name': name, 'isin': isin, 'securityCusip': cusip,
                                  'weightPercentage': (weight or 0) * 100}, shares, market_value))

    groups = defaultdict(list)
    per_etf: dict[str, float] = defaultdict(float)
    per_etf_unlisted: dict[str, float] = defaultdict(float)
    for etf, lines in by_etf.items():
        outcomes = []
        for tid, line, *_ in lines:
            if tid is not None:
                outcomes.append(etf_downloader.MATCHED)
            elif line['weightPercentage'] > 0 and etf_profile.is_stock_line(line, None, listings):
                outcomes.append(etf_downloader.UNRESOLVED)
            else:
                outcomes.append(etf_downloader.NOT_STOCK)
        private = etf_downloader.unlisted([line for _, line, *_ in lines], outcomes, listings)
        for i, ((_, line, shares, market_value), outcome) in enumerate(zip(lines, outcomes)):
            if outcome != etf_downloader.UNRESOLVED:
                continue
            kind = etf_downloader.UNLISTED if i in private else etf_downloader.UNRESOLVED
            weight = line['weightPercentage'] / 100
            groups[(line['asset'], line['name'], line['isin'], line['securityCusip'], kind)].append(
                (etf, weight, shares, market_value, line))
            (per_etf_unlisted if i in private else per_etf)[etf] += weight

    ordered = sorted(groups.items(), key=lambda kv: -sum(x[1] for x in kv[1]))
    os.makedirs('.output', exist_ok=True)
    with open(OUTPUT, 'w', newline='', encoding='utf-8') as f:
        w = csv.writer(f)
        w.writerow(['kind', 'symbol', 'name', 'isin', 'cusip', 'etfs', 'total_weight', 'implied_price', 'our_tickers',
                    'name_match', 'etf_list'])
        for (symbol, name, isin, cusip, kind), lines in ordered:
            matches = {t.id: t for k in (symbol, isin, cusip) if k for t in ours.get(k, [])}
            price = next((mv / sh for _, _, sh, mv, _ in lines if sh and mv), None)
            by_name = index_funds.matched_by_name(lines[0][4], listings)
            named = listings.by_id.get(by_name) if by_name is not None else None
            w.writerow([
                kind, symbol, name, isin, cusip, len(lines), round(sum(x[1] for x in lines), 6),
                round(price, 4) if price else None,
                ' '.join(f"{t.symbol}/{t.exchange}" + (f" [{t.invalid[:40]}]" if t.invalid else '') for t in matches.values()),
                f"{named.symbol}/{named.exchange} {named.name}" if named else '',
                ' '.join(f"{e}({wt:.2%})" for e, wt, *_ in sorted(lines, key=lambda x: -x[1])),
            ])

    unresolved = {k: v for k, v in groups.items() if k[4] == etf_downloader.UNRESOLVED}
    print(f"{sum(len(v) for v in unresolved.values())} unresolved stock line(s), {len(unresolved)} distinct, "
          f"in {len(per_etf)} ETF(s); {sum(len(v) for k, v in groups.items() if k[4] == etf_downloader.UNLISTED)} "
          f"private holding line(s) (unlisted) in {len(per_etf_unlisted)} ETF(s)\n")
    print("Most unresolved weight by ETF:")
    for etf, wt in sorted(per_etf.items(), key=lambda kv: -kv[1])[:15]:
        print(f"  {etf:8s} {wt:.1%}")
    print("\nMost private holdings' weight (unlisted) by ETF:")
    for etf, wt in sorted(per_etf_unlisted.items(), key=lambda kv: -kv[1])[:10]:
        print(f"  {etf:8s} {wt:.1%}")
    print(f"\nHeaviest lines (all {len(groups)} in {OUTPUT}):")
    for (symbol, name, isin, cusip, kind), lines in ordered[:TOP]:
        print(f"  {kind[:10]:10s} {(symbol or '-'):14.14s} {(name or '-'):42.42s} {(isin or cusip or '-'):13s} "
              f"{len(lines):2d} ETF(s) {sum(x[1] for x in lines):6.2%}")
