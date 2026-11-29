"""
The price check of a name match - does a fund holding line's price agree with a company's?

A holding line with no symbol and no ISIN is matched by its name (modules/cron/etf_downloader.py),
and names alone can't tell apart companies of the same name: JIG's "TAIWAN SEMICONDUCTOR" line
(marketValue / sharesNumber ~$342, TSMC's ADR) is also, by name, Taiwan Semiconductor Co., Ltd.
on TPEx (5425.TWO, ~$3). The line's implied price in USD (marketValue / sharesNumber) is compared
with each valid listing of the company: its latest stored price (ticker_value.stock_price, the
listing's quote currency) x the latest FX rate to USD, within config.EtfDownloader.PRICE_TOLERANCE.

  - Quote units: a GBP / ZAR / ILS listing may be quoted in pence / cents / agorot, not always as
    ticker.currency says, so its price is taken in the unit (util.QUOTE_UNITS) closest to the
    line's, as in free_float._value_holdings. Any other currency is taken as quoted: with every
    unit allowed, 5425.TWO's TWD 105.5 passed TSMC's ADR as "cents".
  - Depositary receipts: an ADR's price is its ratio x the share's (Ecopetrol's EC = 20 shares,
    BDO's BDOUY = 10, DSM-Firmenich's ADR = 1/10), and the ratio is nowhere in our data. So a line
    named as a receipt (company.is_depositary_line), or a listing away from its company's home market
    (util.market_tier > 1: a US exchange, another country's, OTC - where the receipts trade, many with
    no marker in their name), can confirm a match but not refute it.
The line agrees when any listing agrees; it is refuted only when a home-market listing has a
recent price and none agrees. A listing with no price within config.EtfDownloader.PRICE_LOOKBACK_DAYS,
or no FX rate, can't tell; a company none of whose listings can passes, as does a line with no price.

Prices are loaded once per run (one query), FX rates fetched once per currency.
"""
import math
from datetime import date, timedelta
from modules import config
from modules.object import ticker_value
from modules.ticker import company, pricing
from modules.ticker import util as tu
from modules.ticker.index_funds import Listings


def implied_price(line: dict) -> float | None:
    """An FMP holding line's price per share in USD (marketValue / sharesNumber), or None."""
    mv, shares = line.get('marketValue'), line.get('sharesNumber')
    return mv / shares if mv and shares and mv > 0 and shares > 0 else None


def name_only(line: dict) -> dict:
    """The line without FMP's symbol, ISIN and CUSIP - for a misidentified line (FMP mapped the
    fund's line to another company and gave it that company's identifiers: only its name is the
    fund's), resolved by its name alone."""
    return {**line, 'asset': None, 'isin': None, 'securityCusip': None}


def quote_ratio(ours: float, theirs: float, minor_units: bool) -> float:
    """How far apart two prices of a share are (>= 1) - ours, with minor_units, in the quote unit
    closest to theirs."""
    unit = min(tu.QUOTE_UNITS, key=lambda u: abs(math.log(ours / u / theirs))) if minor_units else 1.0
    return max(ours / unit, theirs) / min(ours / unit, theirs)


def away_from_home(country: str | None, symbol: str | None, exchange: str | None) -> bool:
    """Whether a listing trades away from its company's home market - where a depositary receipt would."""
    return tu.market_tier(country, symbol, exchange) > 1


class PriceCheck:

    def __init__(self, listings: Listings, today: date | None = None):
        self.listings = listings
        self.today = today or date.today()
        self.prices = ticker_value.fetch_latest_prices_since(self.today - timedelta(days=config.EtfDownloader.PRICE_LOOKBACK_DAYS))
        self._rates: dict[str, float | None] = {}

    def usd_rate(self, currency: str | None) -> float | None:
        """The latest rate of `currency` to USD (1 for USD), fetched once per currency."""
        if not currency or currency == 'USD':
            return 1.0
        if currency not in self._rates:
            r = pricing.fetch_historic_usd_rates(currency, self.today - timedelta(days=config.EtfDownloader.FX_LOOKBACK_DAYS), self.today)
            self._rates[currency] = r[max(r)] if isinstance(r, dict) and r else None
        return self._rates[currency]

    def ratio(self, local_price: float | None, currency: str | None, line_price: float) -> float | None:
        """quote_ratio of a price in `currency` against the line's USD price; None: can't tell."""
        rate = self.usd_rate(currency) if local_price and local_price > 0 else None
        return quote_ratio(local_price * rate, line_price, tu.has_minor_unit(currency)) if rate else None

    def listing_ratio(self, tid: int, line_price: float) -> float | None:
        """A listing's quote_ratio against the line's price; None: no recent price or FX rate."""
        t = self.listings.by_id.get(tid)
        price = self.prices.get(tid)
        if t is None or price is None:
            return None
        return self.ratio(price[1], tu.listing_currency(t.exchange, t.currency), line_price)

    def company_ratios(self, tid: int, line_price: float) -> list[tuple[float, bool]]:
        """(quote_ratio, can refute) of each valid listing of a ticker's company that has one -
        the ticker itself when it isn't a valid listing."""
        cid = self.listings.company_of.get(tid, tid)
        members = self.listings.members.get(cid) or [t for t in [self.listings.by_id.get(tid)] if t]
        out = []
        for t in members:
            r = self.listing_ratio(t.id, line_price)
            if r is not None:
                out.append((r, not company.is_depositary_line(t.name) and not away_from_home(t.country, t.symbol, t.exchange)))
        return out

    @staticmethod
    def _agrees(ratios: list[tuple[float, bool]], line: dict) -> bool:
        if any(r <= config.EtfDownloader.PRICE_TOLERANCE for r, _ in ratios):
            return True
        return company.is_depositary_line(line.get('name')) or not any(refutes for _, refutes in ratios)

    def company_agrees(self, tid: int, line: dict) -> bool:
        """Whether a line's price agrees with the company of ticker `tid` (see the module docstring)."""
        price = implied_price(line)
        return price is None or self._agrees(self.company_ratios(tid, price), line)

    def profile_agrees(self, profile: dict, line: dict) -> bool:
        """Whether a line's price agrees with an FMP profile's price (its `currency`, else its
        exchange's) - an ADR's (isAdr) or a listing's away from home can't refute it."""
        price = implied_price(line)
        if price is None:
            return True
        r = self.ratio(profile.get('price'), tu.listing_currency(profile.get('exchange'), profile.get('currency')), price)
        symbol = (profile.get('symbol') or '').split('.')[0]
        refutes = not profile.get('isAdr') and not away_from_home(profile.get('country'), symbol, profile.get('exchange'))
        return self._agrees([(r, refutes)] if r is not None else [], line)
