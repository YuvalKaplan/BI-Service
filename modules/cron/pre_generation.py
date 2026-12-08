"""
The pre-generation check: bad data found before the funds trade on it.

Run on the day before the generation day (schedule.is_generation_eve - Tuesday for a Wednesday
generation, after that day's daily steps), so the manager has a day to investigate and fix what
it finds. It stores nothing:
  1. the funds' holdings (holding_issues): every company an active fund holds, read through its
     current master, checked by company_problems (a listing flagged invalid, no market cap for
     config.PreGeneration.STALE_VALUE_DAYS, missing from its region's latest stored benchmark though
     it meets the large-cap rule) and for a region the fund no longer takes;
  2. a dry run of the best ideas (best_ideas_generator.run(store=False)): today's holdings against
     the latest stored benchmarks, with its data alerts (best_ideas_generator.data_alerts - imputed
     or zero benchmark weights, appearance jumps against the last cycle), those on a company a
     fund holds first - kept only for companies that can enter or leave a fund (keep_alerts_for:
     a fund's candidates in the preview, or a holding);
  3. a preview of tomorrow's fund changes (preview): every active fund recalculated in memory for
     the generation day from those best ideas (funds_update.compute_fund), and every company it
     would buy or sell checked (change_issues): company_problems, or a data alert on it.
On the generation day itself the holdings are checked again after the best ideas, and the
funds' actual changes after the funds update (service_cron.py), each issue in the cron email.
Meta, Dec 2026: its NASDAQ line was flagged invalid on Thursday 26 Nov, and the Wednesday
generation bought it for fund 11 as 119 ETFs' top idea; on Tuesday this check names the buy.
"""
import log
from dataclasses import dataclass, field
from datetime import date, timedelta
from modules import config
from modules.calc import model_fund
from modules.cron import best_ideas_generator, funds_update, schedule
from modules.object import fund, fund_holding, screener_share_check, ticker, ticker_value
from modules.object.ticker import Ticker
from modules.sec import etf_selection
from modules.ticker import index_funds, pricing


@dataclass
class HoldingIssue:
    fund: str
    company: str                 # symbol:exchange name
    problems: list[str]


@dataclass
class ChangeIssue:
    fund: str
    direction: str               # buy / sell
    company: str
    reason: str | None           # the change's own reason (a sell's)
    problems: list[str]


@dataclass
class FundPreview:
    fund: str
    buys: list[str] = field(default_factory=list)      # company labels
    sells: list[str] = field(default_factory=list)


@dataclass
class CheckStats:
    as_of: date
    generation_day: date | None = None
    holdings: int = 0                                           # companies held, all funds
    issues: list[HoldingIssue] = field(default_factory=list)
    ideas: best_ideas_generator.RunStats | None = None          # the best ideas dry run
    previews: list[FundPreview] = field(default_factory=list)   # the funds recalculating tomorrow
    change_issues: list[ChangeIssue] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)             # a part that failed

    @property
    def problem_count(self) -> int:
        return (len(self.issues) + len(self.change_issues) + (len(self.ideas.alerts) if self.ideas else 0)
                + len(self.errors))


def _label(t: Ticker) -> str:
    return f"{t.symbol}:{t.exchange} {t.name}"


def company_problems(ticker_ids: set[int], as_of: date) -> dict[int, tuple[Ticker, list[str]]]:
    """{ticker id: (its company, the company's data problems)} for listings held or traded:
      - a listing of it flagged invalid that matters - the one given, the company's master, any flagged
        on a price / market cap mismatch (a data problem, not a dead line), and those outside its
        group sharing its ISIN (an invalid listing leaves the master sync: Meta's NASDAQ line, Nov
        2026); a secondary line no longer trading (an OTC mirror, an old symbol) is routine;
      - the id given is now another company's sibling;
      - no market cap for config.PreGeneration.STALE_VALUE_DAYS;
      - missing from its region's latest stored benchmark though it meets the large-cap rule
        (index_funds.passes_large) - its benchmark weight is imputed;
      - its share count unconfirmed in the latest check (share_check): left out of best ideas, so a
        holding is sold."""
    if not ticker_ids:
        return {}
    masters = ticker.fetch_master_info_by_ids(list(ticker_ids))
    company_of = {tid: (masters.get(tid) or (None, None))[0] or tid for tid in ticker_ids}
    groups = ticker.fetch_group_members(sorted(set(company_of.values())))
    given = {t.id: t for t in ticker.fetch_by_ids(list(ticker_ids))}
    latest = ticker_value.fetch_latest_values([t.id for ms in groups.values() for t in ms])
    invalid_by_isin = ticker.fetch_invalid_by_isins(sorted({t.isin for ms in groups.values() for t in ms if t.isin}
                                                           | {t.isin for t in given.values() if t.isin}))
    cache: dict = {}
    universes = {region: best_ideas_generator.get_market_weights(bid, as_of, cache)
                 for region, bid in etf_selection.benchmark_ids().items() if bid}
    cutoffs = index_funds.large_cutoffs(as_of)
    unconfirmed = screener_share_check.fetch_unconfirmed(as_of, config.ShareCheck.MAX_AGE_DAYS)

    out: dict[int, tuple[Ticker, list[str]]] = {}
    for tid in ticker_ids:
        cid = company_of[tid]
        members = groups.get(cid) or ([given[tid]] if tid in given else [])
        c = next((t for t in members if t.id == cid), given.get(tid))
        if c is None:
            continue
        member_ids = {m.id for m in members}
        problems: list[str] = []
        listings = {t.id: t for t in members} | ({tid: given[tid]} if tid in given else {})
        isins = {t.isin for t in listings.values() if t.isin}
        listings |= {t.id: t for t in invalid_by_isin if t.isin in isins}
        for t in listings.values():
            if t.invalid and (t.id in (tid, cid) or t.invalid.startswith(pricing.MISMATCH_REASON) or t.id not in member_ids):
                problems.append(f"{t.symbol}:{t.exchange} flagged invalid - {t.invalid[:120]}")
        if tid != cid and tid in given:
            problems.append(f"listed as {given[tid].symbol}:{given[tid].exchange}, now under {c.symbol}:{c.exchange}")
        last = max((latest[t.id][0] for t in members if t.id in latest), default=None)
        if last is None or (as_of - last).days > config.PreGeneration.STALE_VALUE_DAYS:
            problems.append(f"no market cap since {last}" if last else "no market cap stored")
        universe = universes.get(c.region)
        if universe is not None and universe.weights and cid not in universe.weights \
                and index_funds.passes_large(c.company_market_cap, c.float_factor, cutoffs.get(c.region)):
            problems.append(f"missing from the {c.region} benchmark of {universe.holding_date} though it meets the large-cap rule "
                            f"(cap ${(c.company_market_cap or 0) / 1e9:,.1f}B) - its benchmark weight is imputed")
        if (gap := unconfirmed.get(cid)) is not None:
            problems.append(f"share count unconfirmed (quote ${gap.quote_cap / 1e9:,.1f}B, history ${gap.stored_cap / 1e9:,.1f}B "
                            f"on {gap.screen_date}) - left out of best ideas")
        out[tid] = (c, problems)
    return out


def holding_issues(as_of: date) -> tuple[int, list[HoldingIssue]]:
    """(companies held, the issues): each active fund's latest holdings checked (module docstring, 1)."""
    held: dict[int, list[tuple[str, model_fund.Strategy]]] = {}    # stored id -> (fund, its strategy)
    for f in fund.fetch_all():
        strategy = model_fund.getStrategyFromJson(f.strategy)
        for h in fund_holding.fetch_funds_holdings(f.id, as_of):
            held.setdefault(h.ticker_id, []).append((f.name, strategy))
    checked = company_problems(set(held), as_of)
    issues: list[HoldingIssue] = []
    for tid, owners in held.items():
        if tid not in checked:
            continue
        c, problems = checked[tid]
        for name, strategy in owners:
            types = model_fund.strategy_country_types(strategy)
            fund_problems = list(problems)
            if 'all' not in types and c.region not in types:
                fund_problems.append(f"region now {c.region}, the fund takes {', '.join(sorted(types))}")
            if fund_problems:
                issues.append(HoldingIssue(fund=name, company=_label(c), problems=fund_problems))
    for i in issues:
        log.record_notice(f"Pre-generation check: {i.fund} holds {i.company}: {'; '.join(i.problems)}")
    return len({c.id for c, _p in checked.values()}), issues


def preview(generation_day: date, rows: list[tuple]) -> list[model_fund.FundChangesResult]:
    """Every active fund recalculated in memory for the generation day (funds_update.compute_fund),
    from the stored best ideas plus `rows` (the dry run's, each ETF's newest); a fund not due
    that day is left out. Nothing is stored."""
    funds = fund.fetch_all()
    look_back = max((model_fund.getStrategyFromJson(f.strategy).recalc_frequency_days for f in funds), default=0)
    ideas_df, mc_map = funds_update.build_shared_context(generation_day, look_back, extra_rows=rows)
    out = []
    for f in funds:
        computed = funds_update.compute_fund(f.id, generation_day, ideas_df, mc_map)
        if computed is not None:
            out.append(computed[0])
    return out


def change_issues(results: list[model_fund.FundChangesResult], as_of: date,
                  alert_companies: dict[int, list[str]] | None = None) -> list[ChangeIssue]:
    """Every buy and sell of `results` whose company has data problems (company_problems) or a
    best-ideas data alert (alert_companies, by company id) - a change made on faulty data."""
    alert_companies = alert_companies or {}
    changes = [(r.fund.name, ch) for r in results for ch in r.changes]
    checked = company_problems({ch.ticker_id for _f, ch in changes}, as_of)
    issues: list[ChangeIssue] = []
    for name, ch in changes:
        if ch.ticker_id not in checked:
            continue
        c, problems = checked[ch.ticker_id]
        alerts = alert_companies.get(c.id, []) + (alert_companies.get(ch.ticker_id, []) if ch.ticker_id != c.id else [])
        found = problems + [f"alert: {a}" for a in alerts]
        if found:
            issues.append(ChangeIssue(fund=name, direction=ch.direction, company=_label(c), reason=ch.reason, problems=found))
    for i in issues:
        log.record_notice(f"Fund change on faulty data: {i.fund} {i.direction} {i.company}: {'; '.join(i.problems)}")
    return issues


def run(as_of: date | None = None) -> CheckStats:
    """The eve-of-generation check (module docstring): the holdings, the best ideas dry run, then
    the preview of tomorrow's fund changes."""
    as_of = as_of or date.today()
    generation_day = schedule.generation_day(as_of + timedelta(days=1))
    stats = CheckStats(as_of=as_of, generation_day=generation_day)
    stats.holdings, stats.issues = holding_issues(as_of)
    try:
        stats.ideas = best_ideas_generator.run(store=False)
    except Exception as e:
        stats.errors.append(f"the best ideas dry run failed: {e}")
    if stats.ideas is not None:
        try:
            results = preview(generation_day, stats.ideas.rows)
            # Only alerts on companies that can enter or leave a fund tomorrow, or that a fund holds
            best_ideas_generator.keep_alerts_for(
                stats.ideas, {c for r in results for c in r.candidates} | set(fund_holding.fetch_held_companies()))
            ids = list({ch.ticker_id for r in results for ch in r.changes})
            by_id = {t.id: t for t in ticker.fetch_by_ids(ids)} if ids else {}
            label = lambda tid: _label(by_id[tid]) if tid in by_id else f"ticker_id={tid}"   # noqa: E731
            stats.previews = [FundPreview(fund=r.fund.name,
                                          buys=[label(ch.ticker_id) for ch in r.changes if ch.direction == 'buy'],
                                          sells=[label(ch.ticker_id) for ch in r.changes if ch.direction == 'sell'])
                              for r in results]
            stats.change_issues = change_issues(results, as_of, stats.ideas.alert_companies)
        except Exception as e:
            stats.errors.append(f"the fund preview failed: {e}")
    for e in stats.errors:
        log.record_error(f"Pre-generation check: {e}")
    return stats


def holdings_section(issues: list[HoldingIssue], holdings: int) -> list[str]:
    """The holdings part of an email: a title, then each issue."""
    lines = [f"Fund holdings - {len(issues)} issue(s) over {holdings:,} companies held"]
    for i in issues:
        lines.append(f"- {i.fund}: {i.company}")
        lines += [f"  ! {p}" for p in i.problems]
    return lines


def changes_section(issues: list[ChangeIssue], title: str) -> list[str]:
    """The fund changes made (or to be made) on faulty data: a title, then each change."""
    lines = [f"{title} - {len(issues)} on faulty data"]
    for i in issues:
        lines.append(f"- {i.fund}: {i.direction.upper()} {i.company}" + (f" ({i.reason})" if i.reason else ""))
        lines += [f"  ! {p}" for p in i.problems]
    return lines


def subject(stats: CheckStats) -> str:
    when = f"{stats.generation_day:%a %d %b}" if stats.generation_day else "the next generation"
    if stats.problem_count:
        return f"ACTION NEEDED before {when}: {stats.problem_count} data issue(s) found"
    return f"Pre-generation check for {when}: all clear"


def summary(stats: CheckStats) -> str:
    """The check's email: what to do, the previewed changes on faulty data, the holdings' issues,
    the best ideas' data alerts, then every previewed change."""
    lines = [
        f"Pre-generation check {stats.as_of} (generation {stats.generation_day})",
        "- Nothing was stored. Tomorrow's run trades the funds on this data: resolve each issue first",
        "  (a ticker wrongly flagged invalid, a share count, a company link), or decide it is real.",
        "",
    ]
    lines += [f"! {e}" for e in stats.errors] + ([""] if stats.errors else [])
    if stats.ideas is not None:
        lines += [*changes_section(stats.change_issues, "Tomorrow's fund changes (preview)"), ""]
    lines += [*holdings_section(stats.issues, stats.holdings), ""]
    if stats.ideas is not None:
        lines.append(f"Best ideas dry run (today's holdings, the latest stored benchmarks) - {len(stats.ideas.alerts)} data alert(s)")
        lines += [f"  ! {a}" for a in stats.ideas.alerts] or ["- none"]
        lines.append("")
    for p in stats.previews:
        lines.append(f"Preview: {p.fund} - {len(p.buys)} buy(s), {len(p.sells)} sell(s)")
        lines += [f"- BUY {b}" for b in p.buys] + [f"- SELL {s}" for s in p.sells]
    if stats.ideas is not None and not stats.previews and not any("preview" in e for e in stats.errors):
        lines.append("Preview: no fund recalculates tomorrow")
    return "\n".join(lines)
