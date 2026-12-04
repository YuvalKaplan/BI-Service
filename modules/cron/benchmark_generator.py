import log
from dataclasses import dataclass, field
from datetime import date
from modules.object import batch_run, benchmark, ticker, screener_company
from modules.object.benchmark import Benchmark
from modules.object.screener_company import ScreenerCompany
from modules.ticker import index_funds


def current_companies(rows: list[ScreenerCompany]) -> list[tuple[int, str, float]]:
    """(company_ticker_id, region, market_cap) per screened company, read through the current
    master — a later master sync may have moved a company's master since the company builder ran."""
    masters = ticker.fetch_master_info_by_ids([r.ticker_id for r in rows])
    out: dict[int, tuple[int, str, float]] = {}
    for r in rows:
        cid = (masters.get(r.ticker_id) or (None, None))[0] or r.ticker_id
        out.setdefault(cid, (cid, r.region, r.market_cap))
    return list(out.values())


def company_classes(company_ids: list[int], benchmarks: list[Benchmark]) -> dict[int, tuple[str | None, str | None]]:
    """{company_id: (style_type, market_class)} — only fetched when a benchmark filters on either."""
    if all(b.style_type in benchmark.BLEND_STYLES and b.market_class is None for b in benchmarks):
        return {}
    return {t.id: (t.style_type, t.market_class) for t in ticker.fetch_by_ids(company_ids)}


def company_float_factors(company_ids: list[int]) -> dict[int, float | None]:
    """{company_id: float_factor} — the float share benchmark membership requires a minimum of."""
    return {t.id: t.float_factor for t in ticker.fetch_by_ids(company_ids)}


def benchmark_cutoffs(benchmarks: list[Benchmark], as_of: date) -> dict[int, float]:
    """{benchmark_id: large-cap cutoff} as of the date: its market's breakpoint at its
    market_coverage (index_funds.cutoff)."""
    return {b.id: index_funds.cutoff(b.region, b.market_coverage, as_of) for b in benchmarks}


def select_holdings(
    companies: list[tuple[int, str, float]],  # (company_ticker_id, region, market_cap)
    benchmarks: list[Benchmark],
    cutoffs: dict[int, float],                # benchmark_id -> large-cap cutoff (benchmark_cutoffs)
    float_factors: dict[int, float | None],   # company_ticker_id -> float_factor
    classes: dict[int, tuple[str | None, str | None]] | None = None,   # company_classes
) -> dict[int, list[tuple[int, float]]]:
    """
    {benchmark_id: [(company_ticker_id, market_cap)]}: the companies each benchmark row
    specifies — its region; a whole company cap at its market's breakpoint for its
    market_coverage and at least config.IndexFunds.MIN_FLOAT_FACTOR floating (index_funds.passes_large —
    the S&P / Russell way); its style_type ('blend'/'core': any style; 'value'/'growth': the
    company's ticker.style_type); and its market_class (none: any; 'developed'/'emerging': the
    company's ticker.market_class). A split's parts so hold exactly their blend's companies of
    that style / market class, a company of neither being in the blend only.
    """
    if classes is None:
        classes = company_classes([cid for cid, _r, _mc in companies], benchmarks)

    return {
        b.id: [
            (cid, mc) for cid, region, mc in companies
            if region == b.region and index_funds.passes_large(mc, float_factors.get(cid), cutoffs[b.id])
            and fits(b, *classes.get(cid, (None, None)))
        ]
        for b in benchmarks
    }


def fits(b: Benchmark, style: str | None, market: str | None) -> bool:
    """Whether a company of this style / market class belongs in the benchmark row's style and
    market class (its region and size aside): 'blend'/'core' any style, else the company's own;
    no market class any, else the company's own."""
    return ((b.style_type in benchmark.BLEND_STYLES or style == b.style_type)
            and (b.market_class is None or market == b.market_class))


def store_holdings(b: Benchmark, items: list[tuple[int, float]], holding_date: date) -> float:
    """Weights the companies by market cap and stores them as the benchmark's snapshot for
    holding_date (replacing one already there). Returns the total market cap."""
    total = sum(mc for _, mc in items)
    rows = [(ticker_id, mc, mc / total) for ticker_id, mc in items]
    benchmark.insert_holdings(b.id, holding_date, rows)
    log.record_status(f"  {b.name} (id={b.id}) on {holding_date}: {len(rows)} holdings, total market cap ${total/1e12:.2f}T")
    return total


@dataclass
class BenchmarkRunStats:
    holding_date: date
    benchmarks: list[tuple[str, int, float, float, float]] = field(default_factory=list)  # (name, companies, total market cap, coverage, cutoff)


def summary(stats: BenchmarkRunStats) -> str:
    """The cron email's section: a title, then a few short bullets per benchmark."""
    lines = [f"Benchmarks {stats.holding_date}"]
    for name, count, total, coverage, cut in stats.benchmarks:
        lines += [
            f"- {name}: {count:,} companies",
            f"  - cutoff ${cut / 1e9:,.1f}B at {coverage:.0%} of its market",
            f"  - total market cap ${total / 1e12:.2f}T",
        ]
    return "\n".join(lines)


def run(screen_date: date | None = None) -> BenchmarkRunStats:
    """
    Forms every enabled benchmark in the benchmark table from the stored screened companies (the
    latest on or before today by default; built by modules/cron/company_builder.py) and stores
    each as a market-cap-weighted benchmark_holding snapshot dated at their screen date.

    Raises — so the cron stops before best ideas/funds — when there are no stored companies or any
    benchmark would come out empty (existing snapshots are then left unchanged).
    """
    batch_run_id = batch_run.insert(batch_run.BatchRun(process='benchmark_generator', activation='auto'))
    log.record_status(f"Starting Benchmark Generator batch job ID {batch_run_id}")
    try:
        screen_date = screen_date or screener_company.fetch_latest_date(up_to=date.today())
        if screen_date is None:
            raise Exception("No stored companies — run the company builder first.")
        companies = current_companies(screener_company.fetch_for_date(screen_date))
        benchmarks = benchmark.fetch_all()
        if not benchmarks:
            raise Exception("No enabled benchmarks in the benchmark table.")
        cutoffs = benchmark_cutoffs(benchmarks, screen_date)
        float_factors = company_float_factors([cid for cid, _r, _mc in companies])

        selected = select_holdings(companies, benchmarks, cutoffs, float_factors)
        empty = [b.name for b in benchmarks if not selected[b.id]]
        if empty:
            raise Exception(
                f"Benchmark(s) would be empty on {screen_date}: {', '.join(empty)} "
                f"({len(companies)} screened companies). Existing snapshots left unchanged."
            )

        stats = BenchmarkRunStats(holding_date=screen_date)
        for b in benchmarks:
            total = store_holdings(b, selected[b.id], screen_date)
            stats.benchmarks.append((b.name, len(selected[b.id]), total, b.market_coverage, cutoffs[b.id]))

        batch_run.update_completed_at(batch_run_id)
        log.record_status("Benchmark Generator completed.\n")
        return stats

    except Exception as e:
        log.record_error(f"Error in benchmark_generator: {e}")
        raise
