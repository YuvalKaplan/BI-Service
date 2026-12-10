import atexit
import log
from datetime import datetime, timezone
from modules import config
from modules.object.exit import cleanup
from modules.core.db import db_pool_instance, ENVIRONMENT
from modules.core import sender, text_format
from modules.calc.model_fund import results_to_string
from modules.cron import categorize_downloader, etf_downloader, best_ideas_generator, funds_update, benchmark_generator, screener, company_builder, market_split, pre_generation, schedule
from modules.ticker import esg, free_float, index_funds, master, refresh, share_check, style, valuation
from modules.sec import etf_selection, ncen
from modules.object import fund_holding

atexit.register(cleanup)

SECTION_DIVIDER = "============="   # between the email's sections
FUND_DIVIDER = "-------------"      # between the funds


def _duration(seconds: float) -> str:
    minutes = round(seconds / 60)
    return f"{minutes // 60}h {minutes % 60}m" if minutes >= 60 else f"{minutes}m"

if __name__ == '__main__':
    try:
        print("Starting cron service")
        print(f"DB connection pool started with {db_pool_instance.get_max_connections()} connections.")
        
        log.record_status(f"Starting cron service in Environment: {ENVIRONMENT}")

        start_time = datetime.now(timezone.utc)
        run_day = start_time.date()
        weekday = run_day.weekday()
        # The generators' day this week (modules/cron/schedule.py): GENERATION_WEEKDAY, moved a
        # day when the close it would work on is an NYSE holiday.
        generation = schedule.is_generation_day(run_day)
        # The email's sections (modules/core/text_format.py): a title line, then one short "- "
        # bullet per fact, and tables - sent as HTML too, where a phone keeps a table's columns.
        sections: list[str] = []
        alerts: list[str] = []      # the generation day's data issues, counted in the email's subject

        # A moved generation is reported on its usual day (why nothing is generated) and on the day it runs.
        generation_note = schedule.generation_note(run_day)
        if not (generation_note and (generation or weekday == config.Schedule.GENERATION_WEEKDAY)):
            generation_note = None

        # The SEC blocks the hosted cron's IP, so the SEC active ETF list (N-CEN filings on EDGAR) and
        # its funds' FMP profiles are updated by hand (scripts/current_sec_active_etfs.py): an email of
        # its own on the reminder day, first so a failed step can't skip it.
        if run_day.day == config.Schedule.SEC_LIST_REMINDER_DAY:
            try:
                next_pool = etf_selection.next_pool(run_day)
            except Exception as e:
                log.record_error(f"Next quarterly ETF pool unknown: {e}")
                next_pool = None
            reminder = ncen.reminder(run_day, next_pool)
            sender.send_admin(subject="Reminder: update the SEC active ETF list", message=reminder, html=text_format.to_html(reminder))

        if weekday in config.Schedule.DAILY_RUN_DAYS:
            # Listings in first — the provider ETFs' FMP holdings (stage 2, then the selection rules on
            # their new dates) and the large-cap screener (stage 3), which register their tickers as
            # they read them — then ticker maintenance (stage 4) runs the
            # ticker utilities over every ticker, in order: profiles (so values use current
            # currencies and skip tickers no longer valid) -> values (once per ticker in use; on
            # the generation day also the stored screen's lines) -> share-class consolidation (company
            # caps come from the values) -> style (after grouping, so a new listing isn't classified
            # on its own). The generators only ever use maintained tickers.
            try:
                downloads = etf_downloader.run(retry_unresolved=generation)
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on holdings download with error:\n{e}\n")
                raise e

            sections.append(etf_downloader.summary(downloads))
            if downloads.selection is not None:
                sections.append(etf_selection.summary(downloads.selection))

            try:
                screen = screener.run(store=generation)
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on the FMP large-cap screener with error:\n{e}\n\n")
                raise e

            sections.append(screener.summary(screen))

            try:
                profiles_checked, profiles_updated, profiles_marked_invalid = refresh.refresh_ticker_profiles()
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on ticker profile refresh with error:\n{e}\n")
                raise e

            sections.append("\n".join([
                "Ticker profiles",
                f"- {profiles_checked:,} checked",
                f"- {profiles_updated:,} updated",
                f"- {profiles_marked_invalid:,} marked invalid",
            ]))

            try:
                values = valuation.run(revalidate=generation)
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on ticker values with error:\n{e}\n\n")
                raise e

            sections.append(valuation.summary(values))

            try:
                masters_updated, unlinked, caps_updated = master.sync_masters_and_company_data()
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on the master ticker sync with error:\n{e}\n\n")
                raise e

            sections.append("\n".join([
                "Ticker master sync",
                f"- {masters_updated:,} link(s)",
                f"- {unlinked:,} unlinked",
                f"- {caps_updated:,} company cap(s) refreshed",
            ]))

            try:
                style.assign_styles()
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on style assignment with error:\n{e}\n\n")
                raise e

        if weekday == config.Schedule.WEEKLY_WEEKDAY:  # The weekly day — ticker maintenance, weekly part: style reference data, then ESG
            try:
                total_etfs = categorize_downloader.run()
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed in categorize ETF download with error:\n{e}\n\n")
                raise e

            try:
                total_esg = esg.refresh_all()
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on ESG update with error:\n{e}\n\n")
                raise e

            sections.append("\n".join([
                "Weekly ticker maintenance",
                f"- {total_etfs:,} categorization ETFs processed",
                f"- {total_esg:,} ESG tickers refreshed",
            ]))

        # The day before the generation day (after its daily steps): the pre-generation check - the
        # funds' holdings and a best ideas dry run against the latest stored benchmarks, nothing
        # stored - in an email of its own, so the manager can fix bad data before the funds trade on it.
        if schedule.is_generation_eve(run_day):
            try:
                check = pre_generation.run(run_day)
                report = pre_generation.summary(check)
                sender.send_admin(subject=pre_generation.subject(check), message=report, html=text_format.to_html(report))
            except Exception as e:
                log.record_error(f"Pre-generation check failed: {e}")
                sender.send_admin(subject="ACTION NEEDED: the pre-generation check failed",
                                  message=f"The pre-generation check failed with error:\n{e}\n")

        if generation:
            # The generators, after the daily steps above (which stored and valued the screen): the
            # listings' free floats and companies' float factors (the note/preferred lines the
            # company builder leaves out, and a check of the market caps against the index funds), then
            # the companies are built from the stored screen and the listings' links, then benchmarks,
            # best ideas, funds — each reading what the previous step stored. A failed step stops
            # the rest: the FMP screener fails after its retries, and no companies or an empty
            # benchmark fails too, so the generators never run on partial data. A failed float
            # download keeps last week's values (logged) rather than stopping the run.
            # First the index funds (VTI, VEA, VWO): their holdings snapshot and the market's size
            # breakpoints - the float factors, benchmark cutoffs and funds' large-cap line use them.
            try:
                index_stats = index_funds.refresh()
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on the index funds download with error:\n{e}\n\n")
                raise e

            sections.append(index_funds.summary(index_stats))

            # Not in the email (its summary is logged; scripts/current_float_factors.py reports it).
            try:
                free_float.refresh()
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on the free float refresh with error:\n{e}\n\n")
                raise e

            # Each screened company's quote against its stored history: a large gap nothing settles
            # leaves the company out of best ideas (share_check). A failure only drops the check -
            # nobody is left out that way - and is an alert.
            try:
                shares = share_check.run()
                sections.append(share_check.summary(shares))
                alerts += [f"share count unconfirmed: {u}" for u in shares.unconfirmed]
            except Exception as e:
                log.record_error(f"Share check failed: {e}")
                alerts.append(f"the share check failed: {e}")

            try:
                companies = company_builder.run()
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on the company builder with error:\n{e}\n\n")
                raise e

            sections.append(company_builder.summary(companies))

            try:
                bench = benchmark_generator.run()
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on benchmark generation with error:\n{e}\n\n")
                raise e

            sections.append(benchmark_generator.summary(bench))

            # The market split (quarterly: only the first generation day of a quarter recalculates).
            # A failure keeps the split in force - funds on "split": "market" read the latest stored.
            try:
                sections.append(market_split.summary(market_split.refresh(bench.holding_date)))
            except Exception as e:
                log.record_error(f"Market split failed: {e}")
                sections.append(f"Market split\n- Failed, the split in force is kept: {e}")

            try:
                ideas = best_ideas_generator.run()
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on best ideas processing with error:\n{e}\n\n")
                raise e

            # Its section is written after the funds update: its data alerts are kept only for the
            # companies that can enter or leave a fund (best_ideas_generator.keep_alerts_for).
            ideas_section = len(sections)
            sections.append("")

            # The funds' holdings checked again before they trade (the eve's check, on today's data).
            try:
                held, issues = pre_generation.holding_issues(run_day)
                if issues:
                    alerts += [f"{i.fund}: {i.company}" for i in issues]
                    sections.append("\n".join(pre_generation.holdings_section(issues, held)))
            except Exception as e:
                log.record_error(f"Holdings check failed: {e}")
                alerts.append(f"the holdings check failed: {e}")

            try:
                results = funds_update.run()
            except Exception as e:
                sender.send_admin(subject="Best Ideas Cron Failed", message=f"Failed on model fund update with error:\n{e}\n\n")
                raise e

            try:
                best_ideas_generator.keep_alerts_for(
                    ideas, {c for r in results for c in r.candidates} | set(fund_holding.fetch_held_companies()))
            except Exception as e:
                log.record_error(f"Data alert filter failed, every alert kept: {e}")
            sections[ideas_section] = best_ideas_generator.summary(ideas)
            alerts += ideas.alerts

            # The funds' changes made on faulty data (a data problem or a data alert on the company):
            # the eve's preview checked the expected ones, this the actual ones.
            if results:
                try:
                    faulty = pre_generation.change_issues(results, run_day, ideas.alert_companies)
                    if faulty:
                        alerts += [f"{i.fund}: {i.direction} {i.company}" for i in faulty]
                        sections.append("\n".join(pre_generation.changes_section(faulty, "Fund changes")))
                except Exception as e:
                    log.record_error(f"Fund changes check failed: {e}")
                    alerts.append(f"the fund changes check failed: {e}")

            # One section, the funds divided from each other.
            if results:
                sections.append(f"\n\n{FUND_DIVIDER}\n\n".join(results_to_string(r) for r in results))

        end = datetime.now(timezone.utc)
        run_lines = [
            f"Cron run {run_day:%a} {run_day}",
            f"- Started {start_time:%H:%M:%S} UTC",
            f"- Completed {end:%H:%M:%S} UTC ({_duration((end - start_time).total_seconds())})",
        ]
        if generation_note:
            run_lines.append(f"- {generation_note}")
        if alerts:
            run_lines.append(f"- {len(alerts)} DATA ALERT(S): see the best ideas and fund holdings sections")
        message = f"\n\n{SECTION_DIVIDER}\n\n".join(["\n".join(run_lines), *sections]) + "\n"
        subject = f"Best Ideas Cron Completed - {len(alerts)} data alert(s)" if alerts else "Best Ideas Cron Completed"
        sender.send_admin(subject=subject, message=message, html=text_format.to_html(message))

    except Exception as e:
        log.record_error(f"Error in Best Ideas cron service: {e}")
        raise Exception(f"Cron Job Best Ideas failed - {e}")
    