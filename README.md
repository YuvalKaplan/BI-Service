# Best Ideas - Services

Services that collect the published holdings of actively managed ETFs, work out which stocks each manager is most convinced about (their "best ideas"), and turn those ideas into model fund portfolios.

For the investment methodology behind it (sources, techniques and reasoning, written for finance professionals) see [methodology/detailed.md](methodology/detailed.md); strategy-specific versions, generated from it, are alongside it in [methodology/](methodology/).

The same codebase runs in three ways:

| Mode | Entry point | Database | Purpose |
|------|-------------|----------|---------|
| **Live** | `service_cron.py` | `best_ideas` (dev or prod) | Scheduled daily job: collects data and, once a week, rebuilds benchmarks, best ideas and fund holdings. |
| **Simulation (sim)** | `scripts/sim_*.py` | `best_ideas` (dev) | Replays the live best-ideas and fund logic week by week over the holdings already collected, to see how a fund would have evolved. |
| **Backtesting (BT)** | `modules/bt/run.py` | `best_ideas_bt` | Long-range historical study (years) on purchased historical holdings data, with simulated accounts and performance vs. benchmarks. |

---

## Contents

- [How the live pipeline works](#how-the-live-pipeline-works)
  - [Weekly schedule](#weekly-schedule)
  - [1. Providers and ETFs](#1-providers-and-etfs)
  - [2. Holdings collection](#2-holdings-collection)
  - [3. Large-cap screener](#3-large-cap-screener)
  - [4. Ticker maintenance](#4-ticker-maintenance)
  - [5. Screened companies](#5-screened-companies)
  - [6. Benchmark generation](#6-benchmark-generation)
  - [7. Best ideas](#7-best-ideas)
  - [8. Fund holdings formation](#8-fund-holdings-formation)
  - [9. Fund analysis snapshot](#9-fund-analysis-snapshot)
  - [10. Logging and notifications](#10-logging-and-notifications)
  - [11. Pre-generation check](#11-pre-generation-check)
- [Ticker utilities](#ticker-utilities)
  - [Registration](#registration)
  - [Profile refresh](#profile-refresh)
  - [Prices and market caps](#prices-and-market-caps)
  - [Share-class consolidation (master tickers)](#share-class-consolidation-master-tickers)
  - [Style (value / growth)](#style-value--growth)
  - [ESG qualification](#esg-qualification)
  - [Index funds and size breakpoints](#index-funds-and-size-breakpoints)
  - [Free float](#free-float)
- [SEC active ETF list](#sec-active-etf-list)
  - [1. Finding the filings](#1-finding-the-filings)
  - [2. Reading a filing](#2-reading-a-filing)
  - [3. Updating the list](#3-updating-the-list)
  - [4. The current list](#4-the-current-list)
  - [5. Equity funds and their profile (FMP)](#5-equity-funds-and-their-profile-fmp)
  - [6. Non-transparent ETFs (prospectus legend)](#6-non-transparent-etfs-prospectus-legend)
- [Simulation](#simulation)
- [Backtesting](#backtesting)
- [Scripts](#scripts)
- [Configuration](#configuration)
- [Environment variables](#environment-variables)
- [Hosting](#hosting)
- [Python](#python)
- [Database](#database)
- [Claude Code and the database MCP servers](#claude-code-and-the-database-mcp-servers)

---

## How the live pipeline works

```
SEC active ETF list ──► FMP profiles ──► selection rules ──► FMP ETF holdings ──► resolve to tickers ──► provider_etf_holding
                                                                        │
                                   FinancialModelingPrep (FMP) API ◄────┘  profiles, prices, market caps, ESG, factors
                                                                        │
Style reference ETFs ──► categorize_ticker ──► ticker.style_type ◄──────┤
                                                                        ▼
FMP screener ──► screener_listing ──────────────────────────────► ticker, ticker_value
                          │                                             │  ▲
                          │                                             ▼  │  master sync: listings → companies
                          ▼                                             │
                  screener_company ◄────────────────────────────────────┤
                          │                                             │
                          ▼                                             │
                  benchmark_holding ──────────► best_idea ◄─────────────┘
                                                    │
                                                    ▼
                                    fund_holding, fund_holding_change, fund_analysis
```

### Weekly schedule

`service_cron.py` runs once a day. What it does depends on the weekday (UTC):

| Day | Steps |
|-----|-------|
| Daily run days – Tue–Sat | Holdings collection from FMP (step 2), then the selection rules (step 1) → large-cap screener (step 3) → ticker maintenance (step 4): profiles → values → companies → style |
| Weekly day – Sun | Ticker maintenance, weekly part (step 4): style reference ETFs → ESG |
| Generation day – Wed | *after that day's daily run, whose screener also stores the screen that day:* [index funds and size breakpoints](#index-funds-and-size-breakpoints) → [free floats and float factors](#free-float) → [share-count check](#share-count-check) → screened companies (step 5) → benchmark generation (step 6) → [market split](#the-market-split) (quarterly) → best ideas (step 7) → fund updates (steps 8–9) |
| The day before the generation day – Tue | *after that day's daily run:* the [pre-generation check](#11-pre-generation-check) – the funds' holdings, a best ideas dry run and a preview of the funds' changes, nothing stored – in an email of its own, so bad data is fixed before the funds trade on it |
| Mon | Nothing |
| 1st of the month (any weekday) | *before that day's steps:* an email of its own reminding the admins to update the [SEC active ETF list](#sec-active-etf-list) by hand – the N-CEN filings, the non-transparent ETFs' prospectus legends, then the funds' FMP profiles and the selection rules (step 1), then the US companies' share counts from their 10-Q / 10-K cover pages; a new ETF is downloaded from the next daily run, and joins at the next quarterly pool (step 1) – with the command, the date of that pool and the date of the last update |

Collection runs on the daily run days: FMP refreshes most active funds' holdings every trading day (some a few times a week, a handful weekly), each day's file dated that day and published between about 14:00 and 22:00 UTC – so the early-morning run has the previous day's, which shows the fund's positions one to two trading days earlier – and every run picks up whatever changed. Every day, listings come in first – the holdings and the large-cap screener – and then the ticker maintenance goes over every ticker (profiles, values, companies, style – the [ticker utilities](#ticker-utilities)), so the generators only use maintained tickers. Each step reads what the previous one stored, so any of them can be re-run on its own: on the generation day the companies are built from the stored screen and the linked listings, and the benchmarks are formed on the same day the best ideas and funds consume them. If a step fails the cron stops and emails the admin: in particular the FMP screener is retried 3 times and then fails the run, and no companies or an empty benchmark (no market cap could be validated) fails it too, so best ideas and funds never run on a partial or missing benchmark.

**The daily run days**, **the weekly day** and **the generation day** are settings in `modules/config.py` (`config.Schedule`): `DAILY_RUN_DAYS` (Tue–Sat), `WEEKLY_WEEKDAY` (Sunday) and `GENERATION_WEEKDAY` (Wednesday), with the reminder's day of the month, `SEC_LIST_REMINDER_DAY` (1); `modules/cron/schedule.py` works out the actual days from them. The cron reads them all from there, and the holdings download's retry of unresolved lines, the screener's weekly storage and the simulation read the generation day from there too. The cron runs early in the UTC morning (the evening before in New York), so every run works on the previous trading day's close: the Wednesday run generates from Tuesday's close. When that close is an NYSE holiday (FMP's holidays-by-exchange; early closes are trading days) the generation moves a day later, else a day earlier (`GENERATION_SHIFTS`), within the same week – Tuesday 4 July 2028 moves it to Thursday 6 July. A holiday on the generation day itself doesn't matter: its close isn't used. The cron email says when and why it moved; if FMP's calendar can't be read the usual day stands. Because the day can move, a fund's recalculation frequency is counted in weeks, not days (step 8).

When the run finishes (or fails), an email summary goes to the admins (step 10).

### 1. Providers and ETFs

`modules/sec/etf_profile.py` (the monthly SEC list update, by hand) → `modules/sec/etf_selection.py` (after every profile run and holdings download)

The ETFs come from the [SEC active ETF list](#sec-active-etf-list), not from configuration: every actively managed US ETF whose own N-CEN filing and FMP profile show it to be an equity fund is a row of

- **`provider`** – the fund's company (FMP's `etfCompany`, e.g. JPMorgan, Capital Group);
- **`provider_etf`** – the ETF, keyed by its SEC series id, with [its profile](#5-equity-funds-and-their-profile-fmp): `region` (US / International / Global), `cap_type` (large / mid / small / smid / all), `style_type` (value / growth / blend, large-cap funds), stock holdings, sector and country weights, emerging-market share and more – plus its `status`, `benchmark_id`, the date its holdings first showed an option or equity-linked note (`contracts_found`) and the selection's holdings measures (`sector_excess` / `excess_sector`, `benchmark_coverage`, `weight_spread`).

**`fund`** is a model fund we build, with its `strategy` stored as JSON (step 8).

**Selection rules** (`modules/sec/etf_selection.py`). Which ETFs feed best ideas is decided by rules, not by hand – they keep out derivative strategies, sector / thematic and single-country funds and funds mostly outside the benchmarks' large caps, by what the funds hold – the name rules keep out funds named after an index or a theme (a theme also by the fund's description), equal-weighted funds are kept out by what they say and hold together, and non-transparent funds by their prospectus ([methodology](methodology/detailed.md#selection-rules) for the reasoning). An ETF is **active** when it's still on the SEC list, its profile still finds it an equity fund, and:

| Rule | Passes when |
|------|-------------|
| Contracts | its holdings have never shown an option or an equity-linked note (`provider_etf.contracts_found` is empty) – covered-call and option-income funds, out for good once seen. A line is one by `etf_selection.is_contract_line`: an option's date with a strike and call / put marker in FMP's formats ("AAPL US 10/16/26 C340", "SPY 11/17/2026 762.29 C", "SPY CALL USD 12/04/2026", "… NOV26 355 CALL", "NOV26 AVGO C @ 390", OCC codes "USAR  261016C00020000"), "ELN", or a level of 20% or more before a date ("Wells Fargo & Co 147.40% 12/15/2026") – T-bills, sweeps, FX forwards and rights don't match. Marked by the holdings download and by the monthly profile (its FMP holdings) |
| Index name | its name carries no index provider's brand – Dow Jones, S&P, MSCI, FTSE, Russell, STOXX, Nasdaq, NYSE, Solactive, CRSP, Morningstar, Bloomberg, Indxx – nor the word "index" (`etf_selection.names_index`), once its provider's own name is taken out ("Russell Investments" is a manager). A fund named after an index tracks it even when its N-CEN doesn't say index fund: UMMA, "Wahed Dow Jones Islamic World", mirrors the Dow Jones Islamic Market International Titans 100 (out from November 2026). FMP's descriptions are paraphrases and aren't used ("does not endeavor to mirror … any index" would match) |
| Thematic | its name names no theme – artificial intelligence / AI, technology / tech, internet, digital, robotics, automation, semiconductors, cloud, cyber, blockchain, crypto, fintech, metaverse, next gen, innovation, disruption, transform…, megatrends, "thematic", supercycle, electrification, consumer / consumption, policy, monopoly, congressional / Democratic / Republican trading, "God Bless America" (`etf_selection.names_theme`), once its provider's own name is taken out. "AI-Enhanced" / "AI-Powered" / "AI-Driven" name a method (QRAFT's AMOM, LQAI), not a theme. Sector words are left to the sector rule. By decision Dec 2026: a 65% single-sector cap was weighed instead and rejected – it caught only AIFD, TEC, GTOP (all named), is looser than the sector rule outside Technology, and tighter would hit ordinary growth funds (50–59% Technology). Out from Dec 2026: 22 active ETFs (AIFD, TEC, GTOP, ALAI, WUGI, ARKW, TEKX, FWD, NBDS, JXX, THMZ, SAMT, MINV, EMC, LOGO, SAGP, MPLY, GOP, NANC, YALL, and the growth funds GGRW, LCLG, accepted). Nor does its FMP description say it invests in themes or trends (`etf_selection.describes_theme`: "thematic", "theme(s)", "megatrends", or transformative / secular / structural / long-term / powerful / macro trends — bare "trends" is research wording, "macroeconomic trends", "price trends"): a thematic fund whose name doesn't say so. By decision Dec 2026, rather than a manual exclusion list; out: DARP ("growth themes"), GK ("thematic macro opportunities"), DUNK ("transformative trends"), and TOLL ("narrows down the thematic universe", a quality fund, accepted) — DARP and GK gave Micron 768 of its 1,440 points on 9 Dec 2026 |
| Transparent | it publishes its holdings daily: no prospectus of its own filed in the last 15 months carries the non-transparent ETF legend ([SEC list step 6](#6-non-transparent-etfs-prospectus-legend)). A non-transparent fund – ActiveShares, proxy portfolio, tracking basket – discloses its holdings quarterly, a month or two late, and FMP re-dates that file with every refresh, so the holdings-date rule can't see it's months old (November 2026: FBCG, FBCV, FMAG, FDG, FLV, ACLC, ACGR, TCHP, TDVG, TEQI, TGRW, PLDR, PVAL and JHAC fail). Not a holdings rule: a failing fund isn't downloaded |
| Region | US, International or Global (`config.EtfSelection.REGIONS`). A Global fund (between 20% and 80% US) is measured as **two parts**, its US companies and its International ones, each as an ETF of that region (step 7) – the rules below apply per part where noted |
| Cap size | `large` or `all` |
| AUM | assets under management (`provider_etf.aum`, FMP's `assetsUnderManagement`, refreshed by the monthly profile) at least `config.EtfSelection.MIN_AUM_ENTRY` ($25M) to become active, `MIN_AUM_STAY` ($20M) to stay active (`etf_selection.aum_level`). Every ETF's best ideas count alike, so a small concentrated fund's top positions scored as much as a large manager's (Dec 2026: Micron's 1,313 points came 1,280 from KNO, GK, DARP — $22–41M, Micron 7–15% of each). One level everywhere, by decision Dec 2026: a bottom-20% per group (US, International developed / emerging, Global) was weighed and rejected — same-size funds treated differently by group, the line moving with the other funds. Not N-CEN's net assets (a fiscal-year average, up to a year old). Dec 2026: 44 active ETFs out (5 of them thematic too); AMOM, BDVG, DARP, DTAN, ROPE, STRN ($21–25M) stay on the stay level |
| Stock holdings | 20 to 200 for a US fund, 20 to 250 for an International one (lines matching an index fund's stock, an ADR line counting as its company's); a Global fund the parts' limits together, 40 to 450 (`etf_selection.holdings_range`) |
| Parts | a Global fund only: each part holds as many companies as an ETF of its region must – 20 to 200 US and 20 to 250 International companies on the latest stored holdings, by company `region` (`etf_selection.parts_pass`); a fund short in either region is out (a part of a few stocks would make nearly all of them best ideas) |
| Sector | no sector more than 20 points above its reference weight – the highest weight it has in our most specific benchmarks: each region's blend, or its parts where it's split (today US value, US growth, International developed, International emerging). On the latest stored holdings: resolved lines with a positive weight, by our tickers' sector (the master's), as shares of those lines |
| Top country | at most 50% of the fund in one country (`config.EtfSelection.MAX_TOP_COUNTRY_WEIGHT`) – or a US fund whose top country is the US (a single-country fund otherwise: Japan, China, India, Korea funds hold 80–100%); a Global fund's top country outside the US at most 50% of its non-US country weights (`etf_selection.international_top_country`). Half, not a third (35% until November 2026): an emerging-markets fund holds 25–45% in Taiwan or China, as its benchmark does |
| Coverage | at least 70% of the fund's resolved stock weight (latest stored holdings, each company through its current master) in companies of its region's blend benchmark's latest snapshot; an active ETF whose coverage was stored while active stays down to 65% – so on the first run after the rule came in, every ETF faced 70%. A Global fund: each part against its region's blend, the lower stored as `benchmark_coverage` |
| Equal weight | not an equal-weighted fund: its name or FMP description says it weights its holdings equally ("Equal Weight", "equally weighted", "equal weighting" – `etf_selection.says_equal_weight`) **and** its latest stored holdings are flat – the 90th percentile company weight under 2× the 10th (`weight_spread`, `config.EtfSelection.MIN_WEIGHT_SPREAD`; stored as `provider_etf.weight_spread` for every ETF). Its overweights are all the same size less the company's benchmark weight, so its best ideas would be its smallest companies, ordered by price drift since the last rebalance. Neither signal is enough alone: FMP's text paraphrases (CBSE's says it mirrors an equal-weight world index, with 38 US stocks) and some funds that describe equal weighting aren't flat (GPT, ROPE); flat holdings alone would remove 18 of 237 active ETFs, mostly concentrated managers who size positions alike (November 2026: ROE, ESN and CBSE fail) |
| Unchanged | its holdings really update (`etf_selection.is_unchanged`, on the stored files of the last 120 days): FMP re-dates some funds' files daily with identical contents – every line's shares and market value – which the holdings-date rule can't see. Out once files dated `config.EtfSelection.UNCHANGED_DAYS` (10) days apart are identical; back only after `UNCHANGED_RETURN_DAYS` (30) days of updates, counted from the first file that differs, without another such stretch – one new file may be a quarterly or monthly update. A fund that doesn't trade passes: its market values move. It stays downloaded while out. By decision Dec 2026: EQTY (identical since 30 September at least) and AMOM (since 13 November) fail; no other active ETF's files stayed identical for more than 5 days |
| Holdings date | its latest holdings in `provider_etf_holding` at most 7 days old (`config.EtfSelection.MAX_HOLDINGS_AGE_DAYS`; 14 until Dec 2026). On the generation days of October – December 2026, 97% of the files were at most 2 days old and 0.5% were 8–14, mostly feeds that had stalled; tighter than a week would drop whole fund families when FMP is 4–5 days late |
| Quarterly | in the quarter's pool (`provider_etf.admitted_on`, migration 30, December 2026): new ETFs join only at the first generation of a calendar quarter – see below |

A value we don't know fails its rule – except that the sector, coverage, parts, equal-weight and unchanged rules, measured on the stored holdings, wait for an ETF's first download. A fund that moved to another trust is on the SEC list twice under one ticker until its old series drops off (BRIF and TGLR in September 2026) – only the one with the latest filing can be active; the other fails as a **duplicate** (it would download the same holdings and count twice in the funds). Otherwise the ETF is **inactive** – except one that passes everything but has no holdings downloaded yet, which stays **pending** (every new ETF's status) until its first download. The rules run after every profile run (the monthly SEC list update) and every holdings download (step 2), so a new ETF on the SEC list that passes is downloaded from the next daily run – but feeds best ideas only from the next quarterly pool. The selection also sets each ETF's `benchmark_id` – its region's large-cap blend benchmark (step 6; none for a Global ETF, whose parts each take their region's, `etf_selection.benchmark_ids`) – and stores its sector, coverage and weight-spread measures. There's no reason column: the admin email counts the ETFs by status and lists those that changed status, and [`scripts/current_sec_active_etfs.py`](#sec-data) writes each ETF's failed rules and measures.

**New ETFs join quarterly.** An investor's suggestion (December 2026): in between, the funds' changes come from their managers' convictions, not from a new set of managers.

- **When**: the first generation of each calendar quarter, by its close – the one that recalculates the [market split](#the-market-split) (`schedule.generation_quarter`). The pool is set by the holdings download's selection (`etf_selection.run(admit=True)`) on the day before, so the [pre-generation check](#11-pre-generation-check) previews the new ETFs, and again on the day itself (`pool_opening`). If both runs fail, the next week's sets it. The profile run's selection never takes ETFs in.
- **Who**: every ETF passing the other rules, and a pool member failing only the holdings date that day. Each gets that generation day as `admitted_on`; the pool is the ETFs carrying the latest one.
- **Between quarters**: a member failing a rule is out at once and back when it passes. Any other ETF that passes fails only `quarterly`: it stays inactive (pending before its first download), is still downloaded, and is listed in the email as waiting.

Every fund draws on all the active ETFs (a fund's `provider_etfs` can still limit it to some, step 8). The providers and ETFs that used to be configured and approved by hand, with holdings scraped from the managers' websites, are kept as `old_provider`, `old_provider_etf` and `old_provider_etf_holding`.

### 2. Holdings collection

`modules/cron/etf_downloader.py` – the daily run days, first

1. The active and pending ETFs are downloaded, those waiting for the next quarterly pool, and those failing only the rules their holdings decide – holdings date, unchanged, sector, coverage, parts, equal weight (so they come back as soon as FMP refreshes them or their holdings change – an unchanged one after its 30 days of updates): FMP's `etf/holdings` for each, 4 at a time. An ETF whose lines include an option or an equity-linked note gets `contracts_found` (the holdings date; the earliest is kept, never cleared), and the email lists the ETFs seen with them for the first time.
2. The holdings are dated by FMP (the latest `updatedAt` of the fund's lines; a fund without one is skipped) and stored in `provider_etf_holding` under that date, replacing any stored for it – every line, with FMP's symbol, name, ISIN and CUSIP, shares, market value and weight.
3. Each line is resolved to a ticker, the first that applies:
   - one of our tickers with its FMP symbol, ISIN or CUSIP (no FMP call) – never for a note, option, right or warrant described as one (an equity-linked note, a coupon or maturity date, an option code, an SPV), which often carries its issuer's symbol: "JPMORGAN CHASE ELN 08/27" as JPM, "Alphabet Inc 6.25% 05/15/2029" as GOOGL. FMP maps some lines to another company and gives them that company's symbol, ISIN and CUSIP – only the name is the fund's (PIEQ's "ERSTE GROUP BANK AG" as Emergent BioSolutions' EBS, BDVL's "KRUNGTHAI CARD" as Krystal Biotech). A match whose company isn't named like the line at all (`index_funds.names_agree`: no `names_match` with any of its listings and a different first word – a prefix of at least `config.EtfDownloader.NAME_PREFIX_MIN` 3 letters agrees, so "ADV MICRO DEVICE" stays AMD) **and** that the price check refutes is misidentified: the line goes on by its name alone, through the steps below (the email lists them);
   - none for a line that isn't a stock or has no positive weight: a fund or ETF FMP knows (one of our tickers marked invalid as `ETF` / `Fund` – MAGS, XLV, a money-market fund – by symbol, ISIN or CUSIP; one seen for the first time is registered as such and counts from the next run), or by its name or symbol: cash, currencies and FX forward legs, money-market funds and sweeps (US mutual-fund symbols ending in X), derivatives, bonds, equity-linked notes, private holdings (SPVs, PBC share series), rights and warrants. Currencies include FX forward and spot legs as funds name them ("KRW/USD FWD 20111018 USD", "USDTWD", "USD/HKD SPT"), and derivatives contracts for difference ("… CITI ICG CFD") and index futures by contract month ("IBEX 35 INDX FUTR DEC26 … 20261218"); a fund's own ETF subsidiaries ("ARK BITCOIN ETF HOLDCO") are funds;
   - a line with no symbol and no ISIN (FMP lists some stocks by name only: "SAMSUNG ELECTRONICS CO", "VOLVO AB COMMON STOCK SEK"): the one company of ours with a listing of the same name (`index_funds.matched_by_name`, no FMP call, every run) – the line's own words taken out first (`util.holding_line_name`: "COMMON STOCK" and what follows, the share class, "-FOREIGN" / NVDR lines, legal forms such as PJSC / PCL / BHD / OYJ / SAB de CV), and the same words on both sides (`util.names_equal`, stricter than the FMP name search: "Vale SA" isn't Valeo, "U-Haul Holding Co" isn't Haulotte). Only the companies whose price agrees with the line's count (the **price check**, below), so the price also tells two of one name apart; two left ("ICON PLC") → none. It comes before the previous holdings: in Nov 2026 it disagreed with 10 of 283 stored name-only resolutions, and every one of those was wrong (Vale as Valeo, Target as an OTC Target Group, Samsung as a dead Vienna line);
   - the ticker the same line (symbol, ISIN, CUSIP and name) had in the ETF's previous holdings – checked as a match is (a line with no symbol and no ISIN by the price check, one with them by name and price); one refuted is resolved again from FMP at once (the email lists them); a line left unresolved before is tried again on the generation day only, before the generators;
   - [Registration](#registration) from FMP – its symbol's profile when its ISIN / CUSIP agree, or by its name only if the price check passes it; for a name search, each candidate's FMP profile price (in its own currency) must pass the price check; one that doesn't is skipped for the next (up to `config.Resolver.NAME_CANDIDATES`), else the line stays unresolved.

   **Price check** (`modules/ticker/line_price.py`, `config.EtfDownloader.PRICE_TOLERANCE` 1.5×): names alone can't tell companies of one name apart – JIG's "TAIWAN SEMICONDUCTOR" ($342 a share: TSMC's ADR) is also Taiwan Semiconductor Co., Ltd. on TPEx (5425.TWO, ~$2). The line's price (`marketValue / sharesNumber`, USD) must be within 1.5× of one of the company's valid listings: its latest stored price (`ticker_value.stock_price`, within `PRICE_LOOKBACK_DAYS` 14 – one query per run) in its quote currency × the latest FX rate to USD (once per currency per run). A GBP / ZAR / ILS listing is taken in pence / cents / agorot when that is closer (`util.QUOTE_UNITS`, as the free float's valuation – the stored currency doesn't always say); any other currency as quoted (with every unit allowed, 5425.TWO's TWD price passed as "cents"). A depositary receipt's price is a multiple of the share's that our data doesn't have (Ecopetrol's EC = 20 shares, DSM-Firmenich's ADR 1/10), so a line named as a receipt, or a listing away from its company's home market (a US exchange, another country's, OTC – `util.market_tier` > 1; FMP's `isAdr` for a profile), can confirm a match but not refute it: a match is refuted only when a home-market listing has a recent price and none agrees. A company none of whose listings has a recent price passes, as does a line with no price. On production (29 Nov 2026) it rejected 6 of 255 stored name-only resolutions, all wrong (HD Hyundai as HD Hyundai Electric, RTX Corp as RTX A/S, U-Haul as Haulotte, International Container Terminal as China Container Terminal, two Constellation Software lines at prices that aren't its shares'); JIG's TSMC line, stored on 5425.TWO (since invalid), resolves to TSMC's Frankfurt ADR line (TSM's ISIN). Of 19,550 lines resolved by symbol or ISIN, 282 are named unlike their company; 6 of those the price refutes, all misidentified – Krungthai Card as Krystal Biotech, Erste Group as Emergent BioSolutions, Daimler Truck as a DTE note, Phoenix Mills as Standard Life (×2), Sime Darby as SD Guthrie – and 5 then resolve by name to the right company among our listings (Sime Darby stays unresolved). On every line the price alone would also refute correct matches whose FMP share count is wrong (Southern Copper at $0.003, Sberbank), a share class priced apart (Swatch's registered shares) or a stale file – hence the name test first.

   A line without a ticker is kept (with FMP's identifiers) but takes no part in best ideas: the ETF's weights are taken over its resolved lines. An unresolved line is counted as a **private holding** (unlisted) rather than a miss of ours when it has no symbol and no ISIN and is named as a private company's shares (a share series, preferred, LP / LLC / PBC: "VAST DATA SERIES 'B' PREFERRED", "2026 VDC LP"), carries a placeholder CUSIP ("DUMMYALG1"), shares its first word with such a line ("VAST DATA COMMON STOCK"), or – in a fund holding such lines whose resolved stock lines carry a symbol, ISIN or CUSIP for at least 95% of their weight (`config.EtfDownloader.UNLISTED_IDENTIFIED_SHARE`) – has no CUSIP either and is named like none of our listings (CNEQ's "FIGURE AI", ARKW's "KALSHI INC."). The rule reads only the lines and our listings, so a line carried over unresolved is classed the same way every day. Prices and market caps are stored afterwards, once per ticker, by the ticker maintenance (step 4).
4. The selection rules (step 1) run again on the new holdings.

Some funds' FMP lines lose a CUSIP's leading zero (Applied Materials `38222105`); an 8-digit CUSIP gets it back when its check digit then validates (`api_stocks.fix_cusip`, on every FMP holdings answer).

More than 10% of the ETFs failing fails the run. The admin email gives the ETFs stored, the lines by how they were resolved (private holdings apart from unresolved stock lines), the misidentified lines and the carried-over tickers the price check refuted, the ETFs with the most unresolved stock weight and those with the most private holdings' weight, and the selection's summary. `scripts/debug_unresolved_lines.py` lists the lines behind both; `scripts/debug_holding_price_check.py` reports the price check on the stored lines.

### 3. Large-cap screener

`modules/cron/screener.py` – the daily run days, after holdings collection

The investable large caps come from the FMP company screener, from the lowest benchmark cutoff × 0.8 (the cutoffs are market-relative – [Index funds and size breakpoints](#index-funds-and-size-breakpoints); about $5.9B in September 2026: International's $7.4B × 0.8 – a company's whole cap is at least its float cap, so every company that can pass is screened). Every day its listings are registered in the `ticker` table alongside the ETF holdings' (step 2), so the ticker maintenance (step 4) covers everything the generators use; on the generation day the screen is also stored for the screened companies (step 5).

1. The FMP company screener is paged through once per exchange: NYSE, NASDAQ, AMEX, CBOE, TSX, LSE and 47 other international exchanges (Japan, Germany, Hong Kong, Australia, Switzerland, France, China, India, Taiwan and its OTC market, Korea and KOSDAQ, the Nordics, Greece, the Gulf, Indonesia, Chile, Central Europe, …) – every market the index funds hold large companies in where FMP's screener has the exchange (it has none for Abu Dhabi, the Philippines or Peru). Until December 2026 the second row of these markets wasn't screened, and their companies – Emirates NBD, QNB, Bank Rakyat, the Greek banks, Cboe – were in no benchmark. Kuwait is quoted in fils (thousandths of a dinar), its market caps in dinars, like London's pence. FMP compares `marketCapMoreThan` against each listing's **local-currency** market cap, so the USD threshold is first converted into the exchange's currency at the latest FX rate (an exchange with no known currency is skipped). The log shows each exchange's local threshold and smallest company returned, in USD. FMP's own "actively trading" filter isn't used – it drops Energy Transfer and Dillard's; a listing FMP calls inactive (~10%, mostly long gone: Pioneer, VMware, Twitter) is kept only when it's a valid ticker of ours, i.e. one whose daily prices still show trading ([Registration](#registration)).
2. The screener returns **listings, not companies**, with the whole company's cap on most of them – foreign lines, depositary receipts, even preferred shares and notes. A company should enter through its **home-market ordinary listing**, so every line is classified:
   - preferred, note, warrant, unit and participation-certificate lines are skipped (Bank of America's cap on a Merrill Lynch note, Corteva's on an EIDP preferred);
   - LSE International Order Book lines (`0Q16`, mirrors of foreign securities carrying the issuer's home-market data) are skipped;
   - `home` – a line in the domicile's home market (as ranked in [Share-class consolidation](#share-class-consolidation-master-tickers)), on a US exchange, or anywhere for a company domiciled where no exchange is screened (Bermuda, Cayman, Jersey, …);
   - `foreign` – any other line (Exxon on XETRA, Cisco's Canadian DR, Toyota mirrored on LSE), decided in step 5.
3. Each home-market line is registered in the `ticker` table ([Registration](#registration)) – a new one gets its FMP profile at once (currency, ISIN, CIK, so the master sync can link it the same day). On Tuesday, Thursday, Friday and Saturday that's all – about a minute.
4. **On the generation day** (and when run by hand), every line is also stored in `screener_listing` with its type and quote (market cap and price, in local currency), dated at the latest completed trading day – Tuesday's close for a Wednesday generation. The ticker maintenance (step 4) then values the screen's registered lines along with the ETF holdings' tickers, with the quote's share count as the glitch filter's reference; about 900 of the ~2,480 home-market lines aren't held by any ETF, which is why the screen is valued weekly. Foreign lines are only stored: about 490 a week, nearly all of them other listings of companies already in.

### 4. Ticker maintenance

`service_cron.py`, with the [ticker utilities](#ticker-utilities) – every day but Monday

The holdings (step 2) and the screener (step 3) register the tickers they read; this step keeps every ticker correct and current by running the ticker utilities over all of them:

- **The daily run days**, after the screener: [Profile refresh](#profile-refresh) → [Prices and market caps](#prices-and-market-caps) (every ticker in an ETF's recent holdings, plus the stored screen's lines on the generation day, when tickers flagged on a mismatch are also checked again) → [Share-class consolidation](#share-class-consolidation-master-tickers) → [Style](#style-value--growth) assignment for companies without one.
- **The weekly day**: the style reference ETFs' holdings are read from FMP (`modules/cron/categorize_downloader.py` – the reference data of [Style](#style-value--growth)), then every company's [ESG](#esg-qualification) data is refreshed.

So by the time the generation day's steps run, every listing they can use has a current profile, a validated value for the day, its company and a style.

### 5. Screened companies

`modules/cron/company_builder.py` – the generation day, after its daily run

Turns the stored screen (the latest on or before today) into one row per company, using the companies as the master sync left them (step 4, [Share-class consolidation](#share-class-consolidation-master-tickers)):

0. **Home lines the screener left unregistered** – their ticker was flagged invalid when the screener registered them. On the generation day the screener runs before the valuation pass revalidates the flagged tickers, so a ticker cleared minutes later used to stay out of the screen: Devon, QXO, Vivmark and Orkla were in no benchmark on 1 December 2026. Each is attached to its ticker when that is valid now and valued for the screen date; one still invalid is listed in the email (the company is then in the benchmarks only through another valid listing).
1. **Home-market lines**, each at its latest validated market cap on the screen date or up to 5 days before – a market closed that day keeps its last close (all of JPX on a Japanese holiday). A listing without one (withheld all week) or flagged invalid is left out, and so is a note or preferred line by its current data – FMP reports no equity float for it (`ticker.free_float` = 0, see [Free float](#free-float)) or its FMP name is cut after a coupon ("TransCanada PipeLines Limited 6"). A company screened only through such a line – Algonquin through its notes `AQNB`, whose FMP cap is the note's price × Algonquin's shares (about $19B against a real $4B), Brookfield Renewable through `BEPI`, Santander UK through its preference shares – is left out.
2. **Foreign lines** are admitted only when they duplicate no company already in – not a listing of one, no shared ISIN, no matching company name of the same domicile – are quoted in their exchange's currency, and don't carry a US ISIN: a US-issued security traded abroad mirrors one traded in the US (`PCG6` in Frankfurt is Pacific Gas & Electric's preferred `PCG-PA`, carrying PG&E's whole cap under another name); a company's own US line comes in as a home line. Nor is a depositary receipt: a receipt abroad always mirrors a company listed at home – Singapore's receipts of Thai companies (Delta Electronics (Thailand)'s `TDED`, under the whole company's $67B; Kasikornbank's, in the benchmark next to its Bangkok line until December 2026) aren't matched to their Bangkok line by name or ISIN, and Anthropic's Canadian receipt stood in for its invalid NASDAQ line. What's left is a company listed only outside its domicile (dsm-firmenich in Amsterdam, Prada in Hong Kong); those lines are registered as in step 3 and valued as in [Prices and market caps](#prices-and-market-caps). A foreign line is also checked against the home lines **left out** in 1 (flagged invalid, no validated value): a company whose home line drops out isn't replaced by a mirror – Meta's NASDAQ line was flagged invalid in November 2026 and its Canadian receipt `META.TO` entered the International benchmark at the receipts' own $53B. Such lines are listed in the email ("their company's home line was left out"); the company is in no benchmark that week, and best ideas impute its weight (step 7).
3. **One row per company** – represented by its master, at its company market cap (`ticker.company_market_cap`, else the listing's own value), with its `ticker.region`.
4. **Duplicate guard** – drops any company the sync failed to merge (same evidence as [Share-class consolidation](#share-class-consolidation-master-tickers), plus a matching name for a company not anchored in its home market), keeping home-market companies first, across both regions.

The result is stored in `screener_company` for the screen date. No market-cap floor is applied here – each benchmark applies its own (step 6). Every skip and drop is logged and counted in the admin email; the sim prep report lists them.

### 6. Benchmark generation

`modules/cron/benchmark_generator.py` – the generation day, after the company builder

Forms every enabled benchmark of the `benchmark` table from the latest stored screened companies. Each row specifies which companies it holds:

| Benchmark | `region` | `cap_type` | `style_type` | `market_coverage` | Cutoff (Sep 2026) |
|-----------|----------|------------|--------------|-------------------|-------------------|
| US Large Cap Blend | `US` | `large` | `blend` | 0.93 – the Russell 1000's share of the market | ~$10.1B (~720 companies) |
| US Large Cap Value | `US` | `large` | `value` | 0.93 | the same cutoff: the blend's value companies |
| US Large Cap Growth | `US` | `large` | `growth` | 0.93 | the same cutoff: the blend's growth companies |
| Intl Large Cap Blend | `International` | `large` | `blend` | 0.80 – the mid point of MSCI / FTSE's large (70%) and large + mid (85%) | ~$7.4B |
| Intl Large Cap Developed | `International` | `large` | `blend`, `market_class` `developed` | 0.80 | the same cutoff: the blend's developed-market companies |
| Intl Large Cap Emerging | `International` | `large` | `blend`, `market_class` `emerging` | 0.80 | the same cutoff: the blend's emerging-market companies |

**The US value / growth split.** US Large Cap Value and Growth have the blend's region, cap type and `market_coverage`, so they hold exactly the blend's companies of each style (a company of neither style – `blend` or unknown, ~0.1% of the weight – is in the blend only), each re-weighted to 100%. Each company goes wholly to one side, by its `ticker.style_type` ([Style](#style-value--growth)). They don't change which benchmark an ETF links to (its region's blend); they're used by its market best ideas (`market_split`, [Best ideas](#7-best-ideas)). International has no style split: none of the style reference ETFs is international, and a third of its benchmark has no style.

**The International developed / emerging split** (migration 25, November 2026). Intl Large Cap Developed and Emerging have the blend's region, cap type, style and `market_coverage` and a `market_class`, so they hold exactly the blend's companies of each market (a company of neither – frontier markets, 5 of 1,711 – is in the blend only). Each company goes wholly to one side, by its `ticker.market_class` – FTSE's view, the index family behind VEA and VWO (Korea and Poland developed; [Company market cap and region](#ticker-utilities)). The International blend is ~35% emerging by whole cap (26.5% float-adjusted, 10 Nov 2026): against the blend alone, an emerging-markets fund's best ideas were simply the largest emerging-market stocks – its regional allocation, not its picks – which is why the selection kept emerging-market funds out until the split came in. As with value / growth, the ETF itself needs no market: each holding is measured against its own market's benchmark.

The large-cap line is **relative to the market**, not a fixed amount: a benchmark's cutoff is its market's breakpoint at its `market_coverage` – the float cap at which the market's largest companies make up that share of its total float cap, per the index funds' latest snapshot ([Index funds and size breakpoints](#index-funds-and-size-breakpoints)). A benchmark holds the screened companies of its `region` whose **whole company cap** reaches the cutoff with at least **10% floating** (`ticker.float_factor`; no factor known passes) – the S&P / Russell way: membership on the whole cap, a minimum float – of its `style_type` (`blend`/`core`: any style; `value`/`growth`: the company's `ticker.style_type`) and of its `market_class` (none: any; `developed`/`emerging`: the company's `ticker.market_class`). Each is weighted by the **whole company's** market cap (`weight = market cap / total`) – the size managers look at. The snapshot is stored in `benchmark_holding`, dated at the companies' screen date – Tuesday's close for a Wednesday generation (a re-run replaces it); the cron email shows each benchmark's cutoff. An empty benchmark fails the run.

#### The market split

`modules/cron/market_split.py` – the generation day, after the benchmarks; quarterly

A fund whose strategy says `"split": "market"` (region, style, or both) or `"international": "market"` divides its holdings by the market's own weights, measured on **these benchmarks** – the same ones its best ideas are measured against:

| Split | Parts | Measured on |
|-------|-------|-------------|
| `region` | US / International | US Large Cap Blend vs Intl Large Cap Blend |
| `style` | growth / value (US only) | US Large Cap Growth vs US Large Cap Value |
| `market` | developed / emerging (International only) | Intl Large Cap Developed vs Intl Large Cap Emerging |

Each part's share is its benchmark's **float-adjusted** total – each company's whole cap × its float factor (capped at 1, unknown counts in full, read through the company's current master), summed – over the split's total. Float-adjusted, as the index providers weight their indexes: on the whole caps the benchmarks are weighted by, International counts its state-, family- and cross-held shares in full (US 57.9% whole vs 65.0% float, 10 Nov 2026); value / growth barely moves (57.5% growth either way). The float factors are today's (no history is kept).

It's **recalculated quarterly**: the cron calls it on every generation day, and only the first one of a calendar quarter with no split stored for it recalculates (from that day's snapshots); the others keep it. Stored in `benchmark_split` (one row per date, split and part: benchmark, companies, float-adjusted total, weight). A fund reads the split in force on its rebalancing date – the latest on or before it, else the earliest (the simulation and the replay before the first). The cron email shows the split in force and whether it was recalculated; a failure keeps the split in force. `scripts/current_market_split.py` recalculates it by hand when none is stored for the latest snapshot's quarter (`--force`: always).

| Date | US / International | Growth / value (US) | Developed / emerging (International) |
|------|--------------------|---------------------|--------------------------------------|
| 10 Nov 2026 (production, the first) | 65.0% / 35.0% | 57.5% / 42.5% | 73.5% / 26.5% |

How a fund uses it, and how a new split is reached without forced sales: [Fund holdings formation](#8-fund-holdings-formation).

### 7. Best ideas

`modules/cron/best_ideas_generator.py` – the generation day

A manager's best ideas are the stocks they hold at a **higher weight than the market would**. For each active ETF:

1. **Holdings** – the latest holdings dated in the last 7 days (the selection's holdings-date limit), with duplicate lines summed or quarantined ([Registration](#registration)).
2. **Market caps** – for each holding, the latest market cap within 5 days of the holdings date. Holdings without one are reported as stale. If fewer than **90%** of the holdings have a market cap, the ETF is skipped for the week and reported.
3. **Company level** – siblings are folded into their master and the ETF's exposure across share classes is summed.
4. **Active weight** for each company:

   ```
   etf_weight       = company's market value in the ETF / ETF total market value
   benchmark_weight = company's weight in the reference benchmark
   delta            = etf_weight − benchmark_weight
   ```

   Two references are used, and both results are stored in `best_idea` with a `benchmark_mode` (a fund picks one – its strategy's `benchmark`):

   | Mode | benchmark_weight | When |
   |------|------------------|------|
   | `self` | the company's market cap ÷ total market cap of the ETF's own holdings (what the ETF would look like if it were market-cap weighted) | always |
   | `market_split` (the market, `best_idea.MODE_MARKET`; `full_value_growth_split` until migration 25) | the company's weight in **the benchmark of its own part** where the ETF's region's blend is split: US by style – a value company against US Large Cap Value, a growth company against US Large Cap Growth; International by market – a developed company against Intl Large Cap Developed, an emerging one against Intl Large Cap Emerging (a company of neither against the blend), all the ETF's deltas then ranked together. Without a split its weight in the region's blend (step 6). 0 if not in it – unless it should be (below) | only when the ETF has a `benchmark_id` |

   **A company missing from its benchmark** that meets the benchmark's own membership rule – its whole cap at or above the region's large-cap cutoff at the snapshot date, at least 10% floating (`index_funds.passes_large`, as step 6) – isn't given 0: it's a data fault (its home listing flagged invalid or unvalued that week), and 0 would make it every holder's top idea (Meta, 2 December 2026: 119 ETFs, bought by fund 11). It gets the weight it would have had in the benchmark of its own part: its cap ÷ (that snapshot's total cap + its cap) (`UniverseWeights.impute`), and is reported (below). A company below the cutoff or with too little float keeps 0, as the benchmark leaves it out by design.

   The blend-only mode (`full_universe`) was dropped by decision (Nov 2026): the market is measured one way, and the fund's own style setting (filter or split) only decides what it buys – the company's style picks its benchmark. Its old `best_idea` rows are left in place, unread. The market mode needs no style for the ETF itself – a value fund's growth holdings are simply measured against the growth benchmark, where a large company weighs more than in the blend, so a value fund's out-of-style megacap (PVAL's Microsoft) no longer tops its best ideas. Funds that hold a mix are measured against both benchmarks at full strength, which ranks their largest holdings a little lower than against the blend (value ones more, ×2.3 vs ×1.75 the blend weight) – accepted by decision. The same goes for International: an emerging-markets fund is measured against the emerging benchmark, a developed one against the developed benchmark, a fund holding both against each. A split is used when it's complete and its snapshots are dated as the blend's (they're formed together); otherwise the blend alone, with a notice.

5. **Selection** – companies with a positive delta, ranked from highest delta down. A delta above **20%** is treated as abnormal and dropped. A company of **another region than the ETF's** (a US fund's TSMC, Shell or Brookfield – `ticker.region`, [Company market cap and region](#ticker-utilities)) keeps its weights but is never a best idea, in every mode: a fund only takes companies of its region from ETFs of its region ([Fund holdings formation](#8-fund-holdings-formation)), so such an idea could never be bought and would only push a usable one out of the ETF's top 10 (a fund with no region – none today – would lose these ideas). The same goes for a company with **no listing on an exchange the screener covers** (`config.Screener.SCREENER_EXCHANGES` – only OTC receipts or unscreened markets: ICTS and the Philippine banks, Moscow lines, Luckin; `ticker.fetch_unscreened_companies`, the `unscreened` column, by decision Dec 2026): it can never be in a benchmark, so its benchmark weight is never measured (no imputed weight, no data alert), its prices come from thin OTC lines, and a fund could only buy the OTC line. So is a company whose **share count is unconfirmed** – its live quote and stored history 1.5-fold or more apart with nothing to settle which is right ([Share-count check](#share-count-check), the `unconfirmed` column, by decision Dec 2026): its cap and benchmark weight could be off by that much. The top **10** per ETF are stored, with their rank.

   **A Global ETF is measured as two parts** (`best_ideas_generator.parts_of`): its holdings of US companies and of International companies (by company `region`; a company of no region is in neither), each passed through steps 1–5 as an ETF of that region holding only them – its weights rescaled to 100% of the part, the part's region's benchmark (the US value / growth split, the International developed / emerging split) and self weights within the part, the coverage check per part, and **its own top 10**. Both parts are stored together under the ETF (`best_idea.part` = `US` / `International`, NULL for a regional ETF; migration 23), and `best_idea.fetch_all_as_df`'s `etf_region` is the part's, so the funds take each part as an ETF of its region (step 8): a Global ETF scores once in each region. One measure of the whole fund would skew it three ways: its region allocation would move every stock's delta (a fund 5 points under the US makes every US holding less overweight); the US style benchmarks weigh a large company 1.75–2.3× its blend weight, so US deltas would come out smaller and International holdings would crowd the top 10; and one top 10 spread over both regions would score at lower ranks than a regional ETF's list. Tested on dev as of 2026-09-30 (17 Global ETFs passing): fund 11's US holdings changed 2 of 32, its International 5 of 18, the Global parts giving 7% of the US holdings' points and 35% of the International ones' (15 Global ETFs beside 33 International).

Problems (no recent download, stale holdings, quarantined duplicates, insufficient coverage, errors) are recorded in `batch_run_log`. The admin email has a table of the ETFs: holdings date, holdings priced out of all, best ideas stored in each mode, and their problems in short.

**Data alerts** (`best_ideas_generator.data_alerts`) – symptoms of bad data in the market best ideas, whatever caused them, listed first in the section (and counted in the email's subject; also logged):
- a company whose benchmark weight was imputed (above);
- a company 5 or more ETFs name a best idea at benchmark weight 0 (`config.BestIdeas.ZERO_WEIGHT_ALERT_ETFS`) – below the cutoff or too little float, by design, but worth a look when a fund could take it;
- a company whose number of ETFs naming it moved 3-fold **and** by 10 or more against the previous cycle (`APPEARANCE_ALERT_FACTOR`, `APPEARANCE_ALERT_MIN_CHANGE`) – each ETF's latest best ideas before these (within 21 days), over the ETFs in both cycles, companies through their current master, both directions (Meta: 11 ETFs the week before, 119 under its XETRA line).

**Only alerts on companies that can enter or leave a fund are reported** (`keep_alerts_for`, by decision Dec 2026): a company eligible for a fund this run – its filters passed and scored (`model_fund.FundChangesResult.candidates`) – or one a fund holds; so the section is written after the funds update. SpaceX (4% float, under the large-cap minimum) is named a best idea by 23 ETFs at weight 0, but no current fund can buy it, so it isn't reported. An alert on a company a fund holds starts "HELD by <fund>" and comes first. Then, before the funds update, the funds' holdings are checked as in the [pre-generation check](#11-pre-generation-check), and after it every buy and sell the funds made is checked the same way (`pre_generation.change_issues`: the company's data problems or a data alert on it); each finding gets a section of its own ("Fund changes – N on faulty data"). Nothing is held back: the alerts are for the manager to act on, and the check the day before is there to give them time.

### 8. Fund holdings formation

`modules/cron/funds_update.py`, `modules/calc/model_fund.py` – the generation day, after best ideas

Each fund is defined by a JSON **strategy**, for example:

```json
{
  "holdings": 30,
  "allocation": "market_cap",
  "benchmark": "market_split",
  "cap":    { "name": "large" },
  "style":  { "name": "blend", "value": 50, "growth": 50 },
  "region": { "name": "Global", "split": "market", "international": "market" },
  "provider_etfs": [12, 15, 87],
  "esg_only": false,
  "rank_points": [512, 256, 128, 64, 32, 16, 8, 4, 2, 1],
  "recalc_frequency_days": 7
}
```

A setting left out of a fund's strategy takes its default from `config.FundStrategy` in `modules/config.py` (`allocation_rebalance`, `esg_only`, `rank_points`, `benchmark`, `recalc_frequency_days`).

| Field | Meaning |
|-------|---------|
| `holdings` | number of stocks in the fund |
| `allocation` | `market_cap` or equal weighting (any other value) |
| `benchmark` | which best ideas to use: `market_split` (default – the market: US companies against the value or growth benchmark of their own style, International ones against the developed or emerging benchmark of their own market) or `self` (each ETF's own holdings, market-cap weighted) |
| `cap.name` | `large` (the company passes its region's full-universe benchmark cutoff – step 6), `mid_small` (it doesn't), or anything else for no filter |
| `style` | `value`, `growth`, or `blend`/`core` for no filter. A `blend` with `value`/`growth` percentages fills those shares of every region's holdings from each style separately; `"split": "market"` (instead of the percentages) takes them from the [market split](#the-market-split) – US buckets only, International has no style split. |
| `region` | `US`, `International`, or `Global` with a `split`: `"market"` (the [market split](#the-market-split): US / International by the float-adjusted totals of our blend benchmarks, recalculated quarterly) or fixed `US`/`International` percentages (exactly these keys — any other key is rejected); omitted = no filter. `international`: the International holdings (of a split, or of an `International` fund) divided by market – `"market"` (the [market split](#the-market-split): developed / emerging by the float-adjusted totals of the International developed and emerging benchmarks) or fixed `developed`/`emerging` percentages; omitted = one International bucket |
| `provider_etfs` | limit to these ETFs' ideas (empty = all ETFs) |
| `exchanges` | limit to stocks on these exchanges |
| `esg_only` | only ESG-qualified companies |
| `rank_points` | the points a company earns from each ETF for its rank there (rank 1 first; ranks beyond the list earn none), positive and non-increasing; default `[512, 256, 128, 64, 32, 16, 8, 4, 2, 1]` – each rank half the one above, over all ten best ideas |
| `recalc_frequency_days` | the fund is skipped until this many days have passed since its last recalculation, counted from week to week (Monday to Monday – a generation moved around a holiday mustn't make a weekly fund skip the next week: Thursday to the next Wednesday is 6 days); also its look-back: each ETF's latest best ideas within that many days, every ETF counting equally |

**Building the candidate list.** Each ETF's latest best ideas within the fund's look-back (`recalc_frequency_days`) are filtered by the strategy. Every ETF counts equally whatever the date of its holdings file – a newer file doesn't override another ETF's view of a company:

- **Region** – `US` takes ideas from US ETFs (and Global ETFs' US parts) in companies whose `ticker.region` is `US`; `International` takes ideas from international ETFs (and Global ETFs' International parts) in companies whose region is `International` (region = primary listing, see [Share-class consolidation](#share-class-consolidation-master-tickers)). With a split, the international list is built first and those companies are excluded from the US list. With `"split": "market"` the percentages are the [market split](#the-market-split) in force on the rebalancing date. With `international`, the International list is divided into a developed and an emerging bucket (by `ticker.market_class`; a company of neither is in neither), an emerging bucket short of ideas leaving its places to developed. With a style split, each region (US only for the market split) – each market of it – is divided again into a growth and a value bucket, each with its own target, top list and cutoff score.
- **Cap** – large is the benchmark's rule (step 6): the company's cap on the date against its region's cutoff for that date, with at least 10% floating. For a `large` fund, a stock that has fallen below the cutoff is still allowed *only if the fund already holds it*, so it isn't sold for that reason alone; it can never be a new buy.
- **Style, exchanges, ESG** as configured.

The candidates are then combined per company into a **score** (`model_fund._filter_and_aggregate`): each ETF gives it the `rank_points` of its rank there (each ETF once, at its best rank), summed across the ETFs – rank 1 with one manager (512) equals rank 2 with two (2 × 256) or rank 4 with eight, so breadth of agreement counts as much as the strength of one manager's view, and marginal delta differences between ranks matter less. Alongside: its best rank, the number of ETFs scoring it (**appearances**), its highest delta and the ETF with it (the **source ETF**). Companies scoring 0 are left out. They're ordered by score, then appearances, then delta. Each **bucket** – a region of a split, a market of International with `international`, and a style of a `blend` with percentages – is ordered on its own, and its **ideal** holdings are its top N, N being its share of the holdings (33 / 17 for a 50-holding Global fund on the market split of Nov 2026: 65.0% of 50 = 32.5, rounded half up).

**Changes to the previous holdings** – **two-week smoothing**, the only sell rule, for every fund (by decision, Dec 2026; `model_fund.Bucket.keeps`):

- Each bucket's **top list** is its first N ideas in score order and its **cutoff score** the score of the N-th (its last one when there are fewer). A current holding is **kept** while it is on its bucket's top list, or while the **average of its score today and at the previous recalculation** (its stored `fund_holding.score`; none counts as 0) is at least the cutoff score. For a weekly fund that's this week's and last week's score: a holding that slips below the cutoff for one week – often one manager reshuffling its ten best ideas – is carried by the week before, while one whose support has really fallen fails the average within a week or two. If the 33rd US idea scores 2,000, a held US company scoring 1,800 this week and 2,300 last week averages 2,050 and is kept; 1,800 after 1,900 averages 1,850 and is sold. One-sided: only sells are smoothed – buys take today's ideal list, so new ideas enter as quickly as before.
- **By decision, Dec 2026**, smoothing replaced the keep score (`keep_score`: kept while the score was at least a fixed or weekly-alternating share of the cutoff score, which had itself replaced the rank buffer `keep_buffer`, the score margin `keep_margin` and the staggered halves `staggered` in migration 27) – migration 29 dropped the setting. Background: the rebalancing study (`.output/rebalancing_study/`, a US replay of March–October 2026, stages 25–28: smoothing against weekly reviews, staggered halves, the keep score, two strikes, a replacement hurdle and a vote on the managers' share trading).
- A current holding no longer scored at all is **sold** ("No longer a best idea"); one scored but neither on its top list nor averaging the cutoff score over the two recalculations is **sold** ("Below the cutoff score over two weeks").
- Free places are filled from the bucket's ideal list in score order (**buys**), each bucket's from its own list (`model_fund._select_region_buckets`): its target less the holdings it kept, so a sold International holding is replaced by an International idea and the split stays exact. A kept holding is never sold to make room for a higher score: a newcomer rising into the top N replaces the bucket's lowest holding once that holding fails the two-week average. A bucket short of ideas isn't made up from another. When a new quarterly [market split](#the-market-split) moves the targets, the cutoff score moves with them: the bucket above its new target sells its holdings that fail the two-week average against the new cutoff score and buys nothing until it is down to its target, and the freed places go to the bucket below its target.
- Kept holdings carry the day's score, best rank, max delta and source ETF.
- If no ideal holdings can be found, the previous holdings are carried over unchanged.

**Weighting.**

- **Equal**: `1 / number of holdings`.
- **Market cap**: weights are proportional to the *square root* of market cap, so a company 100× bigger gets 10× the weight rather than 100×. Each holding is then capped at **10%** and floored at **1%**, with the difference spread across the other holdings in proportion to their weights.

The result is stored in `fund_holding` (the holdings, with best rank, score, source ETF, max delta and weight) and `fund_holding_change` (the buys and sells, with score, reasons, appearances and contributing ETFs).

### 9. Fund analysis snapshot

Every time a fund is recalculated, `fund_analysis` stores the full calculation behind it: for every ETF the fund could draw on (a Global ETF's parts the fund uses, each company row with its `part`), every company's market cap, whether a master was used, ETF weight, benchmark weight, delta, rank, and why it did or didn't become a best idea (`best_idea`, `other_region`, `unscreened`, `unconfirmed`, `delta<=0`, `delta>limit`, `beyond_top_N`, `no_market_cap`, `quarantined`). It is recomputed with the same functions as step 7 and cross-checked against the stored best ideas.

`scripts/report_fund_methodology.py` turns this into a readable export (see [Scripts](#scripts)).

### 10. Logging and notifications

- **`log`** table – status, notice and error messages from every stage.
- **`batch_run`** / **`batch_run_log`** – one row per stage run (start/end time) and the problems found during it.
- **Email** (Mailgun) – a summary to the admins when the cron completes, and an alert when a stage fails, naming the stage and the error. The summary is written to be read on a phone (`modules/core/text_format.py`): one section per step – a title line, then one short `- ` bullet per fact, and tables – with a line between the sections and a lighter one between the funds. It's sent as HTML, with the same text as the plain-text part (where those lines are `=============` and `-------------`): a phone shows plain text in a proportional font, where a table's columns don't line up. The index funds section gives only the breakpoints the benchmarks use; best ideas a table of the ETFs; each fund a table of its buys, of its sells (score, rank, appearances, symbol, name) and of its holdings (percent, symbol, name). The free float isn't in it (`scripts/current_float_factors.py` reports it). On the first of each month a separate email reminds the admins to update the [SEC active ETF list](#sec-active-etf-list) by hand. On the day before the generation day the [pre-generation check](#11-pre-generation-check) sends its own email. When the generation day finds data alerts or holdings issues (steps 7–8), the summary's subject says how many ("Best Ideas Cron Completed - 3 data alert(s)").

### 11. Pre-generation check

`modules/cron/pre_generation.py` – the day before the generation day (`schedule.is_generation_eve`: Tuesday for a Wednesday generation, moving with it), after that day's daily run

Bad data the funds would trade on, found a day early so the manager can fix it first. Nothing is stored:

1. **The funds' holdings** (`holding_issues`) – every company an active fund holds (its latest `fund_holding`), read through its current master:
   - a listing of it flagged invalid that matters – the one held, the company's master, any flagged on a price / market cap mismatch, or one outside the company's group that shares its ISIN (an invalid listing leaves the master sync: Meta's NASDAQ line). A secondary line no longer trading (an OTC mirror, an old symbol) is routine and not listed;
   - held under a listing that is now another company's sibling;
   - no market cap for 5 days (`config.PreGeneration.STALE_VALUE_DAYS`);
   - missing from its region's latest stored benchmark though it meets the large-cap rule;
   - its share count unconfirmed in the latest [share-count check](#share-count-check) – left out of best ideas, so it would be sold;
   - a region the fund no longer takes.
2. **A best ideas dry run** (`best_ideas_generator.run(store=False)`) – today's holdings against the latest stored benchmarks (last week's), with step 7's data alerts; the rows are kept in memory (`RunStats.rows`). The alerts are kept only for companies that can enter or leave a fund, as in step 7, from the preview's candidates (3).
3. **A preview of tomorrow's fund changes** (`preview`) – every active fund due the next day recalculated in memory for that day (`funds_update.compute_fund`, the funds update without its storage) from the stored best ideas plus the dry run's (`build_shared_context(..., extra_rows)`, which replace any stored rows of the same ETF, date and mode – `best_idea.rows_as_df` gives them the stored rows' attributes). **Every company it would buy or sell** is checked (`change_issues`): the company checks of 1 (`company_problems`) or a data alert on it from 2. A change on faulty data is listed first in the email ("Tomorrow's fund changes (preview) – N on faulty data": BUY / SELL, the company, the sell's reason, each problem), and the whole preview follows (every buy and sell per fund).

The email's subject reads "ACTION NEEDED before Wed 09 Dec: N data issue(s) found", or "all clear". For each issue the manager decides whether it's real or the data's fault, and fixes the latter before the run – a listing wrongly flagged invalid (Meta's NASDAQ line on 26 November 2026: FMP's history jumped to 2.95B shares while its quote and financials stayed at 2.55B – now caught by the share-count arbitration, [Prices and market caps](#prices-and-market-caps)), a share count, a company link. On the generation day itself the holdings are checked again after the best ideas, and the funds' actual buys and sells after the funds update (step 7). The preview is the next day's run but for a day's newer holdings, so a change can still differ.

---

## Ticker utilities

`modules/ticker/` – the stages a ticker goes through. The holdings (step 2) and the large-cap screener (step 3) bring listings in; these utilities register them, fix what's wrong with them and keep them current, so every later step works from correct company data. The pipeline steps use them – mostly the ticker maintenance (step 4) – and so do the simulation and the maintenance scripts.

They usually run in this order, each building on the one before:

1. [Registration](#registration) – as the holdings and the screen are read: which ticker a line is.
2. [Profile refresh](#profile-refresh) – identifiers, currency and validity, so the values are taken in the right currency and skip tickers that are no longer valid.
3. [Prices and market caps](#prices-and-market-caps) – one validated value per ticker in use for the day.
4. [Share-class consolidation](#share-class-consolidation-master-tickers) – which listings are one company, and its market cap and region (from the values).
5. [Style](#style-value--growth) – value or growth, per company (after the grouping, so a new listing isn't classified on its own).
6. [ESG](#esg-qualification) – weekly, per company.
7. [Index funds and size breakpoints](#index-funds-and-size-breakpoints) – weekly (the generation day, before the free float): the index funds' holdings and where the market's size lines fall.
8. [Free float](#free-float) – weekly (the generation day, before the company builder), per listing and per company.
9. [Share-count check](#share-count-check) – weekly (the generation day, after the free float): each screened company's quote against its stored history.

| Utility | Module | Used by |
|---------|--------|---------|
| Registration | `resolver.py` (holdings), `modules/cron/screener.py::register_listings` (screen) | steps 2, 3 and 5 (foreign lines) |
| Profile refresh | `refresh.py` | step 4, `sim_prep_data.py`, `data_fill_ticker_profile.py` |
| Prices and market caps | `valuation.py` (which tickers, once each), `pricing.py` (validation, glitches, USD) | step 4, step 5 (foreign lines), `sim_prep_data.py`, `current_ticker_values.py` |
| Share-class consolidation | `master.py`, `company.py` (primary listing), `identity.py` (same-company evidence) | step 4, `sim_prep_data.py`, `data_fill_master_tickers.py` |
| Style | `style.py`, `modules/calc/classification.py` | step 4, `current_categorize_tickers.py` |
| ESG | `esg.py`, `modules/calc/esg.py` | step 4 (the weekly day), registration of a new ticker |
| Index funds and size breakpoints | `index_funds.py` | The generation day, before the free float (`current_index_funds.py`); read by the free float, the screener (step 3), benchmarks (step 6), the funds' cap filter (step 8), the sim, the SEC ETF profiles |
| Free float | `free_float.py` | The generation day, before step 5, `sim_prep_data.py`, `current_float_factors.py` |
| Share-count check | `share_check.py` (SEC counts: `modules/sec/share_counts.py`) | The generation day, before step 5, `current_share_check.py`; read by best ideas (step 7) and the pre-generation check |

### Registration

`modules/ticker/resolver.py` (holding lines), `modules/cron/screener.py::register_listings` (screener lines)

Each holding line FMP lists (step 2, and the style reference ETFs' – [Style](#style-value--growth)) is matched to a company using the FinancialModelingPrep (FMP) API (`TickerResolver.resolve_fmp_line`):

- by its **symbol**, which is already FMP's – when that symbol's FMP profile is the line's security: the ISIN (else the CUSIP) agrees, or, with neither to compare, the names match (a fund's symbol can be another company's: FAB is First Abu Dhabi Bank in a fund's holdings and a First Trust fund on FMP);
- else by its **ISIN** (FMP's ISIN search, then the profile);
- else by its **name** (FMP name search, on the line's name as its company's – `util.holding_line_name`), accepting a candidate only with a verified name match.

  A name match requires every meaningful word of the shorter name to match the longer one and cover more than half of it (legal suffixes such as *Inc*, *PLC*, *Holdings* are ignored). A single shared word is never enough – loose matching would otherwise map unrelated holdings onto the same ticker. Of the matching candidates, those with exactly the same words come first, then FMP's order with OTC / order-book lines last, and up to 3 (`config.Resolver.NAME_CANDIDATES`) are tried in turn until one is valid – FMP's first answer is often a dead line (Unilever's `UNLYD`, Lenovo's `LEN.SW`).

When a profile is found, the ticker is inserted or updated with its identifiers (ISIN, CUSIP, CIK), name, exchange, sector, industry, country and currency. It's **marked invalid** (and ignored from then on) when it is crypto, has no company name or market cap, FMP flags it as an ETF (`ETF`) or a fund (`Fund`), or it no longer trades (`Not actively trading`). Funds go by FMP's own flags (`isEtf` / `isFund`), never by name – Northern Trust, Digital Realty Trust and Nippon Building Fund are companies. FMP's actively-trading flag is wrong for some (Energy Transfer, Dillard's), so a listing FMP calls inactive is marked invalid only when FMP's daily prices show no volume in the last 10 days (a frozen quote after a delisting has none). Name searches skip candidates named as an ETF or index, a pre-filter only – the profile decides. New tickers get their ESG data straight away ([ESG](#esg-qualification)).

Results are cached for the duration of a run, so a stock held by many ETFs costs one lookup.

The screener registers its lines by exchange and symbol instead (`screener.register_listings`): a listing already known is used as it is, a new one is added with its FMP profile. Registration stores no value – see [Prices and market caps](#prices-and-market-caps).

**Duplicate lines.** A ticker can still appear on several lines of one ETF on one date. When best ideas are computed, those lines are summed if they all imply the same share price (within 2%) – they are lots of the same security. If the prices disagree, they are most likely different securities that resolved to the same ticker, so all of that ticker's lines are **quarantined** (excluded) and reported.

### Profile refresh

`modules/ticker/refresh.py::refresh_ticker_profiles`

Every day of the ticker maintenance (the daily run days), every ticker whose profile hasn't been checked for a week is refreshed from FMP, 5 at a time (ISIN, CUSIP, CIK, name, sector, industry, country, currency, actively trading, and average daily turnover for the [primary listing](#share-class-consolidation-master-tickers) rule). A field FMP leaves empty keeps its stored value, except the CIK: a profile that gives an ISIN but no CIK clears it (Mahindra's London GDR kept Macy's CIK from old FMP data, which grouped Macy's under Mahindra). A ticker is marked invalid if its profile can't be fetched, turns out to be crypto or a fund/ETF, or is no longer actively trading – the [Registration](#registration) rule (FMP's fund flags; not trading only when its daily prices agree). A ticker that checks out again has its invalid flag cleared. Invalid tickers aren't checked again on their own, except those marked not trading – a state that ends: a listing registered before its first trade (Anthropic's NASDAQ line, the day before its IPO on 19 November 2026; its Canadian receipt stood in for it in the benchmark) or a suspension – which are refreshed with the stale profiles every week, their flag cleared when they trade again (`refresh.RECHECK_REASONS`). After a rule change, `scripts/data_fill_ticker_profile.py --recheck-invalid` checks the ones marked invalid by the old rules (`Fund or ETF` – the name rule that caught "Trust" and "Fund" in company names – and `Not actively trading`), listing every status change. When a ticker's currency changes (or becomes known and differs from its exchange's), its `ticker_value` history since 2026-01-01 is rewritten from FMP converted from the new currency – otherwise every new value would disagree with the stored ones and the ticker would end up marked invalid. Likewise, when any stored market cap is 2.5-fold off what the profile's share count gives at that day's price (a history on a wrong share count throughout has no jump for the glitch filter to catch), the history is rewritten against the profile's share count. A history off the profile's share count by less than that – 1.15- to 2.5-fold on each of its latest 10 values – is checked against a second source: for a US filer's US-dollar listing on a US exchange, its latest 10-Q / 10-K cover page alone ([SEC share counts](#7-share-counts-cover-pages), within 5%; a verified count the SEC backs is kept when the quote moves off it); otherwise FMP's quarterly financials (their weighted-average share count), else – for a company's own row – the [index funds](#free-float): their float shares at least 1.15× the share count of FMP's own history (an index can't hold more than the whole company, so the history is on too few shares) and no more than 15% above the quote's count. The index holds only the float, so it can show a count is too low, never too high – an earlier test compared its float cap with the quote's cap × FMP's free float, in which the share count cancels out (FMP's free float is float shares over the same quote count), and it confirmed Tesla's wrong 3.95B quote against FMP's correct 3.24B history and financials, which then flagged Tesla invalid in Oct 2026. When either agrees with the profile, it's FMP's history that carries the wrong count (Rocket Companies: 3.79B shares against the quote's and financials' 2.82B, putting it at $60B instead of $45B; Omnicom and Devon Energy after their mergers, where the financials still showed the old count and the index funds backed the quote), so the profile's count becomes the ticker's **verified share count** (`ticker.verified_shares`) and the history is rewritten to it. The profile isn't trusted on its own – when the financials and the index side with the history instead (SABESP), nothing changes. A verified count follows the profile while a second source still agrees and is cleared when neither does.

### Prices and market caps

`modules/ticker/valuation.py` (which tickers, once each, in parallel), `modules/ticker/pricing.py` (validation, glitches, USD)

Once a day, in the ticker maintenance, every ticker in use gets its price and market cap for the latest completed trading day stored in `ticker_value` (`pricing.latest_value_date`: before 17:00 New York time that is the previous day, and a weekend steps back to Friday – the date every step stores and reads values under): the valid tickers in each active ETF's latest holdings from the last 7 days (the holdings best ideas can use – the selection's holdings-date limit; about 3,600) and, on the generation day, the registered lines of the stored screen (about 900 more). Each ticker is valued once however many ETFs hold it, 5 in parallel (FMP's rate limit of 200 calls a minute is the bound), and one already valued for the date is skipped. The company builder values the few foreign lines it admits the same way.

FMP's profile endpoint occasionally returns wrong values, so the numbers are taken from FMP's **historical** price and market-cap endpoints and **validated**: the last 21 days fetched now are compared against what we stored before. If any overlapping day differs by more than 0.5% (price) or 1% (market cap), today's value is withheld. If a ticker has gone 5 days without a good value, it's marked invalid with the mismatch details. On the generation day the pass first clears every flag set on a mismatch, so those still in use are checked again under the current rules: a flag doesn't outlive FMP correcting its data, and a ticker still mismatching is flagged again at once (its grace period is long over). Three kinds of mismatch mean our stored values are what's off, and FMP's are taken instead (`pricing.mismatch_kind`, logged):

- **a revision** – every difference within 5%: FMP revised a close after we stored it (usually one day; 38 of the 42 tickers flagged on 1 October 2026 – Gildan, PBF, UBS…). FMP's values replace those days and today's value is stored;
- **another basis** – only the prices or only the market caps differ, by a steady factor (within 6%, an exchange rate's drift over the window) on 5 or more days: market caps stored unconverted from their currency (the Helsinki, Brussels, Dublin, Lisbon and New Zealand listings valued before those exchanges' currencies were known: KBC, Nokia, AB InBev at 14% – the euro – ANZ's and Westpac's NZ lines at 42%), or prices from before a split FMP adjusted for. The whole history is rewritten from FMP;
- **another share count** – only the market caps differ, every price agrees, by a steady factor under 1.15 on any number of days: FMP updated the share count behind its caps after a filing, on the last days compared (Q3 2026 filings: Citigroup 1.70B → 1.84B, Visa 1.91B → 1.72B, GM, M&T, PayPal, Ventas, 77 tickers in all). The security is the right one; the whole history is rewritten from FMP. Before this rule these were flagged invalid – Citigroup's NYSE line was, and its XETRA line became the company's primary listing, making Citigroup International. Larger offsets go to the [share-count verification](#profile-refresh).

When only the market caps differ, steadily, by **1.15-fold or more**, FMP's own other sources decide which history is right before anything is rewritten or withheld (`pricing.arbitrate_share_count`, three FMP calls): its live quote (market cap ÷ price) and its quarterly financials (weighted shares) must both agree, within 5%, with one count and not the other. If they back **ours**, the quote's count becomes the listing's verified share count – FMP's history is repaired to it on every fetch ([below](#prices-and-market-caps)), and the value is stored; if they back **FMP's**, our history is rewritten from it; otherwise the mismatch withholds as before. Meta, November 2026: FMP's history moved from 2.552B to 2.946B shares on 23 November while its quote (2.556B) and financials (2.552B) stayed on ours; the NASDAQ line was flagged invalid, Meta left the benchmarks, and 119 ETFs named it a best idea at weight 0 – with this rule its history is repaired instead.

Anything else – both price and market cap off, or a larger one-off difference (Jefferies 7.8% on one day) – may be FMP's data or another security behind the symbol, and still withholds.

FMP's market-cap **history itself has glitches** – a wrong unit or share count for a day or for months: Compass at 1/100 (pence vs pounds) for two weeks in June 2026, a NYSE line at ×266 every weekend, and a late-July share-count change that put Hyundai Glovis at ×7.7 and Prudential's Hong Kong line at ×10 while fixing Centrica's, SPIE's and Hanwha Ocean's older history. Every history fetch (validation, rebuilds, the sim) therefore cleans the market caps first (`pricing.clean_market_caps`), on a year of context: a market cap doesn't move 3-fold in a day unless its price does (a crash moves both – EyePoint's -67% day is kept), so such jumps split the series into runs. A spike or streak that comes back is a glitch; for a jump that stays, FMP's **current quote** of the listing (market cap ÷ price = its share count; from the screener row, else the profile) decides which side is wrong – values whose implied share count is 2.5-fold off it are the glitch. The quote itself is ignored when the only values it agrees with are a spike or streak that came back (SABESP's profile carries the same wrong share count as an eight-day glitch in August), or when it disagrees with an entire established history; against a new line it wins (Uniper's new XETRA line: every value on 8.7B shares, the quote 416M). A glitch is **repaired** as that day's price × the share count of the nearest good values (or the quote's), so the value stays fresh; when FMP scaled the price as well (≥ 20-fold, pence vs pounds) it is dropped. The profile is only fetched for a series that shows a glitch, a 2-fold move the price didn't make (DuPont's share count went 410M → 137M: exactly 3×), or is new; screened listings use the screener's quote at no cost. A listing with a **verified share count** (see [Profile refresh](#profile-refresh)) has every value of its history's latest run – walking back from the newest value, as long as the implied share count stays within 5% of the newest one – that is 5% or more off it (`config.Pricing.VERIFIED_REPAIR_TOLERANCE` – beyond the run's own band, so on another count) set to that day's price × the verified count first. Not the 1.15-fold of the arbitration above, which measures FMP's history against our stored count: Duolingo's was 15.7% off ours and 14.9% off the quote's, so its count was verified and the history never repaired. The verified count is today's, so an earlier run on another count is a real change and left alone (Devon Energy: 621M shares until its merger, 1,100M after – only the run since August, on FMP's lagging 937M, is rewritten) – on every fetch, so each day's new value matches the rewritten history.

All market caps are converted to **USD** using the historical exchange rate for that same date, from the currency FMP reports the listing in (`ticker.currency`; a market doesn't always report in its exchange's currency – Compass on LSE and Jardine Matheson on Singapore report in USD, Hong Kong's RMB counters in CNY), else the currency of the exchange the stock trades on.

### Share-count check

`modules/ticker/share_check.py::run` – the generation day, after the [free floats](#free-float) (their fixes land first), before the screened companies (step 5); `scripts/current_share_check.py` by hand.

FMP has no single consistent share count: its live quote (profile, quote and market-cap endpoints) and its daily market-cap history – the one stored and validated day by day – each carry their own, and either can be wrong, or count only some of a company's share classes. A history on a wrong count passes every daily check while it stays steady. For every company of the screen just stored (its master, a home line), the check compares the screen's quote cap with the stored cap of that date, both in dollars. Where they are **1.5-fold or more apart** (`config.ShareCheck.UNCONFIRMED_FACTOR`) one of them is badly wrong (Anthropic, December 2026: quote 13.8B shares, history 7.7B – newly listed, no financials yet) and a source independent of both decides, within 5%:

1. the company's latest 10-Q / 10-K cover page ([SEC share counts](#7-share-counts-cover-pages)) – a US filer's US-dollar listing;
2. else – or when the SEC's count is 1.5-fold or more from both, counting other shares – FMP's quarterly financials (weighted-average shares).

Agreeing with the history settles it; agreeing with the quote makes the quote's count the listing's [verified share count](#profile-refresh), its history is rewritten to it and the company caps refreshed. A gap neither settles is **unconfirmed**: best ideas leave the company out ([step 7](#7-best-ideas)) until a later check finds the gap closed or settled, and the cron email lists it (each one a data alert). Nothing is chosen by hand. Every gap is stored in `screener_share_check` (per screen date: quote cap, stored cap, the deciding source – none when unconfirmed – and the count verified); best ideas read the check of the latest screen on or before the run date, at most 14 days old (`MAX_AGE_DAYS`), and the [pre-generation check](#11-pre-generation-check) lists a held company that is unconfirmed (it would be sold).

### Share-class consolidation (master tickers)

`modules/ticker/master.py::sync_masters_and_company_data`, with `company.py` (primary listing) and `identity.py` (same-company evidence)

Some companies trade as more than one listing (Alphabet as `GOOGL` and `GOOG`, and on XETRA as `ABEA`; Samsung on KSC, LSE and Vienna). Left alone they would be weighted twice and could both be picked by a fund. They are grouped instead – every ticker in the database, from the ETF holdings (step 2) and the screener (step 3) alike. It runs every day of the ticker maintenance, after the profile refresh and the values, so listings first seen that day are linked at once, from up-to-date CIKs, ISINs and names, and company caps come from the day's values; it only reads and writes the database (no FMP calls):

- Tickers sharing an SEC **CIK** form a group. A ticker with no CIK (typically a foreign listing) whose normalized name matches exactly one CIK company joins that company – this is how a US company's German or London listings end up under its US master. Other no-CIK tickers are grouped by identical normalized name: case, accents, punctuation and spacing ignored ("SK Telecom Co.,Ltd" = "SK Telecom Co., Ltd."), legal suffixes such as Corp/Ltd *not* stripped – that could merge unrelated companies.
- Companies are then merged on **same-company evidence** (`modules/ticker/identity.py`), because FMP's listings of one company often carry different names (a rename applied to one listing only: "GE Aerospace" / "General Electric Company"), different ISINs (depositary receipts) and no CIK – and FMP reports the whole company's market cap on each, so a missed listing counts the company twice:
  - a shared **ISIN**, when the names agree on their first meaningful word ("Toyota Motor Corp." / "Toyota Motor Corporation") or the market caps agree within 10% ("Exxon Mobil" / "Exxonmobil Holdings") – FMP occasionally attaches another company's ISIN to a listing (Seabridge Gold carrying Santander's), whose cap is nowhere near; rejected ISIN matches (renames, typos, wrong ISINs) are listed in the master-groups report for review;
  - matching names of the same domicile with market caps within 2% on the same date (Midea's Shanghai and Hong Kong shares, "AXIA Energia" / "AXIA Energia S.A.");
  - a **depositary receipt** whose company name matches (Cisco's Canadian DR, Ping An's Singapore DR);
  - two different CIKs are never merged, except a dual-listed company sharing an ISIN under the identical name (Rio Tinto plc / Ltd).
- Each group's **master** is its **primary listing** (below): a new group elects it, and an existing group whose master isn't its primary listing is moved to it (`align_masters_to_primary` – e.g. Bank of America from `0Q16`, its LSE order-book line, to `BAC`). The current master wins ties and a listing needs a market cap in the last 90 days to take over, so masters don't swap back and forth; market-cap moves never change a master. Every other member points at it through `ticker.master_ticker_id`. Ids stored under an earlier master (benchmark snapshots, fund holdings) are resolved to the current master when read.
- A sibling that's no longer tied to its company – by CIK, by ISIN (names agreeing or same domicile), by identical name, or (same domicile) by matching or depositary-receipt names, to the master or any other listing of the group – is unlinked first (e.g. after a profile correction), so it can be regrouped in the same run; a CIK that differs from the master's unlinks unless the company is dual-listed. Chained or circular links are flattened.
- **Primary listing** – listings are ranked: active ones first (a market cap in the last 30 days, so an old ticker left behind by a ticker change drops out), ordinary shares before preferred, note, depositary, when-issued and unit lines (including Korean preferred codes, which don't end in 0, lines FMP reports with no equity float, and FMP names cut after a coupon or series number – "Southern Company (The) Series 2", "KKR Group Finance Co. IX LLC 4.") and before *thin* lines – a line whose average daily turnover (`ticker.average_turnover`, FMP's average volume × price) is under 5% of the company's busiest ordinary line on the same country's exchanges, in the same currency (NYSE, NASDAQ and AMEX together; NSE with BSE; XETRA with Frankfurt; OTC only with OTC). FMP names some units, notes and preferreds exactly like the company and stamps its whole market cap on them – The Southern Company's 2025 corporate units `SOMN`, ANZ's capital notes `AN3PJ` (whose cap FMP computes at the note's price, 2.7× ANZ's), Comcast's exchangeable debentures `CCZ` on NYSE (against its shares, `CMCSA`, on NASDAQ) – so only their turnover gives them away (they trade 0.1–3.5% of the ordinary shares); a thinly traded share class (Carlsberg A, McCormick's voting shares) or venue (BSE against NSE) ranks behind the main one too. Then by market – the domicile country's exchanges (HK counts as home for Chinese companies), then for Dutch and Luxembourg holding companies the other continental exchanges they typically list on (Airbus and Euronext in Paris, Stellantis and Tenaris in Milan, argenx in Brussels), then a US listing (for US-listed, foreign-domiciled companies such as Eaton or Medtronic), then other countries' exchanges, then OTC and LSE's International Order Book – then lines quoted in their exchange's own currency before others (Tencent's HKD line before its RMB counter), then the master. The first is the primary listing.
- `ticker.company_market_cap` (master only) is the primary listing's latest market cap. FMP reports the **whole company's** market cap on every listing, so listings are never summed. It counts every share class, listed or not, and an Up-C company's LLC units (Carvana: Class A plus the unlisted Class B, ~1.1B shares, where sources quoting the listed class alone count ~0.72B and show a cap about a third lower; Alphabet's unlisted Class B likewise). Best ideas and funds measure a company **as of the holdings date** instead: the first listing in the same ranking with a value near that date, so historical (sim) dates use that date's values.
- `ticker.region` (every listing) is the company's region, `US` or `International` – the first of these that decides (`company.region`):
  1. **The index funds** holding the company, by any of its listings (symbol, ISIN, CUSIP) in their latest stored snapshot (see [Index funds and size breakpoints](#index-funds-and-size-breakpoints); nothing is downloaded): VTI's companies are US, VEA's and VWO's International – the index families' own country assignment (CRSP, FTSE). Accenture, Linde, Medtronic and Chubb, incorporated abroad and run from the US, are US; PDD, Trip.com, SQM and the Canadian companies also listed in New York (Brookfield, Restaurant Brands) are International; Lululemon (Vancouver head office, Delaware company) is US. A company both hold goes to the market whose fund gives it at least 2× the other's float cap, recomputed from the stored lines with today's company grouping – FMP files some foreign lines under a US company's symbol and ISIN (PLDT as TE Connectivity, Electrica as Estée Lauder); a real dual holding (Waste Connections, RB Global, James Hardie) is near 1:1 and falls to the next rule.
  2. **The company's country** (`ticker.country`, FMP's: the head office's country) unless it's a tax haven (Bermuda, Cayman, BVI, Jersey, Guernsey, Isle of Man, Liberia, Marshall Islands, Bahamas, Curaçao, Gibraltar). This decides the companies no index fund holds – CRSP leaves out foreign companies listed only in the US (ARM, Spotify, MercadoLibre, NXP, Nu, Sea, Check Point: International) and some US ones (partnerships, BDCs, low-float companies such as Southern Copper, new listings: US).
  3. **The ISIN's country** (country of incorporation) of an ordinary listing, unless a tax haven – a depositary receipt carries the depositary's (US for an ADR).
  4. **The master's exchange** – `US` on NYSE/NASDAQ/AMEX/Cboe (or, for a US company, OTC), else `International`. The stored master (which needs a cap in 90 days to be displaced), not the 30-day primary listing, so a home line not valued for a month (Banco de Chile in Santiago) doesn't hand the region to its ADR. Only a few tax-haven companies with no index holding get here (Viking, XP, Super Group, Brookfield Infrastructure Partners: US).

  The daily refresh logs how many companies each rule decided and every company whose region changed.
- `ticker.market_class` (every listing) is the company's market, `developed` or `emerging` – FTSE's view, the index family behind VEA and VWO (Korea and Poland developed) – the first of these that decides (`company.market_class`; migration 25, November 2026):
  0. **A US company** is developed (only International is split).
  1. **The International index funds** holding the company (as for the region): VWO's companies are emerging, VEA's developed; one both hold goes to the fund giving it at least 2× the other's float cap.
  2. **The company's country**, by the class of the companies rule 1 decides in that country (each country takes the class holding most of their float cap – derived on every run, so a reclassification by FTSE follows). A tax haven decides nothing, nor does the US: an International company's US country or ISIN is its ADR's or a Delaware holding's (YPF, Kaspi, MercadoLibre).
  3. **The ISIN's country** of an ordinary listing, the same way.

  Otherwise none (frontier markets: Kazakhstan, Argentina, Vietnam) – such a company is measured against the International blend and is in no developed / emerging fund bucket. The daily refresh logs the count per rule and every company whose class changed.

Benchmarks, best ideas and funds all work at company level: a sibling is replaced by its master, the company market cap is used instead of a single listing's, and US/International is decided by `ticker.region` (developed / emerging by `ticker.market_class`).

### Style (value / growth)

Funds can be restricted to value or growth stocks, so each company needs a `style_type`.

**Reference data (the weekly day)** – `modules/cron/categorize_downloader.py`

A list of index-style ETFs with a known style and cap size is kept in `categorize_etf` by ticker: Vanguard's VUG / VTV (large growth / value) and VBK / VBR (small), and iShares' Morningstar ILCG / ILCV, IMCG / IMCV and ISCG / ISCV (large, mid and small growth / value). Their holdings are read from FMP (`etf/holdings`), and every stock constituent is resolved like a provider ETF's ([Registration](#registration)) into `categorize_ticker` with that ETF's style and cap type, plus a set of fundamental factors from FMP (growth rates, margins, valuation ratios, yields).

**Refreshing styles from the reference ETFs (the daily run days, first)** – `ticker.refresh_style_from_reference_etfs()`. A style isn't set once and left: the US value / growth benchmarks split on it. Every company the reference ETFs currently hold – each ETF's latest stored holdings, a listing matched by symbol and exchange and counted for its company (master) – gets its style re-set: each reference ETF holding it is one vote for its style, and the majority wins. The two families overlap (many stocks are in both ILCG and ILCV, or VBK and VBR), so **a tie keeps the current style**. `cap_type` is set too when the ETFs holding it agree on one, and `type_from` becomes `CAT_ETF`. Companies no reference ETF holds (every International one) keep their style. The log counts the changes by direction.

**Assigning style to tickers (the daily run days, after the master sync)** – `modules/ticker/style.py`, in order of preference, only for tickers with no style yet (the `type_from` column records the source):

1. `CAT_ETF` – the ticker is a constituent of a categorization ETF (same symbol and exchange): take its style and cap type.
2. `PROVIDER_ETF` – the ticker is held by a provider ETF whose profile is value or growth (60% of its style-classified weight): take that style.
3. `MODEL` – a gradient-boosting classifier (`modules/calc/classification.py`) is trained on the categorized constituents' factors (market cap, sector, industry, growth rates, margins, P/E, P/B, yields…) and predicts value or growth for the rest. Tickers without factor data are retried after 30 days.

Style is a company-level attribute: only master and standalone tickers are classified (share-class siblings use their master's style – see [Share-class consolidation](#share-class-consolidation-master-tickers)). That's why it runs after the master sync: a listing first seen that day is grouped with its company before it could be classified on its own.

### ESG qualification

`modules/ticker/esg.py`, `modules/calc/esg.py`

On the weekly day (and immediately for any new ticker), the FMP ESG disclosure and ESG risk rating of every valid company are fetched. A company is `esg_qualified` when every factor that is available passes:

| Factor | Passing |
|--------|---------|
| ESG risk rating | `AAA`, `AA`, `A`, `BBB`, `BB` or `B` |
| ESG score | ≥ 50 |
| Governance score | ≥ 50 |

A company with no ESG data at all is not qualified. The raw factors are stored alongside the flag. Funds with `esg_only` only pick qualified companies.

---

### Index funds and size breakpoints

`modules/ticker/index_funds.py::refresh` – weekly, the first of the generation day's steps (before the free float); `scripts/current_index_funds.py` runs it by hand and prints the breakpoints and the benchmarks' cutoffs.

Size is measured against the market itself, as the index providers do, rather than at fixed dollar lines (a $2B / $10B line calls today's small-cap funds mid and mid-cap funds large). The market is what three Vanguard index funds hold, each company at its float-adjusted weight – the funds are the rows of `universe_etf`:

| Fund | Index | Market |
|------|-------|--------|
| VTI | CRSP US Total Market | US |
| VEA | FTSE Developed All Cap ex US | International |
| VWO | FTSE Emerging Markets All Cap China A Inclusion | International |

1. Each fund's holdings (FMP) are stored as a weekly snapshot in `universe_etf_holding` – kept, so a cutoff, a float factor or a fund profile can be traced back to the holdings behind it (about 12,500 lines a week; a re-run the same day replaces it). A line gets the `ticker_id` of the ticker it matches, where we have one (none are registered for it).
2. A fund's lines are grouped into **companies** – by our company (all its share classes and listings), else by the issuer part of the CUSIP – and valued as **float caps**: the company's value in the fund × the fund's scale (float cap per $ held – the median over our companies of free float × company cap ÷ value; VTI ~31, VEA ~102, VWO ~75). FTSE holds China A shares (VWO's `.SS` / `.SZ` lines – 41% of its lines, 6% of its weight) at 25% of their float, so they are scaled up by it first – left as held they pulled VWO's scale 20% up and put those companies at a quarter of their size. Each line stores its company's float cap.
3. **Breakpoints** (`market_breakpoint`) – for each market (US: VTI; International: VEA + VWO, a company both markets hold counting as US) and each coverage from 50% to 99%: the float cap at which the market's largest companies make up that share of its total float cap. In September 2026:

| Coverage | US | International |
|----------|----|---------------|
| 70% | $94.3B (122 companies) | $14.6B (551) |
| 80% | $49.6B (226) | **$7.4B** (983) – the International benchmark |
| 90% | $16.3B (473) | $3.1B (1,908) |
| 93% | **$10.1B** (637) – the US benchmark, the Russell 1000's share | $2.2B (2,413) |

The breakpoints are read by date (`index_funds.cutoff`): the benchmarks' cutoffs (step 6, each at its `market_coverage`), the funds' large / mid_small filter (step 8, its region's full-universe benchmark's), the screener's threshold (step 3), the free float's cap check, the simulation's historical benchmarks (the snapshot on or before each generation day – the earliest one for dates before snapshots were kept), and the SEC ETF profiles' size classes (70% / 90%). The snapshot also gives every company its **region** (VTI's companies are US, VEA's and VWO's International – [Share-class consolidation](#share-class-consolidation-master-tickers)), read as stored by the daily company refresh. A stored snapshot more than a week old is refreshed before it's read (not for the region); if the index funds can't be downloaded the generation run stops before the free float.

### Free float

`modules/ticker/free_float.py::refresh` – weekly, the generation day, after the index funds and before the company builder; `scripts/current_float_factors.py` runs it alone and writes a report (`.output/float_factors_report.md`).

Benchmarks weigh each company by its **whole** market cap – the company's size, which is what managers look at. Free float and the holdings of the Vanguard index funds (their stored snapshot – [Index funds and size breakpoints](#index-funds-and-size-breakpoints)) are kept as **safeguards** around it:

- **`ticker.free_float`** (every listing) – FMP's free float % (`shares-float-all`). FMP reports **0** for an exchange-traded note or preferred named like its issuer (`AQNB`, `BEPI`, `CCZ`): such a line counts as non-equity – it ranks behind the ordinary shares and is left out of the screened companies (step 5), so a company screened only through its notes (Algonquin: FMP puts it at $19B, the note's price × Algonquin's shares, against a real $4B) isn't in the benchmark. A 0 on a listing an index fund holds, or on one sharing its ISIN with a listing that is held or has a float (the same shares on another venue), is a data gap and kept empty instead.
- **`ticker.float_factor`** (every company) – the investable share of its market cap – normally 0–1, above 1 when the index holds more than our cap (see the check below) – from the holdings of **VTI**, **VEA** and **VWO** (China A shares scaled up by their 25% inclusion), which hold nearly every listed company at its float-adjusted weight – a company more than one holds is measured by the fund of its region: a company's market value in the fund, summed over its share classes (GOOGL + GOOG), scaled to its float cap, over its company market cap (the scale per fund is set so the factors sit on FMP's free-float scale). A company no index fund holds – MLPs, BDCs, US-sanctioned Chinese companies, companies below the index's minimum float (Christian Dior) – takes its primary listing's FMP free float. No weight uses it (Microsoft 0.94, Tencent 0.70, Carvana 0.65, Interactive Brokers 0.25, SpaceX 0.04 in September 2026), but benchmark membership and the funds' large-cap filter require at least 0.10 (S&P's minimum float).
- **Market-cap check** – an index fund can't hold more of a company than the whole company. For every company at or above its region's large-cap cutoff that an index fund holds, the fund's shares are valued at our own price on the date of our company cap (the funds' reported market values are often out of line with their share counts; valued this way fully floated companies come out at 0.97–1.01 of their cap), and a float cap 1.15× the company market cap or more means the company cap is on too few shares (as Bitmine's history was: 230M shares against 570M). The company is listed in the report and in the log (the free float isn't in the cron email). In September 2026 that flagged five: Omnicom and Devon Energy (histories still on their pre-merger share counts – FMP's quote and the index agree on the new ones), Equity Residential (a renamed ticker we still carry the old line of), and Standard Life and Delta Electronics (our caps agree with FMP's profile and financials – most likely the index holding the company under two lines). A flagged company's share count is then checked on the spot, with the index funds as a second source for the quote ([verified share count](#profile-refresh)): when the quote's cap agrees with the index, its count becomes the verified share count, the history's latest run is rewritten and the company caps are refreshed – before the company builder runs. That fixed Omnicom (history on 205M shares, quote and index 274M: $15.6B → $20.6B) and Devon Energy (937M → 1,100M: $44.1B → $51.4B) in September 2026. Standard Life, Delta Electronics and Equity Residential stayed flagged for review – their quotes agree with our history, or there's no current quote. (A cap on too many shares – Rocket Companies' history on 3.79B against 2.82B – is caught by the verified share count's own check.)

If the index funds' snapshot or the free floats can't be read, last week's values stay (logged).

## SEC active ETF list

A list of every actively managed US ETF, built from the funds' own filings with the SEC – the source of the ETFs best ideas are drawn from ([Providers and ETFs](#1-providers-and-etfs)). It's a process of its own (`modules/sec/`), apart from the live pipeline's steps. **It's updated by hand, once a month** (steps 1–7): the SEC blocks the hosting service's IP, so the hosted cron can't read EDGAR, and the funds' profiles (step 5) run right after the filings are read. On the first of each month the cron emails a reminder ([Weekly schedule](#weekly-schedule)) with the command – [`scripts/current_sec_active_etfs.py`](#sec-data) `--prod`, from a machine EDGAR accepts – and the date of the last update. A month's delay costs little: each fund files once a year, and a fund stays on the list for 15 months after its last filing (step 4); the selection's holdings-freshness rule still runs after every daily download. A dedicated outbound IP on the hosting service would let the cron read EDGAR again.

Every registered fund files **Form N-CEN** with the SEC once a year, within 75 days of its fiscal year end, and states its own type in it (Item C.3): exchange-traded fund, index fund, fund of funds, a multiple or inverse of a benchmark, and so on. **An ETF that isn't an index fund is actively managed.** The flag is the fund's own statement and holds up: GSLC (ActiveBeta), JQUA, the BetaBuilders funds, BOUT/FFTY and NIXT are index funds by their filings, and they do track an index.

### 1. Finding the filings

`modules/sec/edgar.py` reads EDGAR directly. Its quarterly form index lists every N-CEN / N-CEN/A filing – about 450 a quarter, about 1,900 in the first quarter (the December fiscal year ends). Each run reads the last five quarters' indexes (a full filing year, plus slack for late filers) and keeps the filings not read yet (`sec_ncen_filing`): the first run reads about 3,900 filings (15–25 minutes), a monthly run only the month's new ones. Downloads run four at a time, together at most 5 requests a second (half the SEC's limit), each carrying the `SECRET_SEC_USER_AGENT` the SEC requires. Server errors and timeouts are retried; a 403 is not (retrying only prolongs an IP block) – the error carries the heading of the SEC's page, which says why it refused: "Your Request Originates from an Undeclared Automated Tool" (the User-Agent, or the IP taken for a bot), "Request Rate Threshold Exceeded", or "Access Denied" (an IP block).

Not the SEC's quarterly N-CEN data sets: they appear weeks after the quarter, and the 2025 Q4 set lacks 97 of the quarter's 598 filings (Amplify ETF Trust and Morgan Stanley ETF Trust among them). EDGAR has every filing the day after it's made.

### 2. Reading a filing

`modules/sec/ncen.py::parse_filing` reads the filing's XML (`primary_doc.xml`): the registrant (trust), the report period, and per fund its series id, name, types, listed ticker (from the filing's exchange-listing section, else the share class), investment adviser and average net assets – plus the series terminated during the period and whether it's the registrant's last filing. A filing can cover only some of a trust's funds (trusts with several fiscal year ends file several). A filing that fails to download or parse is stored with its error (its XML saved to `.output/downloads/ncen/`) and read again on the next run; more than 10% of a run's filings failing fails the run.

### 3. Updating the list

`sec_active_etf` holds one row per fund (SEC series id), from its latest filing. Each filing, applied in one transaction:

- upserts its active ETFs (exchange-traded, not index funds);
- removes the funds it reports as index funds or no longer ETFs;
- marks the funds it lists as terminated – every fund it reports on when it's the registrant's last filing.

A row only ever moves to a newer filing (report period, then filing date), so filings can be read in any order, or again (`--reload`), with the same result.

### 4. The current list

Funds not terminated and with a filing in the last 15 months (a fund files every 12; one liquidated without a termination on record drops off). Funds launched since their trust's last fiscal year end aren't on it until their first N-CEN. Leveraged and inverse funds (`is_multiple_inverse`), funds of funds and exchange-traded managed funds are flagged, not left out; the filings carry no asset class or region – step 5 finds out what kind of fund each is.

### 5. Equity funds and their profile (FMP)

`modules/sec/etf_profile.py::run` – right after step 4, in the monthly update by hand. Every listed fund is checked when it's new, when a newer filing arrives, and every 28 days – an active ETF after 6 (`--refresh-all` checks them all again) – so with a month between updates every fund is checked each time (~2,500 funds, ~25 minutes): two FMP calls – `etf/info` (asset class, provider, description, website, AUM, NAV and its currency, inception date, expense ratio, sector weights) and its holdings.

**Its strategy** (`sec_etf_classification`, every checked fund, so a fund left out isn't checked again before its next refresh) – the first that applies:

1. `leveraged_inverse` – its filing says it seeks a multiple or inverse of an index, FMP's asset class says so, or its name (2x, Bull / Bear, Inverse…);
2. `fund_of_funds` – its filing says so (left out);
3. `buffer` – buffer, defined outcome, floor, structured protection… in its name (FMP files many under equity);
4. `option_income` – covered call, premium / option income, buy-write, 0DTE, high income… in its name;
5. `fixed_income`, `multi_asset`, `alternative`, `commodity`, `currency` – FMP's asset class;
6. `equity` – an equity asset class (or none) and at least **75% of its holdings in stocks**: a line matching an index fund's stock, or any line that isn't a fund or ETF FMP knows and whose name isn't cash, a currency, a money-market fund, a derivative, a bond, an equity-linked note or a private holding – the holdings download's rule ([Holdings collection](#2-holdings-collection); FMP lists some emerging-market stocks by name only);
7. otherwise `equity_mixed` / `other`.

**Only `equity` funds go in the provider tables** – `provider` (the fund's company, from FMP) and `provider_etf` (a new one *pending* – [Providers and ETFs](#1-providers-and-etfs)). Each fund's profile, against the index funds' latest snapshot ([Index funds and size breakpoints](#index-funds-and-size-breakpoints)):

- **Region** (`region`, `us_weight`) – the US share of its stocks: each stock by our company's `region` (the benchmarks' rule – the primary listing, so Accenture and Medtronic are US), else by the index fund holding it (VTI US, VEA / VWO International); US at 80%+, International at 20% or less, otherwise Global. Our companies come first because ADR lines aren't in the index funds: by those alone, global dividend funds full of ADRs (DIVD, CVGD) passed for US. The index fallback covers a new fund whose small caps aren't our tickers yet (they are once its holdings are downloaded);
- **Cap size** (`cap_type`) – each stock large at or above its market's 70% breakpoint, small below the 90% one, mid between (Morningstar-style); the fund large with 70%+ of its stocks large, small with 50%+ small, mid with 50%+ mid, smid with 70%+ mid and small, otherwise all;
- **Value / growth** (`style_type`, large-cap funds only) – our companies' `style_type`, 60% for value or growth, else blend;
- **Stock holdings** (`stock_holdings`) – its lines matching an index fund's stock, by symbol, ISIN or CUSIP or through one of our companies an index fund holds (`etf_profile.index_stock`): an ADR line (SNY, NVS, GSK) counts as its company's stock. By identifiers alone a fund holding ADRs had too few holdings and no cap size (until November 2026: ABLG, AADR, IDVO, IDVZ, TIIV, GENW, QLTI);
- **Sectors** (`sector_weights`, `top_sector`, `top_sector_weight`) – FMP's sector weights and the largest sector that isn't cash; when FMP has none (about 1 fund in 5), our tickers' sectors over the lines matching one of our companies, as shares of those lines, when they make up at least half the fund's stocks;
- **Countries** (`country_weights`, `top_country`, `top_country_weight`) – our companies' domicile (`ticker.country`, ISO codes), a US-region company counting as US (so a US fund's US weight matches its region), over the lines matching one of our companies, as shares of those lines, when they make up at least half the fund's stocks;
- **Emerging share** (`emerging_weight`) – the share of its stocks VWO holds (the company's listing in VWO, so an ADR counts; else the line itself), FTSE's view: Taiwan, China, India and Brazil are emerging, Korea isn't – information only since November 2026 (no selection rule: emerging-market funds are measured against the emerging benchmark);
- AUM, NAV, expense ratio, inception (`trading_since`), website, the shares behind each measure, and its average float cap.

Region and the emerging share need half the fund placed (one of our companies or an index fund's stock), size half the fund matched to the index funds' stocks. The profile stores no holdings – step 2 downloads them. A fund that stops qualifying keeps its row with its new strategy, and the selection makes it inactive, as it does one that leaves the SEC list; then the selection rules run for every ETF (step 1). Samples (September 2026): CGDV, JGRO and DIVO large US; DFAC all; KMID and CGMM mid; AVUV, JSML, SMLL, BSVO and TMSL small; CGXU, NBJP and JADE International; JEPI / QQQI option income, BUFR a fund of funds, PJAN buffer, NVDL leveraged, JAAA fixed income – left out.

The script writes `.output/sec_active_etfs.csv`: every current fund with its strategy and, for the equity funds, their profile, status, latest holdings date and the rules they fail – next to the old hand-picked `old_provider_etf`'s cap / style / region where it had the fund – followed by the old enabled ETFs and what the rules make of them.

### 6. Non-transparent ETFs (prospectus legend)

`modules/sec/prospectus.py::run` – right after the filings (steps 1–4), before the profiles and the selection, in the monthly update by hand. A **non-transparent** ("semi-transparent") ETF – ActiveShares, proxy portfolio, tracking basket – doesn't publish its holdings daily, only quarterly, a month or two late. FMP dates its latest file with every refresh, so its holdings look current: identical share counts day after day, then nearly every line changes the day after the quarterly report (FDG, FLV, ACLC on 20 October 2026, TEQI and TDVG on 15 October).

The SEC orders these funds operate under require a legend on their prospectus cover – `config.Prospectus.LEGEND`, "This ETF is different from traditional ETFs…". The run finds it with EDGAR's full-text search (`edgar.full_text_search`, efts.sec.gov – blocked from the hosting service like the rest of EDGAR) in the single-fund prospectus filings – 497K summary prospectuses and 497 supplements – of the last 15 months (`config.Prospectus.WINDOW_DAYS`, 455: prospectuses are renewed yearly), and maps each to its series through the filing's header (`edgar.filing_series`). A filing covering several series is left out: a trust-wide filing (485BPOS) carries the legend for its non-transparent series only. Each filing found is stored in `sec_nontransparent_filing`, once – a header that can't be read is tried again next run, more than 10% failing fails the run – and the selection's transparent rule fails every series with one in the window ([Providers and ETFs](#1-providers-and-etfs)). A fund that becomes fully transparent drops its legend (Putnam's PGRO in 2025) and returns once its last legend is out of the window.

Not Form N-CEN's Item C.7.k (whether the fund relied on Rule 6c-11, the ETF rule that requires daily holdings disclosure): non-transparent funds shouldn't tick it, but over the filings behind the 246 active ETFs (November 2026) it missed 5 of the 15 non-transparent ones (T. Rowe Price ticks it for TCHP, TDVG, TEQI and TGRW, John Hancock for JHAC) and wasn't ticked by 27 transparent ones.

### 7. Share counts (cover pages)

`modules/sec/share_counts.py::run` – last in the monthly update by hand (the SEC blocks the hosting service's IP); `scripts/current_sec_share_counts.py` alone. Every 10-Q and 10-K cover page states the shares outstanding of each class of common stock on a recent date (`dei:EntityCommonStockSharesOutstanding`) – the company's own count, independent of FMP, whose live quote and history disagree at times (Tesla, December 2026: FMP's history 18% under its quote and the SEC's 3.95B). For every screened company whose master (its primary listing, which sets the company's cap) is a US-dollar ordinary line on a US exchange with a CIK – not a sibling, which can be a preferred, a note or a unit FMP names like the company – each CIK's latest 10-Q / 10-K (the submissions JSON, then the filing's rendered cover page `R1.htm`, 50–120 KB, whose header gives the share unit – "shares in Millions"; a 10-K's "$ in Billions" is its public float's) is read once and the filer's own classes' total stored (a utility's combined report also lists each subsidiary's shares, under a legal-entity section, left out) in `sec_share_count` (with the number of classes and the count's date). About 1,000 companies, ~10 minutes the first time, then only new filings. 20-F / 40-F filers aren't read: they count ordinary shares, while their US line trades receipts.

Then every such listing whose stored history is 1.15-fold or more off a count filed within 200 days (`config.SecShares`) is settled (`share_counts.decide`):

- the quote agrees with the SEC (within 5%) – the quote's count becomes the listing's [verified share count](#profile-refresh) and its history is rewritten to it;
- else, when the quote and the history disagree too (by 15% or more), the company has a single class and the SEC's count is within 1.5-fold of one of them (`MAX_ALONE_FACTOR`) – the SEC's count does. Further off it counts other shares: a 10-Q filer whose US line trades receipts states its ordinary shares (BeOne Medicines: 1.48B against 114M receipts, 13 shares each), an Up-C its listed class alone (Blackstone: 751M against the whole company's 1.2B) – both were set on the first production run, 8 December 2026, and reverted;
- else nothing – FMP's quote and history agreeing (within 15%) against the SEC is most often a count that changed since the cover date (a merger), or classes worth different amounts (a Berkshire A share is 1,500 B shares; summed classes are the company only when they are worth the same). It's listed in the run's report.

The company caps are refreshed after. The weekly profile refresh and the generation day's [share-count check](#share-count-check) read the stored counts.

## Simulation

The simulation replays the generation day's logic (best ideas → fund) week by week over the holdings already in the database, to see how a fund would have been built and changed since a chosen start date. It uses the exact same best-ideas and fund code as live.

Run against development, in this order:

```bash
python scripts/sim_prep_data.py --dev    # 1. screen, refresh profiles, value, sync master tickers, build the companies
python scripts/sim_benchmark.py --dev    # 2. backfill weekly historical benchmarks (edit inception_date first)
python scripts/sim_fund.py --dev         # 3. run the fund simulation (edit fund_id / inception_date / weeks first)
```

1. **`sim_prep_data.py`** – the same steps as live, in the same order: large-cap screener (step 3, storing the screen), the ticker maintenance's profile refresh, values and master-ticker sync (step 4), and the screened companies (step 5). The screen is dated at the latest date FMP has published data for (a few days behind today) rather than the latest trading day, and a listing whose value can't be validated on that date stays in the screened companies (the backfill fetches its whole history anyway). It asks whether to also retry tickers previously marked invalid. It's safe to re-run; it only picks up what's stale or new. Report: `.output/sim_prep_data_report.md` – including the duplicate companies dropped and the foreign / non-equity lines skipped or admitted.
2. **`sim_benchmark.py`** – forms every enabled benchmark for every generation day from `inception_date` to the latest date FMP has published data for. The FMP screener has no history, so the companies stored by step 1 are used; each of its companies' screened listings needs a **historical** market cap near every generation day. The stored `ticker_value` history is used when it has one for every generation day (about 96% of listings – ETF holdings are valued daily); only the rest is fetched from FMP (converted to USD at each date's exchange rate, glitches repaired as in step 4). Per date, each company takes its primary listing's value (never a sum of listings) and the benchmarks are formed exactly as in step 6 – each benchmark's cutoff for that date (its market's breakpoint in the index funds' snapshot on or before it – the earliest one for dates before snapshots were kept) applied to that date's values, with today's float factors. Report: `.output/sim_benchmark_report.md` – every snapshot.
3. **`sim_fund.py`** – for the chosen fund:
   - **erases** its existing `fund_holding`, `fund_holding_change` and `fund_analysis` rows (it refuses to run against production for this reason);
   - on every generation day from `inception_date` on (`schedule.generation_days_between` – the live recalculation days, holiday moves included, and the dates of the `sim_benchmark.py` snapshots), generates best ideas as of that date for all ETFs (from each ETF's holdings dated before it – what the cron's early run has that day) and recalculates the fund when its `recalc_frequency_days` have passed (counted in weeks, as live);
   - stops at the latest holdings date available (or after `weeks`, if set);
   - writes a week-by-week report of buys and sells (and holdings, with `show_holdings = True`) to `.output/sim_<fund>_<id>_<start>_to_<end>.txt`.

After a simulation, `scripts/report_fund_methodology.py` can explain any of the simulated dates.

### Replaying the live funds

`scripts/funds_replay.py` rebuilds the live funds' history with the current code and data – after a methodology fix or a data correction, or to give a new fund a history – so the cron carries on from it. Unlike the simulation it works from what the live pipeline stored each week, replays every active fund together, and runs on production (after typing a confirmation). Edit `INCEPTION_DATE` at the top; the replay covers every generation day from it to the day before it's run, so run it on a day the cron doesn't generate, or before that day's run.

1. **Companies and benchmarks** (`REBUILD_BENCHMARKS`, on by default) – every stored weekly screen a generation day uses (the latest on or before the day before it, as live) is rebuilt: the screened companies (step 5 – today's companies, regions and validated values) and every enabled benchmark (step 6 – that date's breakpoints, today's float factors and styles). So each week gets every benchmark enabled since – the US value / growth split. The [market split](#the-market-split) isn't recalculated: every day uses the stored split in force (the earliest before the first).
2. **Erase** – the active funds' `fund_holding`, `fund_holding_change` and `fund_analysis`, and every best idea from the first generation day's look-back on (7 days, or the longest `recalc_frequency_days` of the funds).
3. **Replay** – on every generation day, best ideas for all active ETFs (step 7; each ETF's holdings dated before the day, as the cron's early run has them – a file dated the day itself is published that afternoon) and every active fund (steps 8–9), recalculated when its `recalc_frequency_days` have passed – the cron's own steps.

Report: `.output/funds_replay_<first day>_to_<last day>.txt` – each fund's buys, sells and holdings at every recalculation. The ETFs are today's active ones throughout (no history of the selection is kept).

---

## Backtesting

`python modules/bt/run.py` – a separate, older pipeline for multi-year studies, with its own database (`best_ideas_bt`) and its own object modules under `modules/bt/`. It always uses the development database server.

- Historical holdings were bought once from FactSet / Morningstar (`modules/bt/data_sources/`).
- Configuration is at the top of `modules/bt/orchestrator.py`: `START_DATE`, `END_DATE`, `CALC_PERIOD` (weekly, monthly, bi-monthly or quarterly) and which stages to run (data download, best ideas, fund construction, accounts).
- Stock prices, market caps, dividends and splits are downloaded for the whole period; style is assigned with the same classifier approach as live.
- Best ideas are computed with the `self` benchmark only (no synthetic benchmarks or master tickers in BT).
- Simulated **accounts** follow the funds day by day (trades, cash, interest, dividends) and their performance is compared to a benchmark. Annual alpha is logged and daily returns are exported to `.output/<account> - <fund>.csv`.

---

## Scripts

All scripts are run from the project root with the virtual environment active. Common conventions:

- **`--dev` / `--prod`** – which database the script uses. Default is development (or whatever `ENV_TYPE` says). The resolved environment is printed at startup.
- Several scripts have their parameters (`fund_id`, dates…) as variables at the top of the file, marked `# <-- edit before each run`.
- All script output goes to `.output/` (git-ignored): reports and simulation results at the top level or in their own subfolder (`methodology/`), and downloaded files kept for debugging in `.output/downloads/`. A Claude Code session working in its own git worktree writes to that worktree's `.output/`; a hook (`.claude/settings.json`, Stop and SessionEnd) runs `tools/claude_sync_output.ps1`, which copies it into the main checkout's `.output/` after every turn, so the files outlive the worktree (one shared folder: the same path is overwritten, nothing is deleted). A link to the main `.output/` isn't used: `git worktree remove` deletes through it.

### Live pipeline stages (run one stage by hand)

| Script | What it does |
|--------|--------------|
| `service_cron.py` | The full daily cron. Runs whatever is scheduled for today's weekday. |
| `scripts/current_etf_holdings.py` | The holdings download from FMP (step 2), then the selection rules (step 1). `--retry-unresolved` tries again the lines left unresolved before, as the generation day does (its default when run on that day) – use it after the first run on a new database. |
| `scripts/current_categorize_tickers.py` | The style reference ETFs' FMP holdings, then the style assignment chain (step 4; [Style](#style-value--growth)). |
| `scripts/current_screener.py` | Registers the FMP large-cap screen's home-market listings and stores the screen for the latest completed trading day (step 3, the generation day's mode – follow with `current_ticker_values.py` to value it); `--register-only` only registers them (the other days). |
| `scripts/current_ticker_values.py` | The valuation pass of the ticker maintenance (step 4; [Prices and market caps](#prices-and-market-caps)): every ticker in use, and the lines of a screen stored for the day, valued for the latest completed trading day. `--revalidate` first clears every invalid flag set on a mismatch with FMP's history, so those tickers are checked again under the current rules (any still unexplained is flagged again at once) – as the cron does on the generation day. |
| `scripts/data_fill_master_tickers.py` | The master-ticker sync of the ticker maintenance (step 4; [Share-class consolidation](#share-class-consolidation-master-tickers)) – see [Ticker data maintenance](#ticker-data-maintenance). |
| `scripts/current_index_funds.py` | Downloads the index funds' holdings (VTI, VEA, VWO), stores the snapshot and the market's size breakpoints ([Index funds and size breakpoints](#index-funds-and-size-breakpoints)), as the cron does on the generation day before the free float, and prints the breakpoints and each benchmark's cutoff. |
| `scripts/current_float_factors.py` | Refreshes every listing's free float and every company's float factor ([Free float](#free-float)), as the cron does on the generation day before the company builder, and reports the large-cap market caps below the index funds' float cap (too low – worth checking), the screened companies without a factor, the lowest factors, and the listings found with no equity float. Report: `.output/float_factors_report.md`. |
| `scripts/current_share_check.py` | The [share-count check](#share-count-check) alone, as the cron runs it on the generation day before the company builder: the latest stored screen's quote caps against the stored ones; a gap of 1.5-fold or more is settled by the SEC count or FMP's financials, or left unconfirmed (out of best ideas). A re-run replaces the screen's rows. |
| `scripts/current_company_builder.py` | Builds the screened companies (one row per company) from the latest stored screen (step 5) and lists the duplicates dropped and foreign lines admitted. Run the master sync first. |
| `scripts/current_benchmark_generator.py` | Forms every enabled benchmark from the latest stored screened companies (step 6). |
| `scripts/current_market_split.py` | The [market split](#the-market-split) from the latest benchmark snapshots, when none is stored for their quarter (`--force`: always). |
| `scripts/current_best_ideas.py` | Generates best ideas for all ETFs as of now (step 7) and prints the problems. |
| `scripts/current_model_fund.py` | Recalculates all funds as of today (steps 8–9). |

### Holdings

| Script | What it does |
|--------|--------------|
| `scripts/debug_sec_access.py` | Checks whether EDGAR accepts requests from the machine it runs on, telling a User-Agent problem from a refusal of the machine itself (both get the SEC's "Undeclared Automated Tool" 403): shows `SECRET_SEC_USER_AGENT` as the process sees it (whitespace, quotes, invisible characters), then requests the form index three ways – the value rebuilt in plain ASCII, the value as set, and through curl – and says what the results point to. No database. On Render run it as `python -m scripts.debug_sec_access` (from the project root, so `modules` resolves without `PYTHONPATH`). |
| `scripts/debug_holding_duplicates.py` | Read-only report of tickers appearing on several lines of one ETF/date, split into consistent (summed) and inconsistent (quarantined) groups. Report: `.output/holding_duplicates_report.md`. |
| `scripts/debug_holding_price_check.py` | Read-only report of the holdings download's price check ([Holdings collection](#2-holdings-collection)) over the active and pending ETFs' latest holdings: the stored name-only resolutions by price ratio, those the check rejects and those whose ticker is no longer valid (both resolved again by the next download); the lines with a symbol or ISIN named unlike their company, by price ratio, and those it takes for misidentified. Each rejected line shows the company our listings now give by name and the FMP name-search candidates as the download tries them (FMP calls, nothing stored). Reports: `.output/name_price_check.csv`, `.output/symbol_price_check.csv`. |
| `scripts/debug_unresolved_lines.py` | Read-only report of the lines behind the email's "unresolved" and "private holdings" counts ([Holdings collection](#2-holdings-collection)): grouped across the active and pending ETFs, heaviest first, each marked unresolved or unlisted, with the tickers of ours it points at by symbol / ISIN / CUSIP and, if invalid, why, and the company its name alone matches (the next download takes it). Report: `.output/unresolved_lines.csv`. |

### Ticker data maintenance

| Script | What it does |
|--------|--------------|
| `scripts/data_fill_ticker_profile.py` | Refreshes every ticker profile not checked in a week ([Profile refresh](#profile-refresh)). Asks whether to retry invalid tickers too. `--recheck-invalid` checks again only the tickers marked invalid by the old rules (`Fund or ETF`, `Not actively trading`), however recently; status changes to `.output/ticker_recheck.csv`. |
| `scripts/data_fill_etf_contracts.py` | Marks `provider_etf.contracts_found` from every stored holdings date (the [contracts rule](#1-providers-and-etfs)), then runs the selection. Run once when the column was added (migration 22); safe to re-run – an earlier date replaces a later one, nothing is cleared. `--dry-run` lists the ETFs without writing. |
| `scripts/data_fill_ticker_turnover.py` | Stores `ticker.average_turnover` now (instead of within a week, from the profile refresh) for every valid listing that shares its company and exchange with another, and lists the thin lines found. Run `data_fill_master_tickers.py` afterwards to move masters off thin lines. |
| `scripts/data_fill_master_tickers.py` | Runs the master-ticker sync and the company market cap / region refresh ([Share-class consolidation](#share-class-consolidation-master-tickers)). Report listing every group (name-matched groups in detail, worth reviewing): `.output/master_tickers_report.md`. Run `data_fill_ticker_profile.py` first – CIKs come from the profiles. |
| `scripts/data_fill_categorization_esg.py` | Fills missing style and ESG for valid companies (not share-class siblings): the style chain (CAT_ETF → PROVIDER_ETF → MODEL) for tickers with no style, then ESG for companies never fetched. Asks whether to re-read the style reference ETFs from FMP first, retry tickers whose factor fetch failed (ignoring the 30-day back-off), and refresh ESG for all companies. Run after `data_fill_master_tickers.py`. Report with before/after coverage: `.output/data_fill_categorization_esg_report.md`. |
| `scripts/data_fill_ticker_value_gaps.py` | Finds gaps of more than 4 weekdays in `ticker_value` since 2026-01-01 for tickers held by ETFs, and fills them from FMP history (USD converted, glitches repaired – fetched with 60 days of context on each side). |
| `scripts/data_fill_ticker_value_refresh.py` | Rebuilds `ticker_value` history since 2026-01-01 from FMP's historical endpoints, **replacing** what's stored. Options: `--yes` (no confirmation), `--dry-run` (roll back), `--symbol AVGO` (one ticker), `--currency-mismatch` (only listings FMP quotes in a currency other than their exchange's – their history was stored converted from the exchange's currency before 2026-09), `--outliers` (only tickers whose stored market caps contain an FMP glitch – rewritten with the glitches repaired), `--profile-check` (only tickers with a stored market cap 2.5-fold off what their FMP profile's share count gives – rewritten against it; one profile call per ticker), `--shares-check` (only tickers whose [verified share count](#profile-refresh) is set, changed or cleared now – rewritten against it; one profile call per ticker with recent history, one more for those flagged; also the tickers flagged invalid on a mismatch with FMP's history that carry a verified count – a wrong one causes the mismatch, as with Tesla in Oct 2026 – whose flag is cleared once rewritten). Every rewrite applies the ticker's verified share count, as the live valuation does. Report: `.output/data_fill_ticker_value_refresh_report.md`. |
| `scripts/data_fix_symbol_encoding.py` | One-off repair (September 2026) of the tickers whose FMP symbol holds an `&` (NSE's `M&M`, `M&MFIN`, `J&KBANK`, `ARE&M`, `GVT&D`, MEX's `PE&OLES`). Before the FMP client encoded its query values, FMP answered for the part before the `&` – `M&M.NS` carried Macy's profile, identifiers and values and was grouped with Macy's (making Macy's International), `J&KBANK` Jacobs', `ARE&M` Alexandria's. Clears their master links and derived data, stores their own profile, rewrites their value history and runs the master sync. `--dry-run` lists them and what FMP returns now; `--yes` skips the confirmation. Run after the encoding fix is deployed. Report: `.output/data_fix_symbol_encoding_report.md`. |

### Simulation and reporting

| Script | What it does |
|--------|--------------|
| `scripts/sim_prep_data.py` | Simulation step 1 – screen, ticker profiles, values, master sync and company builder; see [Simulation](#simulation). |
| `scripts/sim_benchmark.py` | Simulation step 2 – historical weekly benchmarks. |
| `scripts/sim_fund.py` | Simulation step 3 – replays one fund. Development only. |
| `scripts/funds_replay.py` | Replays **every active fund** from scratch since `INCEPTION_DATE`, development or production – see [Replaying the live funds](#replaying-the-live-funds). |
| `scripts/report_fund_methodology.py` | Read-only. For a `fund_id` and date (default: the fund's inception), writes to `.output/methodology/<fund>_<id>_<date>/`: `README.md` (strategy, constants, methodology), `etfs/<etf>_<id>.xlsx` (each ETF's holdings and active-weight calculation), `benchmark.xlsx`, `best_ideas.xlsx` (every idea and which fund filter it passed or failed) and `fund.xlsx` (holdings with their justification, and the candidates not selected). |

### SEC data

| Script | What it does |
|--------|--------------|
| `scripts/current_sec_active_etfs.py` | Updates the [SEC active ETF list](#sec-active-etf-list) – run by hand once a month with `--prod` (the cron emails a reminder on the first; the SEC blocks the hosting service's IP), from a machine EDGAR accepts – the N-CEN filings on EDGAR not read yet, then the non-transparent ETFs' prospectus legends, then the FMP profiles due (equity funds to the provider tables), then the selection rules ([Providers and ETFs](#1-providers-and-etfs)), then the [SEC share counts](#7-share-counts-cover-pages) – and writes `.output/sec_active_etfs.csv`: every current fund's strategy and, for the equity funds, their profile, status, latest holdings date and failed rules, next to the old hand-picked `old_provider_etf`'s cap / style / region where it had the fund, followed by the old enabled ETFs and their new status. `--reload` reads every filing in the window again; `--refresh-all` profiles every fund again. Needs `SECRET_SEC_USER_AGENT`. |
| `scripts/current_sec_share_counts.py` | The [SEC share counts](#7-share-counts-cover-pages) alone (the monthly update's last step): the screened US companies' latest 10-Q / 10-K cover pages not stored yet, then the stored histories they settle. `--apply-only` skips EDGAR and settles from the stored counts. Needs `SECRET_SEC_USER_AGENT`. |

### Database

| Script | What it does |
|--------|--------------|
| `scripts/db_sync_dev_from_prod.py` | Copies the new `provider_etf_holding` rows from production to development (per ETF, everything newer than development's latest date), matching the ETFs by their SEC series id (each database builds its own list; an ETF development doesn't have yet is skipped with a warning) and remapping tickers by symbol + exchange, adding missing tickers. Production is opened read-only. Derived data is then regenerated by running the pipeline against development. Options: `--yes`, `--dry-run`, `--provider-etf-id N`. |

---

## Configuration

Every setting of the live pipeline is in one file, **`modules/config.py`**: thresholds and tolerances, look-back windows, the cron's weekdays, FMP / EDGAR rate limits and retries, worker counts, the screener's exchanges, the SEC profile and selection rules, the benchmark and index-fund parameters, and the **defaults of the fund strategy** (used where a fund's stored strategy leaves a setting out, with the market-cap weighting). It's grouped by stage – `config.Schedule`, `config.EtfSelection`, `config.Pricing`, `config.FundStrategy`, … – and the code reads `config.<Section>.<NAME>`. Secrets stay in `.env` ([Environment variables](#environment-variables)) and are never in this file.

- **Backtesting** has its own **`modules/bt/config.py`** with its copies of the values it shares with the live pipeline (best-idea limits, market-cap weighting, the style classifier, the ESG rules), so changing one pipeline never changes the other. BT-only settings stay in their BT modules ([Backtesting](#backtesting)).
- **Scripts** keep their own run settings at the top of each script (see [Scripts](#scripts)).
- A value quoted in the methodology (`methodology/detailed.md`, Appendix A) is changed together with that document and the strategy documents generated from it.

---

## Environment variables

Set in a `.env` file at the project root (loaded with `python-dotenv`; it's git-ignored – ask an admin for the values). VS Code's launch configurations load the same file.

| Variable | Used for |
|----------|----------|
| `ENV_TYPE` | `development` or `production`. Chooses the database when no `--dev`/`--prod` flag is passed. The hosted cron passes `--prod` instead ([Hosting](#hosting)). |
| `PYTHONPATH` | The project root, so `modules.*` imports resolve when running scripts. |
| `SECRET_DATABASE_HOST` / `_PORT` / `_USER` / `_PASSWORD` | Development PostgreSQL server (also used by backtesting). |
| `SECRET_DATABASE_NAME` | Development live database (`best_ideas`). |
| `SECRET_DATABASE_NAME_BT` | Backtesting database (`best_ideas_bt`), always on the development server. |
| `SECRET_DATABASE_PROD_HOST` / `_PORT` / `_USER` / `_PASSWORD` / `_NAME` | Production PostgreSQL, used with `--prod` or `ENV_TYPE=production`. |
| `SECRET_MARKET_DATA_API_KEY` | FinancialModelingPrep API key (profiles, prices, market caps, screener, ESG, factors, FX). Calls are limited to 200 per minute by the client. |
| `SECRET_MAILGUN_ENDPOINT` / `SECRET_MAILGUN_API_KEY` | Mailgun, for the admin emails. |
| `SECRET_HOLDINGS_DATA_API_KEY` | FactSet – only for the one-off backtesting historical holdings download. |
| `SECRET_SEC_USER_AGENT` | The User-Agent sent to EDGAR (the [SEC active ETF list](#sec-active-etf-list)): a name and a contact email, e.g. `BI-Service admin@example.com`. The SEC refuses requests without one. |
| `SECRET_TOKEN_AUTH_SIGN` | Signing secret for `modules/core/token.py` (URL tokens). Not needed by the pipelines. |

---

## Hosting

The live cron runs on the hosting service's standard Python runtime (Python 3.13):

- the build installs the dependencies: `pip install -r requirements.txt`;
- the hosting service's cron job runs `python service_cron.py --prod` once a day – `--prod` points it at the production database (setting `ENV_TYPE=production` does the same) – and defines the `SECRET_*` environment variables.

Everything the pipeline reads comes from APIs (FMP, EDGAR), so it needs no browser. It used to run from a Docker image, only because scraping the managers' websites needed a headless Chromium and the operating-system libraries behind it.

The SEC refuses requests from the hosting service's shared outbound IPs, so the cron doesn't read EDGAR: the [SEC active ETF list](#sec-active-etf-list) is updated by hand once a month (the cron emails a reminder on the first). A dedicated outbound IP (a paid add-on) would let it run in the cron again.

---

## Python

### Virtual environment

Create a virtual environment at the command prompt with:
`python -m venv .venv`

Activate it with:
`.venv/Scripts/activate` (Windows) or `source .venv/bin/activate` (Linux/macOS)

Install the dependencies:
`pip install -r requirements.txt`

#### Reset the virtual environment
- At the terminal prompt: `deactivate`
- Delete the `.venv` directory
- Run at the terminal: `python -m venv .venv`
- Re-install the dependencies: `pip install -r requirements.txt` (or the module list below)
- Generate a new requirements.txt

#### Tell VS Code to use the venv's Python interpreter
- Press `Ctrl+Shift+P`
- Type **Python: Select Interpreter**
- Choose `.venv\Scripts\python.exe` (Windows)

### Modules

#### In use
`python-dotenv psycopg psycopg-pool psycopg-binary pydantic pandas openpyxl mailgun scikit-learn httpx bcrypt`

| Module | Used for |
|--------|----------|
| `python-dotenv` | Loading `.env` |
| `psycopg`, `psycopg-pool`, `psycopg-binary` | PostgreSQL access and connection pools |
| `pydantic` | Parsing JSON configuration (fund strategies) |
| `pandas`, `openpyxl` | Calculations and Excel exports |
| `mailgun` | Admin emails |
| `scikit-learn` | Value/growth style classifier (live and backtesting) |
| `httpx`, `bcrypt` | Web utilities and hashing (`modules/core/util.py`) |

##### FactSet modules
Used only once, for the backtesting historical holdings download:
`fds.sdk.utils fds.sdk.FactSetOwnership fds.sdk.Formula`

#### Package manager
Packages are installed with `pip`, for example:
`pip install python-dotenv`

Update `requirements.txt` with:
`pip freeze > requirements.txt`

To see a library's dependencies: `pip show library-name`

---

## Database

### Single source of truth

The database is the single source of truth: configuration (funds and strategies, benchmarks, the index funds and style reference ETFs), collected data and every result live there. We use the [psycopg](https://www.psycopg.org/) library for connection pool management and CRUD actions, and the [psycopg.rows](https://www.psycopg.org/psycopg3/docs/advanced/rows.html) utility to return rows as classes. Classes are created with the [dataclass](https://www.datacamp.com/tutorial/python-data-classes) decorator – one module per table under `modules/object/` (live) and `modules/bt/object/` (backtesting).

The authoritative schema is `modules/object/_db_schema.sql` (live) and `modules/bt/object/_bt_db_schema.sql` (backtesting).

### Databases

| Database | Server | Used by |
|----------|--------|---------|
| `best_ideas` | development (local) | live scripts and simulation by default |
| production database | production (Render) | the hosted cron, and scripts run with `--prod` |
| `best_ideas_bt` | development (local) | backtesting only |

### Main tables (live)

| Table | Contents |
|-------|----------|
| `provider`, `provider_etf` | The actively managed equity ETFs from the SEC list and FMP: their companies, profile, selection status and benchmark |
| `provider_etf_holding` | Their FMP holdings, one row per line per date, with the ticker each line resolved to |
| `ticker` | Companies/listings: identifiers, sector, country, style, ESG, invalid reason, master ticker, company market cap, turnover, verified share count, free float and float factor |
| `ticker_value` | Daily validated price and market cap (USD) |
| `categorize_etf`, `categorize_etf_holding`, `categorize_ticker` | Style reference ETFs, their holdings and constituents with factors |
| `screener_listing` | The weekly FMP large-cap screen: every line with its type, quote and (once registered) ticker |
| `screener_share_check` | The [share-count check](#share-count-check)'s gaps per screen: quote cap, stored cap, the deciding source (none: unconfirmed) and the count verified |
| `screener_company` | The weekly screen by company (built by the company builder): one row per company with its region and USD market cap |
| `benchmark`, `benchmark_holding` | Benchmark definitions (region, cap, style, minimum market cap) and their weekly weights |
| `benchmark_split` | The quarterly [market split](#the-market-split): each part's float-adjusted benchmark total and share |
| `best_idea` | Top 10 active-weight ideas per ETF, date and benchmark mode |
| `fund`, `fund_holding`, `fund_holding_change`, `fund_analysis` | Model funds, their holdings, buys/sells and the calculation snapshot |
| `universe_etf`, `universe_etf_holding`, `market_breakpoint` | The index funds (VTI, VEA, VWO), their weekly holdings snapshots with each company's float cap, and the market's size breakpoints per date and coverage |
| `sec_active_etf`, `sec_ncen_filing`, `sec_etf_classification`, `sec_nontransparent_filing`, `sec_share_count` | The active ETF list (one row per fund, from its latest N-CEN), the N-CEN filings read from EDGAR, each fund's FMP strategy, the single-fund prospectus filings carrying the non-transparent ETF legend (per series), and the shares outstanding on US filers' 10-Q / 10-K cover pages |
| `old_provider`, `old_provider_etf`, `old_provider_etf_holding` | The hand-configured providers and ETFs and their scraped holdings, kept from before the SEC/FMP tables replaced them (read only by the old-vs-new comparison of `current_sec_active_etfs.py`) |
| `batch_run`, `batch_run_log`, `log` | Run history, problems and log messages |

### Copy production data to development

**Holdings only (routine):** `python scripts/db_sync_dev_from_prod.py` copies the new holdings from production and remaps tickers; then run the pipeline stages you need against development.

**Full data copy** – in a CMD window and pgAdmin:
1. Create a data-only backup of the production database in a CMD window:
    > pg_dump -h dpg-d5do2kje5dus739gfud0-a.virginia-postgres.render.com -U admin -d best_ideas_eq6y --column-inserts --disable-triggers --data-only -f C:\Users\Yuval\Downloads\db_backup_data_only.sql
    - You will need the admin password – get it from render.com
    - pg_dump warns about circular foreign-key constraints on `ticker` (the self-referencing `master_ticker_id`). This is expected: `--disable-triggers` handles it, provided the restore runs as a superuser (step 3)
2. Truncate all the tables in the development database in pgAdmin:
    > call truncate_all_tables();
3. Back in the CMD window, restore the database **as the `postgres` superuser**:
    > psql -h localhost -p 5432 -U postgres -d best_ideas -f C:\Users\Yuval\Downloads\db_backup_data_only.sql
    - You will need the postgres password (set when PostgreSQL was installed locally)
    - Don't restore as `admin`: it isn't a superuser, so the dump's `DISABLE TRIGGER ALL` statements fail and `ticker` rows that reference a master row not yet inserted are rejected with `violates foreign key constraint "ticker_master_ticker_id_fkey"`

---

## Claude Code and the database MCP servers

Claude Code can query the databases directly through [MCP](https://modelcontextprotocol.io/) (Model Context Protocol) servers, which is useful for investigating data while working on the code. Three servers are used:

| Server | Database | Access | Implementation |
|--------|----------|--------|----------------|
| `postgres` | development `best_ideas` | read and write | `mcp/mcp-postgres-rw` (local, in this repo) |
| `postgres-bt` | `best_ideas_bt` | read and write | `mcp/mcp-postgres-rw` |
| `postgres-prod` | production | **read-only** | `@modelcontextprotocol/server-postgres` (official, via `npx`) |

`mcp/mcp-postgres-rw/index.mjs` is a small MCP server exposing one `query` tool that runs any SQL against the connection string it's given. The official server is read-only, so production goes through it deliberately.

### Setup

1. Install [Node.js](https://nodejs.org/) (LTS).
2. Install the local server's dependencies:
   ```bash
   cd mcp/mcp-postgres-rw
   npm install
   ```
3. Create `.mcp.json` in the project root (it's git-ignored because it contains passwords – never commit it):
   ```json
   {
     "mcpServers": {
       "postgres": {
         "command": "node",
         "args": ["mcp/mcp-postgres-rw/index.mjs", "postgresql://<user>:<password>@localhost:5432/best_ideas"]
       },
       "postgres-bt": {
         "command": "node",
         "args": ["mcp/mcp-postgres-rw/index.mjs", "postgresql://<user>:<password>@localhost:5432/best_ideas_bt"]
       },
       "postgres-prod": {
         "command": "npx.cmd",
         "args": ["-y", "@modelcontextprotocol/server-postgres",
                  "postgresql://<user>:<password>@<prod-host>:5432/<prod-db>?sslmode=require"]
       }
     }
   }
   ```
   Use `npx` instead of `npx.cmd` on Linux/macOS. The connection details are the same as the `SECRET_DATABASE_*` values in `.env`.
4. Approve the servers: Claude Code asks the first time it finds a project `.mcp.json`. To approve them automatically, add `"enableAllProjectMcpServers": true` to `.claude/settings.json` (also git-ignored).
5. Restart Claude Code (or reload the VS Code window) and run `/mcp` to check that all three servers are connected.

The tools then appear to Claude as `mcp__postgres__query`, `mcp__postgres-bt__query` and `mcp__postgres-prod__query`. To skip the permission prompt for queries, add them to `permissions.allow` in `.claude/settings.local.json` – keep the prompt for the read/write servers if you want to review statements that change data.

Project guidance for Claude (architecture, commands, conventions) is in `CLAUDE.md`.
