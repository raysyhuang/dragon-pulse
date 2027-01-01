# Preregistration: Dividend Low-Vol (D) and Fixed-Weight Multi-Asset (G)

**Status:** frozen 2027-01-01, before any price or return for these tests was computed. Research only; changes no selector, cron, execution rule or order authority.
**Code:** `scripts/allocation_study.py` (committed with this document). Any later change to rules, windows or gates must be listed under "Deviations" in the result note.

## What was already known

This freezes the rules; it is not a blind test.

- Before freezing, only data coverage was inspected: dates, row counts, nulls, fees and index launch dates.
- House results already seen: single-stock low-vol failed on its longest window (Sharpe 0.42 at 6y, 0.11 at 7y); ChiNext 50/200 timing survived; ChiNext fell about 37% from 2026-08-10 to 2026-12-31.
- It is general knowledge that gold rose strongly in recent years and that dividend low-vol was popular after 2021. That may have influenced which ideas were proposed. The ex-gold gate and the backfill split exist for this reason.

## Data

Tushare daily closes, through 2026-12-31. All equity and bond series are total return.

| Role | Series | Annual fee deducted |
|---|---|---|
| Dividend low-vol | `H20269.CSI` (base 2005-12-30, **published 2013-12-19**) | 0.60% (512890) |
| CSI300 | `H00300.CSI` | 0.20% (510300) |
| Dividend, no low-vol | `H00922.CSI` | 0.60% |
| Treasury | `000012.SH` | 0.20% (511010) |
| Gold | SGE `Au99.99` spot | 0.60% (518880) |
| Cash | flat 1.8%/yr, the existing house assumption | included |

Index values before publication are backfilled by the index provider and may be flattering. They are reported separately and cannot pass a gate.

## Conventions

- 243 sessions/year. Sharpe is on returns in excess of cash.
- Cost: 5 bps on each side of every trade, all legs. Initial purchase not charged, in any arm.
- Gold is aligned to A-share sessions, last value carried forward.
- Halves split the gated window at its middle session.
- Start-date test: every quarter-start with at least 3 years remaining.
- Bootstrap: paired circular blocks of 120 sessions, 10,000 draws, seed 20270101. Two primary hypotheses, so the interval is 97.5% (Bonferroni). Blocks of 20 and 250 are reported, not gated.

## Hypothesis D

Hold dividend low-vol, no timing. Benchmark: CSI300 total return. **Gated window: 2013-12-19 to 2026-12-31.**

| Gate | Requirement |
|---|---|
| D1 | Sharpe above CSI300 |
| D2 | Max drawdown at least 5 points shallower than CSI300 |
| D3 | Sharpe above CSI300 in both halves |
| D4 | Sharpe above CSI300 from at least 80% of start quarters |
| D5 | CAPM alpha against CSI300 positive in both halves (rules out a pure low-beta effect) |
| D6 | 97.5% bootstrap interval for the Sharpe difference excludes zero |

## Hypothesis G

25% CSI300, 25% gold, 25% treasury, 25% cash, rebalanced at the close of the first session of each calendar quarter. Equal weight is chosen because it has no fitted parameter. Benchmark: CSI300 total return. **Gated window: 2004-12-31 to 2026-12-31.**

| Gate | Requirement |
|---|---|
| G1 | Sharpe above CSI300 |
| G2 | Max drawdown shallower than a CSI300/cash mix of equal volatility (rules out "it just holds less stock") |
| G3 | Sharpe above CSI300 in both halves |
| G4 | Sharpe above CSI300 from at least 80% of start quarters |
| G5 | Without gold (one third each CSI300, treasury, cash), Sharpe still above CSI300 |
| G6 | 97.5% bootstrap interval for the Sharpe difference excludes zero |

## Verdicts

- **FAIL:** any of gates 1-5 fails.
- **PASS_UNCONFIRMED:** gates 1-5 pass, gate 6 does not. Paper tracking at most.
- **CONFIRMED:** all six pass.

Expected power is low: 13 to 22 years of one market rarely gives a Sharpe interval that excludes zero. PASS_UNCONFIRMED is therefore the best likely outcome.

## Reported, never gated or promoted

- D on the backfilled period and the full history; D against the plain dividend index.
- G variants: half of the equity sleeve in dividend low-vol (from 2013-12-19); 60/40 CSI300/treasury.
- Cross-asset rotation as the control for strategy F: at each month's last session, pick the best trailing 126-session return among CSI300, gold and treasury, or cash if none beats cash; hold from the next session's close.
- G weight grid, each asset 10-40% in 10-point steps: the share beating CSI300 and where equal weight ranks. The best cell will not be adopted.
- Monthly and annual rebalancing; 10 and 20 bps costs; cash at 1.0%, 2.5% and 3.5%.
- Stress: gold's average excess return set to zero, its volatility kept.
- Existing ChiNext 50/200 timing on the common window, using the existing study's function.
- Worst calendar year and worst rolling 3-year return for each arm.

## ETF implementation check

Dividend-adjusted closes of the real ETFs against the modelled series: 512890 from its listing, and the G portfolio in 510300, 518880, 511010 and 511880 from the latest listing date among them. If the annual return gap is worse than -1.0 point, the verdict gains the suffix NOT_TRADABLE_AS_MODELLED.
