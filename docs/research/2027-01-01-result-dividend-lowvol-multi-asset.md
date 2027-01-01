# Result: Dividend Low-Vol (D) and Fixed-Weight Multi-Asset (G)

**Rules:** `2027-01-01-prereg-dividend-lowvol-multi-asset.md`, committed as `9d775d3` before prices were fetched.
**Numbers:** `outputs/paper_lab/allocation_study_analysis.json`, hash `da5ecbe417f35894b7661a98080d4c5ea30e6e31bfd03a23c368c30f4ce037e9`.
**Reproduce:** `python scripts/allocation_study.py run` (offline, frozen inputs).
**Deviations:** none. The diagnostics marked post-hoc below were added after the result and change no gate.

## Verdicts

- **D, hold dividend low-vol: FAIL.** It missed D2: its worst drawdown was 3.4 points shallower than CSI300, against the 5 required.
- **G, equal-weight four assets: PASS_UNCONFIRMED.** Gates 1-5 pass; the bootstrap interval includes zero. Paper tracking at most.

| Arm | Window | CAGR | Sharpe | Max drawdown |
|---|---|---|---|---|
| D dividend low-vol | 2013-12-20 to 2026-12-31 | 11.46% | 0.57 | -42.7% |
| CSI300 total return | same | 6.39% | 0.32 | -46.1% |
| G equal weight | 2005-01-04 to 2026-12-31 | 6.61% | 0.63 | -27.6% |
| CSI300 total return | same | 8.28% | 0.37 | -72.1% |
| CSI300/cash at G's volatility | same | 4.49% | 0.37 | -30.7% |

| Gate | D | G |
|---|---|---|
| 1 Sharpe | pass | pass |
| 2 Drawdown | **fail** | pass |
| 3 Both halves | pass (0.51 vs 0.49; 0.66 vs 0.09) | pass (0.69 vs 0.54; 0.58 vs 0.14) |
| 4 Start quarters | pass, 41/41 | pass, 76/76 |
| 5 Alpha in both halves / ex-gold | pass (0.9%, 9.8%) | pass (0.50 vs 0.37) |
| 6 97.5% interval, Sharpe difference | **fail**, -0.15 to +0.71 | **fail**, -0.02 to +0.53 |

Start quarters overlap heavily, so 41/41 and 76/76 are not independent confirmations.

## Reading D

- It fell almost as much as CSI300 in 2015-16. It did not act as a defensive holding in that crash.
- Nearly all the advantage is after mid-2020. In the first half alpha was 0.9% a year (t = 0.34).
- Low-vol added little to plain dividends: 11.5% vs 11.1% CAGR, alpha t = 0.66.
- The 2006-2013 backfill looks better (23.8% CAGR) and was excluded from the gates as planned.

## Reading G

- It gives up return for a smaller drawdown: 6.6% a year against 8.3% for CSI300.
- At equal volatility it beat the CSI300/cash mix by 2.1 points a year, with a slightly shallower drawdown.
- Gold matters. With gold's average excess return set to zero, Sharpe is 0.39 against 0.37, so most of the advantage goes. The gold-free version, which holds more treasury, is 0.50.
- All 44 weight cells beat CSI300 on Sharpe; equal weight ranks at the 64th percentile.
- 2026 was a poor year: -6.7%, with gold -21.7% and CSI300 -12.1%.
- Real ETFs since 2013-07-30 returned 5.60% against 5.67% modelled.

## Reported only, not promotable

- Half the equity sleeve in dividend low-vol, from 2013-12-20: 6.40%, Sharpe 0.74, drawdown -12.4%. G alone on that window: 5.84%, 0.62, -14.2%.
- Cross-asset rotation: 13.05% CAGR, Sharpe 0.63, drawdown -44.0%. Same Sharpe as G with far more risk.
- ChiNext 50/200 timing from 2013-12-20: 10.95%, 0.59, -37.9%. Daily correlation with G is 0.36.
- Annual rebalancing scored higher (0.71) than quarterly. Not adopted, since it was not the primary rule.

## Post-hoc checks

- A separate day-by-day recomputation of G from the raw CSVs matched: 6.61%, 0.634, -27.55%.
- 512890 beat its modelled index by 2.0 points a year. The gap is entirely 2019-2021 (+3.5, +8.2, +4.5 points) and about zero since. Fund NAV shows the same, so it is not a price or adjustment error. IPO-subscription income is a likely cause but was not verified. It should not be expected to recur.

## Limits

One country, one history and one data provider. Cash is a flat 1.8%. The treasury index is not the exact index 511010 tracks: the ETF lagged it in most recent years. Taxes are not modelled. The strategy ideas were proposed with knowledge of recent gold and dividend performance.

## Paper tracking

`scripts/multi_asset_paper_sleeve.py` records G daily from its first scheduled run, using the preregistered rule unchanged. The first row is labelled INCEPTION and earns nothing; there is no backfill. It is a record only: no promotion rule is attached, and a few quarters of data cannot confirm the result.
