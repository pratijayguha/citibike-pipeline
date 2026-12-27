# Stations that moved (look back, 2026-12-27)

**Question:** Washington Pl & Greene St became Washington Square E in December 2026 and its history split across ids (`docs/modeling.md`, `dim_station`). How often does this happen?

**Answer:** about 47 times in a year. 68 stations stopped and had not reopened; 47 of them have a new station within 250 m that started soon after. The full list is in [`station_moves.csv`](station_moves.csv). These are matches on place and date, not confirmed moves, except where the list says so.

| Label | Stations | Meaning |
|---|---|---|
| strong | 16 | New station within 100 m and 7 days |
| possible | 31 | New station within 250 m, from 7 days before to 90 days after |
| unexplained | 21 | No new station nearby. 15 are still in the live feed but switched off |
| reopened | 13 | Went quiet in the trip data but renting again now, so not a move |

## How sure is this
- **Chance:** the same rule applied at the wrong time (91 to 188 days later) gives 2 matches, none within 100 m. So one or two of the "possible" rows are probably unrelated stations.
- **Public record:** Citi Bike's [service page](https://citibikenyc.com/service) names both ends of the move for 8 of the 47, and lists the old station as removed or relocated for 9 more. The other 30 are not on any copy I could read (today's page and the readable Internet Archive copies from 2026). The page shows recent changes only, so a missing row is not evidence against a move.

## Why it matters
- **Station rankings are wrong for moved stations.** Expected demand comes from last winter's trips, joined on `short_name` (D19). A moved station has a new `short_name`, so it gets no history. 46 of the 47 new stations have zero expected demand in `mart_rebalancing_need` and tie for last place. The old codes hold 3.4% of the city's expected departures (about 1,900 of 56,100 a day), and none of that reaches the ranking or the lost-demand estimates.
- **A truly new station looks the same.** 356 of 2,521 live stations have zero expected demand. Most of those are new, not moved. Zero there means "no history", not "no demand".
- **Single-station trends break** at the move.
- **City-wide trip and availability totals are not affected.**
- **False rebalancing visits:** one, at Washington Square E on 2026-12-25. No other visit falls within two hours of an id starting or stopping in the live data.

## What this cannot see
- **A change of id without a new `short_name`** before 2026-12-16. Trip files carry only `short_name`. The live data has one case, Washington Square E.
- **Exact dates.** Trips show first and last use, not removal. For stations that opened between 2026-12-01 and 2026-12-16 the list shows 2026-12-16.
- **Moves further than 250 m**, stations with under 100 trips, and stations that changed in the first two weeks of December 2025.
- **Short codes that lost a zero.** Some trip rows write `7388.10` as `7388.1`. Apart from three stations it is a few trips each, so it does not change the result.

## Run it again
`python analysis/station_moves.py --pages DIR` is read-only and scans a few GB. `DIR` holds saved copies of the service page and is optional.

**Not fixed.** The likely fix is a seed that maps old `short_name` to new, used by the demand baseline. This list is its first draft and needs a check by hand first.
