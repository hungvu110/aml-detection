# reference

Reference data that no source generates. The silver transaction job reads it from the image (`/opt/aml/reference/`).

## rules.yaml

The rules of UC3 and their thresholds, one entry for each version on each source, with how they were chosen. The job `detect_rules` reads it. A version that
has raised alerts is never edited: add a new one.

R5 (`R5_R2`, `R5_R3`) lowers the size of a rule for customers of high risk: when that rule gets another version, R5 needs one too, and a test says so.

## risk_scorecard.yaml

How risky a customer is (UC1): the factors, their points and the tiers, with a version and with how they were chosen. The job `score_customers` reads it.
Cash is not a factor on purpose: in AMLGentex only launderers use it.

## graph_patterns.yaml

The graph patterns of UC4 and their thresholds, in the form of `rules.yaml`, with the comparison with chance that they were chosen from. The job `detect_graph`
reads it.

## screening.yaml

How close a name must be to a name of the sanctions and PEP list (UC2), with its version. The job `screen_names` reads it.

## fx_rate.csv

`usd_per_unit`: how many US dollars one unit of the currency is worth. One row for each currency and calendar month; a row holds from its
`valid_from` until the next one. The period is that of the IBM data in bronze: **1 Aug 2022 to 12 Jan 2023** (HI-Large and LI-Large; HI-Small is
1 to 18 Sep 2022). The January rate is the average of the whole month although the data stops on the 12th.

Each rate is the **average of the days of the calendar month**, from public sources (fetched 19 Dec 2026):

| Currencies | Source | How |
| --- | --- | --- |
| Euro, Swiss Franc, Yuan, Shekel, Rupee, UK Pound, Yen, Canadian Dollar, Australian Dollar, Mexican Peso, Brazil Real | European Central Bank, euro reference rates, monthly averages (`data-api.ecb.europa.eu`, dataset `EXR`, `M.<currency>.EUR.SP00.A`) | `usd_per_unit = (USD per EUR) / (currency per EUR)` |
| Ruble | Bank of Russia, official daily rate of the US dollar (`cbr.ru`, code R01235); the ECB has not published the ruble since March 2022 | `1 / mean of the daily rates`, business days |
| Bitcoin | Binance public market data, `BTCUSDT`, daily close (`data-api.binance.vision`); USDT is taken as one dollar | mean of the daily closes, every calendar day |
| Saudi Riyal | Fixed by the central bank at 3.75 riyal to the dollar | `1 / 3.75` |
| US Dollar | | 1 |

The data is synthetic, so what matters is that one rule is applied everywhere; the rates only have to be in the right order of magnitude and move
the way the real ones did. Changing a rate changes `amount_base` of silver, so a new rate means loading the transactions again.

## threshold_grid.yaml

The threshold test of UC6: which sets of parameters are tried for the rules above, on which days, and how one is chosen. The job `try_thresholds` reads it. Change it
only before the results are read; a changed file is another experiment.

## threshold_grid_ibm.yaml

The same for the rules on IBM, read by `try_thresholds_ibm`: the sets, the days, the limit of alerts a day, and the part of the accounts that is tried. How the sets are chosen is written in the file.

## transfer_model.yaml

The model that scores each ACH transfer of IBM: the days it learns from and is judged on, the part of the cases that is held back from it, and its settings. Read by `train_transfer_model`.
