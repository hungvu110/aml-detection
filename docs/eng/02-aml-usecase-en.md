<!--
Exported from Claude Docs. Formulas were converted to $$...$$ so they render in
GitHub, VS Code (Markdown Preview Enhanced), Obsidian and Typora.

To get a PDF or HTML with the formulas and the diagrams:
  pandoc "02-aml-usecase-en.md" -o out.pdf --pdf-engine=xelatex -V mainfont="Arial" --toc
  (if a font is missing, swap Arial for "Segoe UI" or "DejaVu Sans")
  pandoc "02-aml-usecase-en.md" -o out.html --mathjax --standalone --toc
Run the command in the folder that holds both the md file and the images/ folder.
-->

# AML Transaction Monitoring — business explanation, metrics and use cases

## How the AML process works

AML (Anti-Money Laundering) is the process a bank uses to spot illegal money passing through its own system and report it to the authorities. This document keeps only the **six most important use cases**, and only ones that can be built end to end with free datasets.

![The AML process](../images/usecase-01-aml-process-en.png)

*Figure: the AML process — 5 steps, 1 feedback loop*

The biggest difference from a credit lifecycle: AML does not predict a number per customer, it raises **alerts for a human to review**. Every alert costs investigator time, so the real problem is catching as much laundering as possible with as few false alerts as possible. A synthetic dataset with complete labels lets you measure that, which a real bank struggles to do.

Laundering usually moves through three stages, and each use case targets one or more of them:

| Stage | What it means | In X's scenario |
| --- | --- | --- |
| Placement | Getting dirty money into the banking system | X deposits cash 10 times, each below the reporting threshold |
| Layering | Moving it through many accounts to erase the trail back to its origin | X → M1, M2, M3 → Y → offshore |
| Integration | Bringing it back in a form that looks legitimate | The money returns to X described as a "contract refund" |

### The six use cases

| Use case | Question it answers | Why it was chosen | Source · Mode |
| --- | --- | --- | --- |
| UC1 Customer risk scoring | Which customers need closer monitoring | Feeds every later step, and the data is already there | AMLGentex only · rule (a versioned scorecard) |
| UC2 Sanctions and PEP screening | Is this customer or counterparty on a prohibited list | Mandatory at every bank, and the lists are public and free | Both sources · rule (fuzzy name matching, not ML) |
| UC3 Rule-based transaction monitoring | Which transactions cross a threshold or look abnormal | The core of every real AML system, and pure batch | Both · rule (separate thresholds per source) |
| UC4 Graph pattern detection | Is there a suspicious network of transfers | The datasets carry pattern labels to measure against, and it is the most instructive technique here | Both · graph algorithms, not ML |
| UC5 Alert and case management | What does the investigator look at first | This is AML's main serving layer | AMLGentex only · rules to group cases, ML (M1) to rank them |
| UC6 Measuring and tuning thresholds | Which rules are worth keeping, which thresholds are sensible | Possible because the labels are complete — few real systems do this well | Both · statistics + ML (M1–M4, cross-domain evaluation) |

Dropped relative to an earlier list of ten use cases: a standalone ML scoring model (folded into UC6) and full case files with STR reporting (folded into UC5).

## The running scenario: X's account network

Every example in this document uses one hypothetical laundering network run by X, hidden among millions of ordinary transactions. All figures, names and thresholds are invented for illustration.

| Actor | Role |
| --- | --- |
| X | The ringleader, with 900 million VND of illegal money to clean |
| M1, M2, M3 | Three mule accounts, opened in the same week at the same address |
| Y | A shell company account that receives the money at the end of the chain |
| B | An ordinary customer on 25 million VND a month, used for comparison |

What happens over seven business days, 2 to 8 March 2026:

| Day | Transactions | The signal |
| --- | --- | --- |
| 02/03 | X deposits cash into X's account 10 times, 90 million VND each | Structuring: each deposit sits below the 100 million reporting threshold (threshold invented) |
| 03/03 | X transfers 300 million to each of M1, M2 and M3 | Fan-out: one source spraying out to many destinations |
| 04/03 | M1, M2 and M3 each transfer 290 million to Y within two hours | Fan-in, and money in then straight out (pass-through) |
| 06/03 | Y sends 850 million offshore, to a company connected to X | A transfer into a high-risk jurisdiction |
| 08/03 | That company sends 800 million back to X's account, described as a "contract refund" | Cycle: the money returns to where it started |

A note on 06/03: "a transfer into a high-risk jurisdiction" is a real-world signal but **not detectable with these two datasets**, because neither AMLGentex nor IBM has a country column. The transaction is still caught — by R2 (money in then straight out of Y) and by UC4 (it is one edge of the cycle) — but not by a geography rule. That is why rule R4 was dropped from scope. A later finding narrows the claim: the bank names in IBM's `HI-Large_accounts.csv` do name a country for most non-US banks, so a partial geography signal does exist on the IBM side. R4 stays out of scope until that coverage is measured on the real file.

In the same week B receives a 25 million salary, pays 6 million on a card and sends 5 million to a relative: no signal at all.

The AML system has to do four things with this scenario: detect each individual signal (rules and graph), gather the alerts into a single case for X, let an investigator confirm it and file a report, then use that outcome to judge which rules actually fired correctly.

## Terminology

The terms fall into three groups: customers, suspicious behaviour (typologies), and alert handling.

### Customers and screening

| Term | Abbreviation | What it means | Example |
| --- | --- | --- | --- |
| Know Your Customer | KYC | Collecting and verifying a customer's identity, occupation and source of funds when the account is opened | M1, M2 and M3 all gave the same address at opening |
| Customer / Enhanced Due Diligence | CDD / EDD | CDD is the ordinary level of checking. EDD is the enhanced version, for high-risk customers | Y is a company sending a lot of money offshore, so it needs EDD |
| Customer Risk Rating | CRR | A score or band (low, medium, high) that decides how closely a customer is watched | B: low. Y: high |
| Politically Exposed Person | PEP | Someone holding a prominent public office, and their close relatives. Not prohibited, but requires EDD | |
| Sanctions list | | A list of people and organisations that may not be transacted with (UN, US, EU and others) | If the company receiving Y's money is on the list, the transaction must be blocked |
| High-risk jurisdiction | | A country with a weak anti-money-laundering regime, usually taken from the FATF black and grey lists | Y sends 850 million to a country on the grey list |
| Fuzzy name matching | | Comparing names approximately, to catch different spellings of the same person | "Nguyen Van An" against "Nguyen V. An" |

### Suspicious behaviour (typologies)

| Term | What it means | In X's scenario |
| --- | --- | --- |
| Typology | A known pattern of laundering behaviour. Each rule or graph pattern targets one or a few typologies | All five rows below |
| Structuring (smurfing) | Splitting a transaction so each part stays below the reporting threshold | 10 deposits of 90 million each |
| Fan-out | One account transferring to many accounts in a short period | X → M1, M2, M3 |
| Fan-in | Many accounts transferring into one account | M1, M2, M3 → Y |
| Scatter-gather | Fan-out then fan-in: money disperses, then regroups at a different destination | X → M1, M2, M3 → Y |
| Pass-through (rapid movement) | Money arrives and almost all of it leaves shortly after, leaving a balance near zero | M1 receives 300 million and sends 290 million out within two hours |
| Cycle (round-tripping) | Money passes through a chain of accounts and returns to its origin | X → M → Y → offshore → X |
| Money mule | An account used only to pass money along for someone else | M1, M2, M3 |

### Alert handling

| Term | Abbreviation | What it means | Example |
| --- | --- | --- | --- |
| Transaction Monitoring | TM | Running rules and models over transactions to find suspicious signals, usually as a daily batch | Running at the close of 02/03 over all of that day's transactions |
| Rule / scenario | | A specific condition with a threshold and a time window | "Five or more cash deposits within 24 hours, each between 80 and 100 million" |
| Alert | | The record created when a rule matches. One customer may have several | X has 3 alerts from 3 different rules |
| Case | | A group of related alerts, investigated together | One case covering the whole network: X, M1–M3, Y |
| False positive | FP | An alert raised on a legitimate transaction | B is flagged for one large house-purchase transfer |
| False negative | FN | A laundering transaction that was not caught | The 08/03 transfer back to X matches no rule |
| Suspicious Transaction / Activity Report | STR / SAR | The report filed with the authorities when an investigation confirms suspicion. In Vietnam it goes to the State Bank's AML unit | X's case is filed as an STR |
| Above / Below The Line testing | ATL / BTL | Trying a higher or lower threshold to see how many true cases are gained or lost | Lowering the threshold from 80 to 70 million catches how many more |
| Label | | The verdict on whether an alert was right or wrong. A synthetic dataset carries one per transaction | The Is Laundering column in the IBM dataset |

## Metrics and formulas

Every AML effectiveness metric starts from one 2×2 table: did an alert fire, and was the transaction really laundering. The figures below are invented for a business day of 100,000 transactions, of which 120 really are laundering (about 0.12%, close to the rate in the IBM dataset).

| | Really laundering | Really normal | Total |
| --- | --- | --- | --- |
| Alert fired | TP = 60 | FP = 440 | 500 |
| No alert | FN = 60 | TN = 99,440 | 99,500 |
| Total | 120 | 99,880 | 100,000 |

TP (true positive) is a correct catch, FP a wrong one, FN a miss, TN a correct pass.

| Metric | Formula | Example | What it means for the business |
| --- | --- | --- | --- |
| Precision | TP / (TP + FP) | 60 / 500 = 12% | Of every 100 alerts an investigator opens, 12 are genuinely suspicious. Low precision wastes investigation time |
| Recall | TP / (TP + FN) | 60 / 120 = 50% | Only half the laundering is caught. Low recall is legal risk |
| False positive rate | FP / (TP + FP) | 440 / 500 = 88% | This is 1 − precision. Industry reports usually quote a very high figure here |
| Alert rate | alerts / transactions | 500 / 100,000 = 0.5% | Used to estimate how many investigators are needed |
| F1 | 2 × P × R / (P + R) | 2 × 0.12 × 0.5 / 0.62 = 0.19 | Combines precision and recall into one number for comparing options |
| Alert-to-STR rate | STRs / alerts | 8 / 500 = 1.6% | What real banks actually track, because they lack the complete labels a synthetic dataset has |

### The formulas

$$
Precision = \frac{TP}{TP + FP} = \frac{60}{500} = 0.12 \qquad Recall = \frac{TP}{TP + FN} = \frac{60}{120} = 0.50
$$

$$
F_1 = \frac{2 \times Precision \times Recall}{Precision + Recall} = \frac{2 \times 0.12 \times 0.50}{0.62} \approx 0.19
$$

### The trade-off when a threshold moves

Lowering a rule's threshold catches more, but alerts rise sharply. This is UC6's problem. An invented example for the structuring rule:

| Lower bound per deposit | Alerts | TP | Precision | Recall |
| --- | --- | --- | --- | --- |
| 90 million | 200 | 30 | 15% | 25% |
| 80 million | 500 | 60 | 12% | 50% |
| 70 million | 1,200 | 84 | 7% | 70% |

Going from 80 down to 70 million lifts recall by 20 percentage points but multiplies alerts by 2.4. Which threshold to pick depends on how many investigators there are and how much risk the bank accepts.

### At which level you measure

The same system can be measured at three levels, and they give different numbers:

- **Transaction level:** one label per transaction. Both AMLGentex and IBM carry labels here, but they mean different things: IBM's label is transitive and AMLGentex's is not, so precision measured on the two sources is not directly comparable.
- **Account level:** an account with at least one laundering transaction counts as bad. Closer to how a real bank works, since investigators look at customers.
- **Pattern level:** did you catch a whole network like X, M1–M3, Y, or only fragments of it. Both sources carry case-level ground truth for this.

Report both transaction level and account level, and always state which level a number refers to.

## Group 1: knowing the customer and detection (UC1–UC4)

This group turns customer and transaction data into suspicious signals. UC1 and UC2 look at the customer, UC3 and UC4 at the transactions. All of them run as a batch on each business day.

![The detection group](../images/usecase-02-detection-en.png)

*Figure: the detection group — UC1–UC4, 2 data sources, 1 raw alert table*

UC1's risk tier does not raise alerts directly. It lowers rule thresholds for high-risk customers in UC3, and sets priority in UC5.

### UC1. Customer risk scoring

- **Purpose:** sort customers into low, medium and high risk, so you know how closely to watch them.
- **Input:** AMLGentex KYC (age, declared income, opening balance), the share of cash and of cross-bank transactions, transaction history. There is no geography factor any more: neither source has a country, and AMLGentex's `city` column is a synthetic city, not a country.
- **How:** add up three groups of factors. Profile (0–40): age, declared income, balance against income. Channel (0–30): share of cash and share of cross-bank transactions. Behaviour (0–30): counterparty count, volume against the peer average. From 60 is high, 30–59 medium (the scale and the thresholds are invented). Re-run daily, keeping the history of tier changes.
- **Output:** a risk tier per customer per day, with the component scores so the result can be explained.
- **Example:** Y declares a low income but receives and sends many times that amount, mostly in cash and through another bank: profile 35, channel 25, behaviour 20, total 80, high. B transacts only within the same bank with a few known people, amounts matching income: total 10, low.
- **Data note:** UC1's full scorecard runs on AMLGentex only, which is the source with age, declared income and opening balance. With no risk tier on IBM, rule R5 has nothing to lower its threshold against there.
- **Reduced IBM variant (optional, off by default):** IBM does have `entity_type`, parsed from `Entity Name`, so a score built from customer type plus the behavioural factors is possible in principle. That scorecard is missing age, income and opening balance, which makes it a **different** scorecard: the two sources' scores would not be directly comparable. If it is run, it needs its own tier name and must stay out of the 2x2 cross-domain matrix.

**What runs (1 January 2027): UC1 on AMLGentex,** the first task of the DAG `detect_rules_amlgentex`, one month at a time, to `gold.customer_risk_daily`. The bands and the points are in `reference/risk_scorecard.yaml`. They were chosen from how the 10,000 customers are spread, never from the labels.

- **Profile (0–40):** age (under 25, or 75 and over), declared income, opening balance against income. **Behaviour (0–30), over 30 days:** counterparties, and volume against customers of a similar income (five groups).
- **Cash is left out, because it gives the answer away.** In the simulator of AMLGentex only launderers ever pay in cash: 871 transactions of 20 accounts. A point for cash would be a label in disguise. The same holds for every rule and model on this source.
- **The channel group is always 0.** Without cash only transfers to other banks are left, and this set has one bank. The most one can have is therefore 70; the thresholds stay 60 and 30.
- **What comes out in 2025:** on a day about 43 customers are HIGH (0.4 percent) and 1,320 MEDIUM (13 percent). Over the year 247 are HIGH at least once.
- **The names stay closed.** Age, income and opening balance are copied to `features.account_profile`, because `silver.account_ext` holds the names and `svc-detect` may not read it.

### UC2. Sanctions and PEP screening

- **Purpose:** find customers or counterparties whose name matches a sanctions or PEP list.
- **Input:** the OpenSanctions bulk download and a list of customer names. Neither AMLGentex nor IBM has real names, so a job that runs once, with a fixed seed, generates names and plants names from OpenSanctions among them. That way you know the right answer in advance and can measure against it. UC2 runs on **both sources**, each with its own answer key. Design decided on 10 Dec 2026:
  - **AMLGentex:** every account gets a Faker name; Faker names that happen to resemble the list (match score ≥ 0.85) are regenerated, so there are no real matches outside the answer key. **IBM:** the original `Entity Name` (of the form "Corporation #82502") is kept, and only the chosen entities are renamed; person names go to Individual entities, organisation names to the other legal types.
  - **Snapshot:** planting and scoring use one fixed snapshot S0, taken before the simulation starts, using only entities that stay on the list for the whole simulated period. One newer snapshot is added only to demonstrate re-screening when the list changes.
  - **Volume:** about 500 names per source. For AMLGentex this makes the share of customers matching the list much higher than in reality; accepted so that recall per alteration type is stable.
  - **Choice of accounts:** random, independent of the SAR label, so that a model cannot learn "name match means laundering".
  - **Name alterations:** `EXACT`, `TYPO` (1–2 characters wrong), `TOKEN_SWAP` (word order swapped), `INITIAL` (middle name shortened), `TRANSLITERATION` (different transliteration or diacritics), `ALIAS` (one of the aliases). The answer key records `planted_snapshot_date` and `perturbation_type`, so UC6 can measure recall per type.
- **How:** normalise the name (strip diacritics, lowercase, sort the words). Block on the first few characters so you do not compare every pair. Score similarity (Jaro-Winkler, for instance). From 0.92 counts as a match; 0.85–0.92 goes to a human (thresholds invented). When the list updates, every existing customer has to be screened again.
- **Output:** a hit table with the customer, the list record, the score and the list version. A confident match becomes an alert.
- **Example:** the counterparty receiving Y's money is generated as "Global Trade Hldg Ltd" and the list holds "Global Trade Holding Limited". After normalisation the score is 0.94, so an alert is raised.

**How it runs (30 Dec 2026).** The DAG `screening`, by hand: `load_watchlist` puts the snapshot of landing in `aml_shared.reference.watchlist_entity`, then each source is screened into `gold.screening_hit`. What differs from the above, and why:

- **The list:** the people and organisations of OpenSanctions under sanctions or politically exposed, 745,000 entities with 1.13 million names (snapshot of 10 Dec 2026). The original file is not copied into a table: it is 2.4 GiB, and it stays pinned where the data is generated.
- **No blocking.** 11,500 names against the whole list take about 4 minutes of one core, and a block on the first characters would lose the names that differ there. Above 100,000 names the job stops and says that it needs blocking.
- **The score is noisy.** A first and last name taken at random has about 200 names of the list at 0.85 or more, and 5 at 0.92 or more (measured with made-up names). So every match of an account is kept, because people share names and the one under sanctions may be any of them, but only the 5 closest reviews; `n_candidates` says how many entities there were.
- **The thresholds** are in `reference/screening.yaml`, with a version. They are those above and were not tuned; UC6 measures them against the planted names.
- **IBM:** an entity that is only a number ("Corporation #82502") has no name to screen and is left out.
- A hit has the account and the name of the list, not the name of the customer. For a match the two are nearly the same, so whoever reads `screening_hit` learns about what that customer is called: that is what a screening finds. `MATCH` becomes an alert in UC5, `REVIEW` goes to a person.

### UC3. Rule-based transaction monitoring

- **Purpose:** catch known behaviours with simple conditions that are easy to explain to an auditor. This is the core of most real AML systems.
- **Input:** normalised transactions in `silver.transaction` (payment type, converted amount, cross-bank flag), the risk tier from UC1 where the source has one, and the rule configuration in `aml_shared.config.rule_config`.
- **How:** aggregate per account over sliding windows (1, 7 and 30 days), then compare against the thresholds in the configuration table. Thresholds live outside the code and carry versions, so UC6 can try new ones without a code change. Each alert records which rule, which version, which variant, the observed value, and the transactions that caused it. A note on time granularity: AMLGentex is accurate only to the day (`ts_granularity = DAY`), so any hour-based window on that source has to round to days; the `ts_granularity` column exists so a job knows that instead of quietly computing the wrong thing.
- **Output:** raw alerts at account level.

The starting rule set. Thresholds are invented and would be converted into the dataset's own currency unit for real use:

| Rule | Condition | Window | Typology | Catches X? | Usable sources |
| --- | --- | --- | --- | --- | --- |
| R1 Cash structuring | 5 or more cash deposits, each from 80% to just under 100% of the reporting threshold | 1 day (AMLGentex) · 24 hours (IBM) | Structuring | Yes, on 02/03 | AMLGentex, IBM |
| R2 Money in then straight out | Money out ≥ 90% of money in, and money in ≥ 200 million | 2 days (AMLGentex) · 48 hours (IBM) | Pass-through | Yes, M1–M3 on 04/03 | AMLGentex (balance variant), IBM (flow variant) |
| R3 Many counterparties | Sending to or receiving from 3 or more new accounts | 1 day (AMLGentex) · 24 hours (IBM) | Simple fan-out, fan-in | Yes, X on 03/03 and Y on 04/03 | AMLGentex, IBM |
| R4 High-risk counterparty | Sending to or receiving from a bank on the FATF list, or a bank whose `bank_category` is `CRYPTO_EXCHANGE` | 1 day | High-risk jurisdiction, crypto exposure | No (X never deals with this group) | IBM only (needs `silver.bank`) |
| R6 Slow spread | 3 or more accounts first met within the window, each paid a large sum | 28 days | Fan-out over weeks | No | IBM |
| R7 Gathering (not in use) | 4 or more accounts first met within the window, each paying in a large sum | 28 days | Fan-in over weeks | No | IBM |
| R5 High-risk customer | As R1–R3, but with thresholds 30% lower if the UC1 tier is high | As the underlying rule | Combination | Y is caught earlier | AMLGentex only (needs UC1's risk tier) |

**What runs (30 Dec 2026): R2 and R3 on AMLGentex**, the DAG `detect_rules_amlgentex`, one month at a time, alerts in `gold.alert_raw`. The thresholds are in `reference/rules.yaml`, a file of the repository: a pull request is the approval of a threshold, until UC6 proposes thresholds and needs the table `aml_shared.config.rule_config`. Measured on the data, they differ from the table above:

- **R1 cannot fire on AMLGentex.** Nobody pays cash in: its 871 cash transactions all go out, and none is above 1,118. R1 comes with IBM, where 10 percent of the transactions are cash.
- **Only transfers between two accounts count.** A salary comes from outside and daily spending goes outside, so with them R2 raises 2,430 alerts instead of 177.
- **R2 has no balance variant.** In AMLGentex a balance changes by exactly the amount of each transaction, so the balance says what the flow says. `features.account_daily_agg_ext` is not built.
- **First thresholds:** R2, 1,000 in (a transfer has a median of 594) and 90 percent out within 2 days; R3, 3 new counterparties in one day. They were chosen by the number of alerts, about one a day for 10,000 accounts, **never by looking at the labels**. R2 has a second version since 1 January 2027, chosen by the threshold test of UC6 (below): 2,000 in and 90 percent out within 5 days. The first one still runs as `SHADOW`: its alerts are marked `is_shadow` and are measured, and UC5 leaves them out. Until UC5 exists, whoever reads `gold.alert_raw` directly filters on `is_shadow = false`.
- **R5 (1 January 2027) is two rules, `R5_R2` and `R5_R3`:** R2 and R3 with their size 30 percent lower, for customers who were HIGH **the day before** (the tier of the day itself is made with the money of the alert). The window and the share of R2 stay, and what the rule itself raised is not raised again. `R5_R2` (1,400 in) adds 16 alerts in 2025. `R5_R3` (2 new counterparties, since 30 percent less than 3 is 2.1) would add 189, half of all alerts in use, so it runs as `SHADOW`. Measured the same day: `R5_R2` has 2 right alerts of 16 and catches one more laundering case (33 instead of 32 of 70); `R5_R3` has 6 of 189. Both stay as they are.
- The rules read the transactions, so `features.account_txn_window_daily` is not needed here. It comes with the ranking model.

**What runs on IBM since 2 January 2027** is version 2 of R2 and R3, with R4 and R6. R2: from 10,000 dollars in by ACH, 80 to 125 percent of it out by ACH, within 35 days. R3: 4 new receivers by ACH within 7 days. The threshold test chose them together, by the labels, for the most laundering cases under 1,200 alerts a day:

| | Alerts a day | HI-Large: cases, laundering transactions | LI-Large: cases, laundering transactions | Right alerts, HI / LI |
| --- | --- | --- | --- | --- |
| Version 1, 1 August to 30 September | 840 | 4.6%, 1.0% | 3.3%, 0.5% | 1.9% / 0.5% |
| **Version 2, the same days** | 1,034 | 68.2%, 20.2% | 49.5%, 7.0% | 33.1% / 9.3% |
| Version 1, 1 October to 5 November | 262 | 4.3%, 1.0% | 3.2%, 0.4% | 8.2% / 1.5% |
| **Version 2, the same days, looked at once** | 960 | 46.3%, 19.8% | 44.1%, 7.7% | 49.5% / 17.4% |

- **It held on the days kept apart.** The cases of HI-Large there are the last transactions of 514 that began before October, so fewer of them are caught; the share of the laundering transactions is the same as before.
- **R1 is on trial (`SHADOW`):** in 97 days it raised no right alert. R4 was not tried.
- **Most of the gain comes from looking at ACH only and for weeks.** ACH carries most of the laundering because the data was made so. On real payments expect less.

- **R6 is in use beside them since 2 January 2027:** 3 accounts first met within 28 days, each paid 5,000 dollars or more by ACH. R2 and R3 can see the shape of 62 percent of the cases of HI-Large: none of the fan-ins, and a third of the fan-outs, because those take a month. With R6 the three catch 73.0 and 53.5 percent of the cases on 1 August to 30 September, for 1,152 alerts a day. On 1 October to 5 November R6 alone raised 55 alerts a day, of which 92 and 61 percent were right; the three together were not measured there.
- **R7 is not in use.** Money gathered from many looks like a shop: of its alerts 29 and 9 percent were right on the days kept apart. The owner had first chosen R2, R6 and R7 without R3; on those days that caught 45.5 and 49.0 percent of the cases, not clearly better than 46.3 and 44.1 for R2 and R3.
- **What more recall costs with rules** is in `reference/threshold_grid_ibm.yaml`, as a price list: 85 percent of the cases of August and September take about 3,745 alerts a day.

Version 1, which follows, was the start.

**Written for IBM (1 January 2027): R1, R2, R3 and R4,** the DAG `detect_rules_ibm`, one day at a time, from 1 August to 5 November 2022. A rule is the same code on both sources, and each source has its own thresholds and versions. Those of IBM were chosen from the amounts and the number of alerts of HI-Small, **never from the labels**, with the same aim of about one alert a day for 10,000 accounts:

| Rule | IBM, version 1 (US dollars) | Alerts a day on HI-Small, from the third day | Why not the value above, or that of AMLGentex |
| --- | --- | --- | --- |
| R1 | 3 cash payments of 8,000 to just under 10,000 in 2 days | 0 (3 in all, on the first two days) | 5 in a day find nothing. In 5 days 811 accounts have 5, always from one payer, one each working day: a habit of the generator |
| R2 | 500,000 in, 90 to 110 percent out, in 2 days | 22 | Without an upper end most are accounts that send far more than they received |
| R3 | pays 3 new accounts in a day, or is paid by 75 | 16 | 3 in both directions are 837 a day: many accounts are always paid by many |
| R4 | 5 million to and from crypto exchanges in a day | 13 | Without an amount it is 839 a day |

- **Windows are whole days, not hours.** The time of IBM, in minutes, decides what came first: money that left in the morning is not passed on from what came in the afternoon.
- **R1 is likely to stay almost silent.** IBM has cash, but hardly any that is split. In it cash comes from another account, not over a counter.
- **R3 raises nothing on the first 2 days of each variant,** when every counterparty is new.
- **R4 has no FATF branch.** No bank of IBM is in a country that was on a FATF list in those months. An account that is itself at a crypto exchange is left out.
- **The days after 5 November 2022 are left out.** A few transactions there only finish what had begun, so they would say little about a rule.

R4 comes back into scope now that the real files have been measured, but it is **no longer a pure geography rule**. The reason: IBM's `silver.bank` can assign a country to 97.7 percent of accounts (59.9 percent from names that carry a country, 37.8 percent inferred from a US naming style, recorded in `bank_country_source`) — coverage is more than sufficient. But the 31 countries present are almost all major economies and **none sits on the FATF black list**, so the geography branch will fire almost never.

What the data does carry is the `Crytpo Bank` group — 220,335 accounts, 2.3 percent — separated out as `bank_category = CRYPTO_EXCHANGE`. Crypto-exchange exposure is a real AML typology and is measurable here, so R4 covers both branches: the FATF list (kept because it is the correct business rule, even if it rarely matches) and the crypto counterparty (the branch that actually runs). R4 is an **IBM-only** rule, symmetrical with R5 being AMLGentex-only.

`bank_country` also opens one feature M1–M4 can use immediately without any rule: **cross-border transactions**, where the two sides sit in different countries. That feature covers 97.7 percent and does not depend on the FATF list at all.

The money returning to X on 08/03 matches no rule, because taken on its own it is an ordinary incoming payment. You only see it by looking at the whole chain, which is UC4's job.

### UC4. Graph pattern detection over transfers

- **Purpose:** catch networks that per-account rules cannot see: scatter-gather, cycles, multi-layer mule chains.
- **Input:** transactions as directed edges, taken from `silver.account_edge_daily` (from account, to account, amount, time). Both sources carry case-level ground truth: AMLGentex through `alert_models` (with role and phase), IBM through `HI-Large_Patterns.txt`. That makes UC4 the only use case that runs in full on both sources, with recall measurable on each.
- **How:** build the graph for a window of the last few days. Fan-in and fan-out come from a vertex's in- and out-degree. Scatter-gather looks for two-step paths, A → several intermediaries → B. Cycles look for loops of at most 4–5 edges, with time increasing along the direction of the money and the amount decreasing, since fees are taken. On Spark, either GraphFrames motif finding or your own joins over the edge table. Capping both the path length and the time window is mandatory; without it the number of paths explodes.
- **Output:** network-level alerts, with the accounts and edges belonging to the pattern.
- **Example:** within a 7-day window, the cycle X → M1 → Y → offshore company → X is found: 4 edges, time increasing from 03/03 to 08/03, and the amount falling at each step (900, 870, 850, then 800 million). At the same time X → M1, M2, M3 → Y is a scatter-gather. Both alerts belong to the same network as the R1–R3 alerts, so UC5 will group them together.

**What runs (31 Dec 2026): cycles and scatter-gathers on AMLGentex**, the second task of the DAG `detect_rules_amlgentex`, one month at a time. A hit is a row of `gold.graph_pattern_hit` with all its accounts, and one alert with the same id in `gold.alert_raw`, on the account the money started from. The thresholds are in `reference/graph_patterns.yaml`. What differs from the above, and why:

- **How the thresholds were chosen.** Never from the labels. The edges were compared with the same edges after their days were shuffled: who pays whom and how much stays, only the order in time is broken, so what is still found is chance.

| Pattern | Window | Hits in the year | After shuffling the days |
| --- | --- | --- | --- |
| Cycle of 3 to 5 accounts | 14 days | 99 | 3 to 8 |
| The same, and the amount falls at each step | 14 days | 22 | 0 to 1 |
| Scatter-gather with 2 or more middlemen | 14 days | 66 | 0 to 6 |
| The same with 3 or more | 14 days | 4 | 0 |
| Chain of 3 transfers that pass on 80 to 100 percent | 14 days | 407 | 323 |

- **14 days, not 7.** Seven days find 29 cycles and 9 scatter-gathers. In 28 days about one hit in seven is chance.
- **The amounts are evidence, not a condition.** Falling amounts would lose three cycles of four. The hit says how much was sent and how much arrived.
- **No mule chains.** Chance makes nearly as many, so an alert on a chain would tell nothing. Rule R2 sees the single account that passes money on.
- **Fan-in and fan-out** are rule R3.
- **IBM comes later:** it has accounts with thousands of counterparties, which need a cap before the edges are joined with themselves.
- The two tasks run one after the other, because both write `alert_raw`.

## Group 2: alerting, investigation and tuning (UC5–UC6)

This group is AML's main serving layer. UC5 turns hundreds of raw alerts into one queue of cases for an investigator. UC6 uses the investigation outcomes to measure and adjust the rules.

![Alerting, investigation and tuning](../images/usecase-03-alerting-en.png)

*Figure: alerting, investigation and tuning — UC5–UC6, 1 feedback loop*

There is no real investigator in this project. The labels already in the dataset stand in for the investigation verdict, so the feedback loop still runs end to end.

### UC5. Alert and case management

- **Purpose:** an investigator can only handle so many cases a day, so duplicate alerts have to be merged and the most dangerous case put at the top.
- **Input:** raw alerts from UC2, UC3 and UC4; the risk tier from UC1; the related transactions.
- **How:**
  1. Deduplicate: same rule, same account, same window keeps one alert.
  2. Group into cases: accounts that have alerts and transacted with each other inside a 7-day window go into the same case (a connected component over the graph of alerted accounts).
  3. Score the case: a weighted sum over the distinct rules that fired, the customer's risk tier, the total amount, and the number of distinct typologies. Several rules of different kinds firing on one network is usually more trustworthy than one rule firing repeatedly.
  4. Push into the queue: each case carries a status (New, In review, Closed, STR filed), an owner, a deadline, and its evidence (the transactions, a small graph of the network, the KYC data).
  5. Record the decision: the verdict and its reason are stored, then loaded back into the lakehouse for UC6.
- **Simulating the investigator:** a case counts as suspicious if at least one of its transactions carries a laundering label. For prioritisation to mean anything, assume only the first N cases in the queue are handled each day (50, say), with the rest carrying over.
- **Serving:** the queue has to be read and written, so it is synchronised from gold into an operational database (Postgres), with a simple interface for opening a case and choosing a verdict.
- **Example:** X's network produces 9 raw alerts: R1 on X, R3 on X and Y, R2 on M1, M2 and M3, a name match from UC2, and a cycle and a scatter-gather from UC4. All of them merge into 1 case covering 5 accounts and 4 distinct typologies, scoring 95 out of 100 and heading the queue on 08/03. The investigator confirms suspicion and files an STR. Meanwhile B's R3 alert (transfers to three relatives around Tet) scores 15 and is closed with the reason "family behaviour".

### UC6. Measuring effectiveness and tuning thresholds

- **Purpose:** know which rules are worth keeping, which only generate noise, which typologies are being missed, and which thresholds fit the number of investigators available.
- **Input:** alerts and cases (UC5), transaction-level labels in `aml_labels`, typology labels (`modelType` for AMLGentex, the pattern file for IBM), and the rule configuration. AMLGentex additionally has legitimate-behaviour labels (`normal_pattern`), which answer a question IBM cannot: which kind of normal behaviour are the false alerts landing on.
- **How:**
  1. Per rule: alert count, precision, and the true positives only that rule caught (its unique contribution). A rule with low precision and a unique contribution near zero is a candidate for retirement.
  2. Per typology: the whole system's recall. A typology with low recall shows where a rule is missing.
  3. Threshold backtesting: re-run UC3 over past days with several threshold sets and record the results in an experiment table. This only works if re-running an old day reproduces the same result.
  4. Alert ranking with ML: train gradient boosting on UC3 and UC4 features to score alerts, splitting train/val/test by time. Four models: M1 trained on AMLGentex's full feature set (champion), M2 on IBM's full set (benchmark), M3 and M4 on the shared feature set only, to measure across domains. The results of all four go into `aml_analysis.evaluation.cross_domain_eval` as a 2×2 train × test matrix.
- **Output:** rule effectiveness per period, a typology × rule matrix, and the threshold experiment results. The chosen threshold is written as a new version in the rule configuration table.
- **Example:** one month's results (figures invented):

| Rule | Alerts | TP | Precision | TP only this rule caught | Verdict |
| --- | --- | --- | --- | --- | --- |
| R1 Cash structuring | 1,200 | 180 | 15% | 90 | Keep |
| R2 Money in then straight out | 3,000 | 270 | 9% | 150 | Keep, try raising the money-in threshold |
| R3 Many counterparties | 6,000 | 120 | 2% | 5 | Mostly already caught by UC4, candidate for retirement |
| UC4 Cycle | 400 | 160 | 40% | 140 | Keep, the only way to catch a cycle |

R3 generates the most alerts while catching almost nothing on its own, so dropping it saves 6,000 alerts a month at the cost of 5 true positives. A real bank can rarely build this table, because it does not know which laundering transactions it missed. A synthetic dataset tells you.

**What runs (1 Jan 2027): the measurement.** The DAG `measure`, by hand, as `svc-eval`: steps 1 and 2 above and the false alerts by normal behaviour, for each month and for the whole range, and the planted names of UC2. The numbers are totals in `gold.rule_performance`, `gold.typology_coverage`, `gold.fp_by_normal_pattern` and `gold.screening_performance`; no account and no transaction is in them. It changes no threshold.

- **IBM has a DAG of its own,** `measure_rules_ibm`, for R1 to R4. Each data set (HI-Large, LI-Large, HI-Small) is measured alone, with its name in the key of the two tables, because each has its own share of laundering and a number for the three together would describe none of them. There is no table of false alerts by normal behaviour, since IBM has no labels of it. The job refuses a range with a day on which the rules did not run. Do not compare the precision with that of AMLGentex: the labels of IBM are transitive.
- **Three levels, not two.** ALERT is added to TXN and ACCOUNT: of 100 alerts, how many were worth opening. An alert is right when at least one of its transactions is laundering. It has no recall, because nobody can say how many alerts there should have been.
- **`base_rate` stands beside the precision of transactions and accounts:** what somebody who picks them blindly would get right. It counts all transactions, also the salaries and the spending, which the rules do not look at. A rule at 15 percent is good when the base rate is 0.1 percent, and useless when it is 15.
- **A case is caught** when a rule in use pointed at one of its transactions, whenever that was. `detected_by` gives for each rule how many cases it caught: the typology × rule matrix.
- **An alert of UC4 counts for one account,** the one the money started from, so at ACCOUNT level a cycle of four accounts finds at most one. TXN and the cases show the rest. An account is right when it laundered in the same period: in the first days of a month an alert can look wrong because the laundering was in the month before, so read this level on the whole year.
- **UC2:** a planted name is found when the hit is on the entity that was planted. Precision on AMLGentex says little: its other names were made so that they are not close to the list.
- **Not yet:** the ranking model (step 4).

**The threshold test (step 3)** is the DAG `try_thresholds`, by hand, as `svc-eval`. `reference/threshold_grid.yaml` says which sets of parameters are tried, on which days, and how one is chosen; it is merged before anybody looks. Each set is run by the code of the detection itself, and its totals go to `gold.threshold_experiment`.

**IBM has a test of its own,** the DAG `try_thresholds_ibm` with `reference/threshold_grid_ibm.yaml`. The owner wants recall before precision (1 Jan 2027), so the sets are chosen together: the most laundering cases caught under 1,200 alerts a day for HI-Large and LI-Large, the mean of the two. Up to 1,500 are allowed when each extra case costs at most 50 alerts. One set of each rule, or none. It is tried on 1 August to 30 September, because a case lasts 28 days at the median and 70 at most, and confirmed once on 1 October to 5 November. Every account that launders is tried, and one in ten of the others, whose alerts count ten times: what is right is exact, and the number of alerts is an estimate. R2 and R3 may look at ACH transfers only, which carry most of the laundering of IBM; that is how the data was made, and real payments would show less. R2 may also count only what is moved with a counterparty met in the same days, because rent and wages come from and go to the same accounts. R4 is not tried, because `svc-eval` does not read the banks.

- **Two parts of the year.** All sets are tried on 1 January to 5 November. The last 8 weeks are measured once, for the version in use and the suggested set of each rule; the job refuses a second time. Merge no new threshold between the two: the job then stops, because the suggestion would have nothing to be compared with.
- **The choice:** at least as many laundering cases as the version in use, then the highest share of right alerts. The job suggests; a person approves, with a pull request on `reference/`.
- **`min_returned_share` is new for CYCLE,** and no version uses it yet: what comes back is at least that share of what was sent, and not more than it.
- **Three limits.** The totals of the whole year were read before this test was written, so the last 8 weeks are a weaker proof than in document 07. With 10 cases of each kind in a year, one case more or less is chance. And an alert of the first weeks of the holdout can rest on transactions before it, the more so the longer the window of the set.

**What the test said (1 January 2027),** experiment `d0683f16c129`, right alerts of all alerts and laundering cases caught:

| Rule | Set | 1 Jan – 5 Nov (60 cases) | 6 Nov – 31 Dec (10 cases) | Decision |
| --- | --- | --- | --- | --- |
| R2 | 1,000 in, 2 days (version 1) | 12 of 166, 10 cases | 2 of 11, 3 cases | `SHADOW` |
| R2 | 2,000 in, 5 days (version 2) | 12 of 37, 10 cases | 3 of 5, 4 cases | In use |
| CYCLE | 14 days | 1 of 86, 1 case | 1 of 13, 1 case | Stays |
| CYCLE | 21 days | 5 of 156, 5 cases | 1 of 27, 1 case | Did not hold |
| R3 | 3 new counterparties in 1 day | 42 of 141, 8 cases | 26 of 27, 4 cases | Stays, the best of its sets |
| SCATTER_GATHER | 2 middlemen, 14 days | 33 of 52, 16 cases | 11 of 14, 4 cases | Stays, the best of its sets |

- **The new R2 has a price.** It catches at least as many cases, but more of them are cases that another rule catches too. All rules together lose 3 cases in the first part and 1 in the last 8 weeks, for 135 fewer alerts to open. The choice looks at each rule alone, so it does not see this. Version 1 stays as `SHADOW`: its `unique_tp` in `gold.rule_performance` is the laundering that only it still finds, counted in transactions and accounts, not in cases.
- **The last 8 weeks are used up.** Another test of thresholds needs days that nobody has looked at, from a new run of the generator.

## Dataset catalogue

Three sources cover all six use cases: one generator as the main track (AMLGentex), one large labelled set as a benchmark (IBM HI-Large), and one public list for UC2 (OpenSanctions).

| Dataset | URL | Scale | What it holds | Used for | Licence |
| --- | --- | --- | --- | --- | --- |
| AMLGentex (main track) | [GitHub](https://github.com/aidotse/AMLGentex) | A generator, scale depends on configuration. I test-ran 10,000 accounts × 365 days; for more, shard and run in parallel | Per-row labels, laundering pattern labels AND legitimate pattern labels, balances on both sides, KYC (age, salary), several banks. No country | UC1–UC6 | See the repo |
| IBM Transactions for AML (AMLworld) | [Kaggle](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml), [GitHub](https://github.com/IBM/AML-Data) | 6 sets. HI-Small about 5 million transactions and 515 thousand accounts. Medium about 31–32 million. Large 176–180 million | Per-row labels, plus a pattern file describing each laundering case | UC3, UC4, UC6 (benchmark) | Data under CDLA-Sharing-1.0 |
| OpenSanctions | [Bulk data](https://www.opensanctions.org/docs/bulk/), [free-use terms](https://www.opensanctions.org/docs/commercial/exemption/) | About 2 million entities from nearly 300 sources | Sanctions lists, PEPs, risk entities; CSV and JSON, refreshed every few hours | UC2 | CC BY-NC 4.0, free for non-commercial use |

### The two transaction sets in detail

**IBM Transactions for AML.** Split into two groups: HI has a higher laundering rate, LI a lower one. Each has Small, Medium and Large. The time spans are short: Small 10 days, Medium 16 days, Large 97 days (in 2022). The transaction columns are Timestamp, From Bank, Account, To Bank, Account, Amount Received, Receiving Currency, Amount Paid, Payment Currency, Payment Format, Is Laundering. The label is transitive: if dirty money is passed on to another account, the later transaction is also labelled as laundering. The set simulates several banks and several currencies. Each variant also has its own `<rate>-<size>_accounts.csv` (Bank Name, Bank ID, Account Number, Entity ID, Entity Name); HI-Large holds 2,126,855 accounts, 670,231 entities and 122,333 banks under 80,180 names. Measured on the real files:

| Variant | Transactions | Positives | Rate | Days |
| --- | ---: | ---: | ---: | ---: |
| HI-Large | 179,702,229 | 225,546 | 0.1255% | 97 |
| LI-Large | 176,066,557 | 100,604 | 0.0571% | 97 |
| HI-Medium | 31,898,238 | 35,230 | 0.1104% | 16 |
| LI-Medium | 31,251,483 | 16,041 | 0.0513% | 16 |
| HI-Small | 5,078,345 | 5,177 | 0.1019% | 10 |
| LI-Small | 6,924,049 | 3,565 | 0.0515% | 10 |

That is 1:800 on the HI side and 1:1750 on the LI side. The number decides that M1–M4 are measured with PR-AUC rather than ROC-AUC, and it sets a realistic ceiling on the alert rate. HI-Large runs at about 1.85 million transactions a day, so partitioning by `business_date` gives 97 partitions of 35–55 MB compressed — the right size, with no further splitting needed.

`Payment Format` across all 431 million transactions: Cheque 39.1%, Credit Card 28.1%, ACH 12.2%, Cash 10.2%, Reinvestment 4.6%, Wire 3.6%, Bitcoin about 2.2%. **Reinvestment is always a self-transfer**, both sides the same account — measured across all six variants with no exception. The converse does not hold: about 2 percent of ACH, Bitcoin, Cheque, Credit Card, Cash and Wire transactions are self-transfers too. So the filter for `account_edge_daily` has to be `from_account_key != to_account_key`, not a filter on payment format.

### The decision

- **AMLGentex as the main track.** It is the only set with KYC and balances (so UC1 and R2's balance variant are possible), it has legitimate-behaviour labels (so UC6 can analyse false alerts), and it generates as long a run of days as you want (so a 30-day window and threshold backtesting have enough history).
- **IBM HI-Large as the benchmark.** This is the most widely used labelled set, so numbers measured on it are comparable with other people's, and 176–180 million transactions is heavy enough to test Spark performance for real. But its label is transitive, and its KYC is thin — the entity's legal type only, with no age, income or balance — so it is not the main track.
- **Load HI-Large, LI-Large and HI-Small only; drop Medium entirely.** Measured on the real files, every account in Medium also appears in Large (100 percent overlap), but `Entity ID` is renumbered from scratch — HI-Medium and HI-Large share not a single entity id. Loading both gives two conflicting versions of the same account set with nothing to flag it. For a mid-size set to test Spark on, slice the first 16 days of Large: same size as Medium, no identity conflict.
- **Load both HI and LI.** The two give two operating points: HI-Large at 0.1255 percent positives, LI-Large at 0.0571 percent. With both, you can measure how detection degrades when prevalence halves — exactly what UC6 and the cross-domain matrix need. The price is another 15.6 GB and double the runtime.
- **`variant` belongs in the primary key of every IBM table.** The same `(bank_id, account_number)` pair in two variants is two different accounts — HI-Large and LI-Large share only 0.7 percent of accounts, HI-Small and HI-Large share 19. The `source_partition` column on `silver.account` and `silver.transaction` carries this, playing the role `shard_id` plays for AMLGentex. Never join across variants.
- **The two sets share no accounts, so they are never joined.** Each source stands in its own catalog with the same core table schema, plus `_ext` tables for the columns only one side has. Details in the data model document.
- **Only IBM has geography, and only as an inference from the bank name.** AMLGentex has no country at all: its `city` column is a synthetic city of the form `city_0` and is no substitute. On the IBM side a country can be assigned to 97.7 percent of accounts, so UC1's geography factor stays out of scope (UC1 runs on AMLGentex), while R4 returns as an IBM-only high-risk-counterparty rule.

## What tables the datasets build

This section states the principles only. The full table list — 52 table definitions, the grain of each, 455 column-dictionary rows with the matching raw column in each source — is in the data model document and its companion Excel file; keeping it in one place is what stops the two documents drifting apart. The most important principle: **labels live in their own catalog** (`aml_labels`), so a detection job can never read the answer key. Only UC5 (the investigator simulator) and UC6 (measurement) may read it.

### Bronze: load as-is

| Bronze table | Source | How it is loaded |
| --- | --- | --- |
| `amlgentex_tx_log` | `temporal/tx_log.parquet` | Replay by the step column: each business day loads the rows whose base_date + step equals that day |
| `amlgentex_accounts` | `spatial/accounts.csv` | Full reload per shard |
| `amlgentex_alert_models`, `amlgentex_normal_models` | `spatial/alert_models.csv`, `spatial/normal_models.csv` | Loaded once, this is the answer key. `normal_models` is the legitimate-behaviour label, which IBM lacks |
| `ibm_trans_raw` | `HI-Large_Trans.csv` | Split by the date part of Timestamp, dropping one day at a time into a landing area to simulate daily arrival |
| `ibm_patterns_raw` | The IBM pattern file | Loaded once, this is the answer key |
| `opensanctions_raw` (not built: `watchlist_entity` is made from the file) | The OpenSanctions CSV or JSON | Re-downloaded periodically, each download a dated snapshot |
| `customer_name_seed` | Names generated with Faker, with about 500 names planted from the OpenSanctions snapshot S0 | Generated once and kept fixed so results reproduce |

### Silver: one schema for both transaction sets

The three core tables (`transaction`, `account`, `account_edge_daily`) have exactly the same schema on both sources, generated from one definition in code. Columns only one source has — balances, KYC, the receiving amount — live in a separate `_ext` table joined 1–1 to the core by `txn_id` or `account_key`. Shared jobs then depend only on the core table, while a rule that needs balances has to join a table that does not exist on IBM, so it fails loudly instead of quietly returning no alerts.

Two things to watch when building it:

- **Currency:** IBM carries several currencies in one set. A rule threshold has to apply to one unit, so an `amount_base` column converts everything into a single currency using a fixed rate table you declare yourself.
- **Different history lengths:** IBM HI-Large spans 97 days, while AMLGentex generates as many days as configured. A 30-day window and threshold backtesting therefore only have enough history on AMLGentex. The `window_complete_30d` column marks rows with less than 30 days of history so they can be excluded from the training set.

## Mapping to the data pipeline

Each use case produces one or a few gold tables from the silver tables above, and those are served in three ways: an operational queue, a dashboard, or an immutable history table. Table names are suggestions.

### Gold tables and how they are served, per use case

| Use case | Reads from silver | Gold table | Serving style | Cadence |
| --- | --- | --- | --- | --- |
| UC1 Customer risk | account_profile, account_edge_daily | customer_risk_daily | Lookup by account, BI on the risk tier distribution | A month at a time for the history |
| UC2 Screening | account_ext, watchlist_entity | screening_hit | A queue for confirming name matches | By hand, whenever the list changes (the accounts do not) |
| UC3 Rules | transaction, account_counterparty and, for R5, customer_risk_daily | alert_raw | History table; running a period again replaces its alerts | A month at a time for the history |
| UC4 Graph | account_edge_daily, transaction | graph_pattern_hit, alert_raw | History table; running a period again replaces its hits | A month at a time for the history, over a 14-day window |
| UC5 Alerts and cases | alert_raw, customer_risk_daily, transaction | aml_case, case_alert, case_decision | Postgres plus an investigation interface, written back | Daily |
| UC6 Measure and tune | alert_raw, case_decision, txn_label, laundering_pattern | rule_performance, typology_coverage, threshold_experiment | Dashboard | Weekly or monthly, and whenever a threshold is tried |

UC1 does not read `silver.account_ext` itself: that table holds the customer names and is closed to `svc-detect` (document 06, section 4.2). The job of the static sets (`svc-pipeline`) therefore copies the columns UC1 needs (age, salary, opening balance) to `features.account_profile`.

### The order each business day

1. Load the day's transaction file into bronze, normalise into silver `transaction`, update `account` and `account_edge_daily`.
2. UC1 recomputes risk tiers; UC2 screens new accounts (and all of them if the list changed).
3. UC3, then UC4, both writing into `alert_raw`.
4. UC5 groups alerts into cases, pushes them to Postgres, simulates the investigator handling the first N in the queue, and loads the decisions back into the lakehouse.
5. UC6 runs weekly or monthly, or whenever you want to try a new threshold.

With Airflow and `catchup=True`, leaving the machine off for a few days and turning it back on makes the missed days run in order.

### Three technical requirements that keep recurring

- **No label leakage:** `txn_label` and `laundering_pattern` may be read by UC5 and UC6 only. If UC3 or UC4 accidentally joins the labels, UC6's measurements become meaningless. Unity Catalog can enforce this: detection jobs run under an account with no `USE CATALOG` on `aml_labels`.
- **Sliding windows that can be re-run:** `account_window_agg` for day D depends on transactions from D−6 to D. Re-running day D has to produce the same result (partition overwrite, never append), because UC6 needs to backtest many threshold sets over the same data.
- **Explainability:** each alert stores the rule, the parameter version, the observed value, and the transactions that caused it. Each case stores its full status history. This is an audit requirement in every real AML system.

## Sources

- [AMLGentex on GitHub](https://github.com/aidotse/AMLGentex)
- [IBM AML-Data on GitHub](https://github.com/IBM/AML-Data)
- [IBM Transactions for AML on Kaggle](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml)
- [The AMLworld paper (NeurIPS 2023)](https://arxiv.org/pdf/2306.16424)
- [OpenSanctions: bulk data](https://www.opensanctions.org/docs/bulk/)
- [OpenSanctions: free-use terms](https://www.opensanctions.org/docs/commercial/exemption/)
- [FATF: grey list, October 2026](https://www.fatf-gafi.org/en/publications/High-risk-and-other-monitored-jurisdictions/increased-monitoring-october-2026.html)
- [FATF: black list, June 2026](https://www.fatf-gafi.org/content/fatf-gafi/en/publications/High-risk-and-other-monitored-jurisdictions/call-for-action-june-2026.html)
