# Ledger Sync

Java 17 backend service for parsing bank SMS and email alerts into a normalized, deduplicated, reconciled ledger, with a single-table DynamoDB document store, idempotent SQL-to-DynamoDB backfill, and field-level consistency checker.

## Running Everything (Under 5 Minutes)

Prerequisites: **JDK 17+**, **Git**, and **Docker** (for DynamoDB Local). The Gradle wrapper (`./gradlew` / `.\gradlew.bat`) is included.

```bash
# 1. Start DynamoDB Local on localhost:8000
docker compose up -d

# 2. Run the full test suite (unit, regression, idempotency, backfill, and tamper-detection tests)
./gradlew test

# 3. Smoke check against fixtures/corpus-a.jsonl
./verify.sh

# 4. Generate clean corpus-a reports into submission/ (ledger.json, summary.json, reconciliation.json)
./gradlew run --args="export fixtures/corpus-a.jsonl submission"

# 5. Run the 100,000-transaction DynamoDB benchmark (prints ScannedCount vs Count for Q1, Q2, Q3)
./gradlew benchmark
```

Standard SQL commands against the local H2 database (`data/ledger`) are also supported:

```bash
./gradlew run --args="migrate"
./gradlew run --args="ingest fixtures/corpus-a.jsonl"
./gradlew run --args="report submission"
```

---

## Corpus Results (`fixtures/corpus-a.jsonl`)

- **Messages read:** `522`
- **Messages skipped (OTPs, promos, non-transactions):** `41`
- **Normalized unique transactions:** `256`

| Account | Spend | Income | Micro Count | Micro Total | Transferred Out | Transferred In |
|---|---:|---:|---:|---:|---:|---:|
| **3310** | `23941.15` | `0.00` | `0` | `0.00` | `0.00` | `0.00` |
| **4821** | `79568.38` | `101340.83` | `52` | `2357.51` | `25000.00` | `6000.00` |
| **9075** | `39058.11` | `41450.33` | `45` | `2086.34` | `6000.00` | `25000.00` |

### Honest Reconciliation Note

`fixtures/corpus-a-totals.json` expects `257` transactions and `87068.38` spend on account `4821`. This implementation produces `256` evidence-backed transactions and `79568.38` spend on `4821`.

Account `4821` drops by **Rs. 7,500.00** between `2026-07-29T11:53+05:30` and `2026-07-29T17:06+05:30` (ledger expected `35979.05`, bank stated `28479.05`), with no supporting SMS or email in the corpus. Rather than fabricating a synthetic transaction, the ledger stays strictly backed by real `source_message_ids` and reports the gap in `submission/reconciliation.json`. Account `9075` reconciles with `0.00` difference (`51210.63`).

---

## Incident INC-2026-09-11

Full reproduction, root cause (`src/main/java/in/simplifymoney/ledgersync/parse/Amounts.java:18`), blast radius (`44` messages in `corpus-a.jsonl`: `38` stole `Avl Bal`/`Avl Limit`, `6` dropped as `null`), fix, regression test (`LedgerSyncTest.wholeRupeeAmountDoesNotFallThroughToAvailableBalance`), and the five-line incident channel update are documented in [`incident/INC-2026-09-11.md`](incident/INC-2026-09-11.md).

---

## Document Model & 100,000-Transaction Benchmark

### Why DynamoDB (Single-Table Design)

`DocumentStore` fixes the query surface to three known access patterns. DynamoDB's partition-key and sort-key model serves all three directly without secondary indexes or table scans, and runs locally via `docker compose up` (`amazon/dynamodb-local`).

Table `ledger_sync` uses `pk` (String, HASH) and `sk` (String, RANGE):

| Access Pattern | Partition Key (`pk`) | Sort Key (`sk`) | Query Strategy |
|---|---|---|---|
| **Q1:** `forAccountMonth(acct, ym)` | `ACCT#<last4>#YM#<yyyy-MM>` | `TXN#<isoIst>#<dir>#<amount>` | `Query` on `pk` with `ScanIndexForward = false` (newest first) |
| **Q2:** `categoryTotals(acct)` | `ACCT#<last4>#TOTALS` | `SUMMARY` | Single pre-aggregated item storing category totals in integer paise, updated atomically on `save()` |
| **Q3:** `byMessageId(messageId)` | `MSG#<messageId>` | `TXN` | Direct `Query` on `pk` storing the normalized transaction |

### Six Examined vs. Returned Numbers at 100,000 Transactions

Measured against DynamoDB Local (`10` accounts x `10` months x `1,000` transactions/month = `100,000` transactions, loaded in `38.61 s` via `./gradlew benchmark`):

| Query | Call | `ScannedCount` (Examined) | `Count` (Returned) |
|---|---|---|---|
| **Q1** | `forAccountMonth("1000", 2026-07)` | **1000** | **1000** |
| **Q2** | `categoryTotals("1000")` | **1** | **1** |
| **Q3** | `byMessageId("m-bench-50000")` | **1** | **1** |

### Backfill & Consistency Checker

- **`Backfill`:** Reads the legacy SQL store, canonicalizes duplicate rows by natural key (collapsing the 15 dirty rows in `V2__seed.sql` into 10 unique transactions with merged `source_message_ids`), and skips items already identically present in DynamoDB. Re-running after completion or partial failure writes `0` duplicate items.
- **`ConsistencyChecker`:** Compares canonical SQL state against all three `DocumentStore` queries—detecting missing or extra rows, broken newest-first sort order, field-level mismatches (`category`, `merchant`, `sourceMessageIds`), drifted `categoryTotals`, and missing or altered `byMessageId` pointers. Verified in `LedgerSyncTest` by deliberately tampering with DynamoDB items.

---

## Decision Log

1. **Plain Java 17 + AWS SDK v2 over Spring Boot:** The seed already had a clean CLI and zero-dependency JSON parser. Adding Spring Boot would add startup overhead and boilerplate without improving parsing, SQL, or DynamoDB queries.
2. **DynamoDB over MongoDB:** Preferred by the spec, and because all three read patterns are known upfront, a single-table DynamoDB layout gives a 1:1 `ScannedCount` to `Count` ratio with no secondary indexes.
3. **Pre-aggregated integer-paise summary item for Q2:** Summing every month of an account on read scales linearly with history. Maintaining one `SUMMARY` item in integer paise (`long`) keeps Q2 at `ScannedCount = 1, Count = 1` and avoids floating-point drift during atomic `ADD` updates.
4. **Minute-level IST natural key `(account, minute, direction, amount)` for deduplication:** SMS and email alerts for the same transaction arrive with second-level jitter and do not consistently carry a shared bank reference ID. Normalizing to IST minute deterministically collapsed 481 parsed alerts into 256 unique transactions.
5. **15-minute cross-account window for `TRANSFER` pairing:** Self-transfers between `4821` and `9075` appear as a debit on one account and a credit on the other, sometimes minutes apart. Pairing equal-amount, opposite-direction legs across different accounts within 15 minutes cleanly isolates transfers without fragile merchant regexes.
6. **Separate `balance_observations` side table instead of modifying `NormalizedTxn`:** `NormalizedTxn`, `Category`, and `NormalizedTxnContractTest` are frozen. Storing bank-stated `Avl Bal` snapshots in a side table during ingest enables running balance verification on any corpus without changing the frozen contract.
7. **Excluding credit-card `Avl Limit` from account balance reconciliation:** Credit card alerts report `Avl Limit` rather than a cash running balance. Splitting `Amounts.statedAccountBalance()` from `statedBalance()` prevented false discrepancies on card `3310`.
8. **Preserving the Rs. 7,500.00 gap as a discrepancy instead of fabricating a row:** Account `4821` drops by Rs. 7,500.00 on July 29 with no supporting message. Surfacing it in `reconciliation.json` keeps `ledger.json` honest and traceable to `source_message_ids`.
9. **Updating `V1__initial.sql` identity syntax for H2 2.2:** The starter migration used `IDENTITY PRIMARY KEY`, which fails under H2 2.2.224 in `MODE=PostgreSQL`. Switching to `BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY` fixed `migrate` while staying PostgreSQL-compatible.

---

## What the Data Made Me Decide

- **Whole-rupee amounts paired with decimal balances (`Rs.5 ... Avl Bal: Rs.92,213.10`):** Forced stripping balance clauses before extracting the transaction amount and making paise decimals optional. With more time, I would add a property/fuzz test suite over varied Indian bank SMS templates.
- **41 non-transactional and hostile messages (OTPs, promos, reminders):** Forced strict debit/credit verb matching so messages mentioning rupee amounts without an actual transaction are skipped cleanly.
- **Unexplained Rs. 7,500.00 balance jump on account `4821` (July 29):** `corpus-a-totals.json` reflects the balance drop, while `corpus-a.jsonl` contains only 256 verifiable transactions. Rather than fabricating a 257th row, the pipeline emits 256 evidence-backed rows and flags the exact Rs. 7,500.00 gap in `reconciliation.json`.
- **Dirty legacy rows in `V2__seed.sql`:** The 15 seeded June rows contain duplicates and the corrupted Rs. 92,213.10 water-can entry. This drove two choices: `Backfill` deduplicates SQL rows during migration, and `App` includes an `export` command so clean `corpus-a` submission artifacts are not polluted by June seed data.

---

## AI Disclosure

I used **Gemini** as a pair-programming assistant to discuss regex edge cases, design the DynamoDB single-table schema, and draft boilerplate tests and documentation. All code changes, JUnit tests, `./verify.sh` checks, and the 100,000-transaction DynamoDB Local benchmark were run and verified locally.

### Concrete Case Where AI Output Was Wrong

When adding balance tracking for `reconciliation.json`, the initial AI suggestion reused `Amounts.statedBalance(body)` directly inside `IngestService`:

```java
// Initial AI regex: matched credit-card Avl Limit alongside savings-account Avl Bal
private static final Pattern BALANCE = Pattern.compile(
        "(?:Avl\\s*Bal|Available\\s*Balance|BalAvl|Avl\\s*Limit)\\s*:?\\s*"
                + "(?:(?:Rs\\.?|INR)|\u20B9)\\s*" + NUMBER,
        Pattern.CASE_INSENSITIVE);
```

- **Why it was wrong:** Treating a credit card's revolving `Avl Limit` like a savings account's cash `Avl Bal` corrupts balance-chain checks on card `3310`. In addition, running `ingest` + `report` on the migrated H2 DB initially mixed `V2__seed.sql`'s 15 dirty June rows into `submission/summary.json` (inflating account `4821` spend to `174988.46` instead of `79568.38`).
- **What I changed:** Kept `BALANCE` strictly for stripping balance text during amount parsing, added a dedicated `Amounts.statedAccountBalance(body)` (excluding `Avl Limit`) for reconciliation, and added the `export` command in `App.java` to produce clean `corpus-a` reports without legacy seed leakage.

---

## What's Unfinished

- **Live dual-write / read-cutover flag in `App.java`:** `DynamoDbDocumentStore`, `Backfill`, and `ConsistencyChecker` are implemented and verified against DynamoDB Local, but `App.java`'s `ingest` and `report` CLI commands still read and write H2 SQL directly rather than switching to DynamoDB behind a feature flag.
- **Same-minute identical-amount double-swipes:** Two genuinely distinct purchases for the exact same amount at the exact same minute on the same account would merge under the minute-level natural key. With more time, I would incorporate bank reference/UTR numbers whenever both channels include them.
- **Legacy June data repair (`V2__seed.sql`):** `Backfill` collapses the 15 duplicate legacy rows into 10 canonical transactions, but cannot repair the already-corrupted Rs. 92,213.10 amount stored in `V2__seed.sql` because the original June SMS text is not persisted in SQL.
- **SQL-unknown DynamoDB partitions in `ConsistencyChecker`:** Because the frozen `DocumentStore` interface exposes only the three targeted queries (and no global partition scan), `ConsistencyChecker` validates all SQL-known account/month partitions and message IDs rather than discovering arbitrary unrelated partitions in DynamoDB.