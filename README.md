# Ledger Sync

Java 17 backend service for parsing bank SMS/email alerts into a normalized, deduplicated, reconciled ledger, with a single-table DynamoDB document store, idempotent SQL-to-DynamoDB backfill, and field-level consistency checker.

## Running Everything (Under 5 Minutes)

Prerequisites: **JDK 17+** and **Docker** (for DynamoDB Local).

```bash
# 1. Start DynamoDB Local on localhost:8000
docker compose up -d

# 2. Run the full test suite (unit, regression, idempotency, backfill, and tamper-detection tests)
./gradlew test

# 3. Dependency-free smoke check against fixtures/corpus-a.jsonl
./verify.sh

# 4. Generate clean corpus-a reports into submission/ (ledger.json, summary.json, reconciliation.json)
./gradlew run --args="export fixtures/corpus-a.jsonl submission"

# 5. Run the 100,000-transaction DynamoDB benchmark (prints ScannedCount vs Count for Q1, Q2, Q3)
./gradlew benchmark