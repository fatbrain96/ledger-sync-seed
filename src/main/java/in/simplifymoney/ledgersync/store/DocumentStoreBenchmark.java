package in.simplifymoney.ledgersync.store;

import in.simplifymoney.ledgersync.model.Category;
import in.simplifymoney.ledgersync.model.Direction;
import in.simplifymoney.ledgersync.model.NormalizedTxn;
import in.simplifymoney.ledgersync.parse.Dates;
import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.YearMonth;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Loads 100,000 transactions into DynamoDB Local and reports ScannedCount vs Count
 * for Q1 (forAccountMonth), Q2 (categoryTotals), and Q3 (byMessageId).
 */
public final class DocumentStoreBenchmark {

    private static final int ACCOUNTS = 10;
    private static final int MONTHS = 10;
    private static final int TXNS_PER_ACCOUNT_MONTH = 1_000; // 10 * 10 * 1,000 = 100,000

    public static void main(String[] args) {
        System.setProperty("http.maxConnections", "16");
        String endpoint = args.length > 0 ? args[0] : DynamoDbDocumentStore.DEFAULT_ENDPOINT;
        String table = args.length > 1 ? args[1] : "ledger_sync_bench";

        List<NormalizedTxn> txns = generate(ACCOUNTS, MONTHS, TXNS_PER_ACCOUNT_MONTH);
        System.out.printf("Generated %,d transactions (%d accounts x %d months x %d/month)%n",
                txns.size(), ACCOUNTS, MONTHS, TXNS_PER_ACCOUNT_MONTH);

        try (DynamoDbDocumentStore store = new DynamoDbDocumentStore(endpoint, table)) {
            store.recreateTable();

            long t0 = System.currentTimeMillis();
            System.out.println("Bulk loading into DynamoDB Local...");
            store.bulkLoad(txns);
            long elapsedMs = System.currentTimeMillis() - t0;
            System.out.printf("Loaded %,d transactions in %.2f s%n%n", txns.size(), elapsedMs / 1000.0);

            // Q1: one account's transactions for one month, newest first
            List<NormalizedTxn> q1 = store.forAccountMonth("1000", YearMonth.of(2026, 7));
            DynamoDbDocumentStore.QueryMetrics m1 = store.lastQ1Metrics();
            boolean newestFirst = q1.size() >= 2
                    && !q1.get(0).occurredAt().isBefore(q1.get(1).occurredAt());

            // Q2: running totals per category for an account
            Map<Category, BigDecimal> q2 = store.categoryTotals("1000");
            DynamoDbDocumentStore.QueryMetrics m2 = store.lastQ2Metrics();

            // Q3: lookup transaction by message_id
            Optional<NormalizedTxn> q3 = store.byMessageId("m-bench-50000");
            DynamoDbDocumentStore.QueryMetrics m3 = store.lastQ3Metrics();

            System.out.println("=== 100,000-TRANSACTION BENCHMARK RESULTS ===");
            System.out.printf("Q1 forAccountMonth(1000, 2026-07): ScannedCount=%d, Count=%d (newestFirst=%s)%n",
                    m1.scannedCount(), m1.count(), newestFirst);
            System.out.printf("Q2 categoryTotals(1000):           ScannedCount=%d, Count=%d (totals=%s)%n",
                    m2.scannedCount(), m2.count(), q2);
            System.out.printf("Q3 byMessageId(m-bench-50000):     ScannedCount=%d, Count=%d (found=%s)%n",
                    m3.scannedCount(), m3.count(), q3.isPresent());
        }
    }

    private static List<NormalizedTxn> generate(int accounts, int months, int perMonth) {
        Category[] cats = Category.values();
        List<NormalizedTxn> out = new ArrayList<>(accounts * months * perMonth);
        int id = 0;

        for (int a = 0; a < accounts; a++) {
            String acct = String.format("%04d", 1000 + a);
            for (int m = 1; m <= months; m++) {
                OffsetDateTime base = OffsetDateTime.of(2026, m, 1, 0, 0, 0, 0, Dates.IST);
                for (int i = 0; i < perMonth; i++) {
                    Category cat = cats[id % cats.length];
                    Direction dir = switch (cat) {
                        case INCOME -> Direction.CREDIT;
                        case SPEND, MICRO -> Direction.DEBIT;
                        case TRANSFER -> (id % 2 == 0) ? Direction.DEBIT : Direction.CREDIT;
                    };
                    BigDecimal amount = (cat == Category.MICRO)
                            ? BigDecimal.valueOf(500L + (id % 9500), 2)
                            : BigDecimal.valueOf(10500L + (id % 50000), 2);
                    out.add(new NormalizedTxn(
                            acct,
                            base.plusMinutes(i),
                            dir,
                            amount,
                            cat,
                            cat == Category.MICRO ? "UPI/MERCHANT-" + (id % 50) : "MERCHANT-" + (id % 50),
                            List.of("m-bench-" + id)));
                    id++;
                }
            }
        }
        return out;
    }
}