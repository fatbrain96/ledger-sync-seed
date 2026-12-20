package in.simplifymoney.ledgersync;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import in.simplifymoney.ledgersync.ingest.IngestService;
import in.simplifymoney.ledgersync.model.Category;
import in.simplifymoney.ledgersync.model.NormalizedTxn;
import in.simplifymoney.ledgersync.parse.Amounts;
import in.simplifymoney.ledgersync.parse.Parsers;
import in.simplifymoney.ledgersync.report.Reports;
import in.simplifymoney.ledgersync.store.Backfill;
import in.simplifymoney.ledgersync.store.ConsistencyChecker;
import in.simplifymoney.ledgersync.store.DynamoDbDocumentStore;
import in.simplifymoney.ledgersync.store.InMemoryLedgerStore;
import in.simplifymoney.ledgersync.store.SqlLedgerStore;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Path;
import java.time.YearMonth;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;

class LedgerSyncTest {

    @Test
    void wholeRupeeAmountDoesNotFallThroughToAvailableBalance() {
        String sms = "Rs.5 debited from a/c **4821 on 04-07-26 at 07:19 to UPI/WATER CAN. "
                + "Avl Bal: Rs.92,213.10. Not you? Call 18002586161";
        assertEquals(new BigDecimal("5.00"), Amounts.first(sms));
        assertEquals(new BigDecimal("92213.10"), Amounts.statedAccountBalance(sms));
    }

    @Test
    void ingestIsIdempotentAndReconciliationDetectsUnexplainedGap() throws Exception {
        InMemoryLedgerStore store = new InMemoryLedgerStore();
        IngestService service = new IngestService(new Parsers(), store);
        Path corpus = Path.of("fixtures/corpus-a.jsonl");

        service.ingestFile(corpus);
        List<NormalizedTxn> afterFirst = List.copyOf(store.all());
        assertEquals(256, afterFirst.size());

        // Re-running on the same corpus must produce an identical ledger.
        service.ingestFile(corpus);
        assertEquals(afterFirst, store.all());

        // Reconciliation must flag the unexplained 7500.00 gap on account 4821.
        List<?> discrepancies = (List<?>)
                Reports.reconciliation(store.all(), store.statedBalances()).get("discrepancies");
        assertEquals(1, discrepancies.size());
        Map<?, ?> first = (Map<?, ?>) discrepancies.get(0);
        assertEquals("4821", first.get("account_last4"));
        assertEquals("7500.00", first.get("amount"));
    }

    @Test
    void backfillDeduplicatesAndConsistencyCheckerCatchesTampering(@TempDir Path tempDir) {
        Assumptions.assumeTrue(isDynamoDbUp(), "DynamoDB Local not running on localhost:8000");

        try (SqlLedgerStore sql = new SqlLedgerStore(tempDir.resolve("ledger"));
             DynamoDbDocumentStore docs = new DynamoDbDocumentStore(
                     DynamoDbDocumentStore.DEFAULT_ENDPOINT, "ledger_sync_test")) {

            sql.migrate(Path.of("db/migration"));
            docs.recreateTable();

            // 1. First backfill deduplicates 15 dirty legacy SQL rows into 10 canonical rows.
            Backfill backfill = new Backfill(sql, docs);
            Backfill.Result first = backfill.run();
            assertEquals(15, first.read());
            assertEquals(10, first.written());
            assertEquals(5, first.skipped());

            // 2. Re-running backfill writes nothing.
            Backfill.Result second = backfill.run();
            assertEquals(15, second.read());
            assertEquals(0, second.written());
            assertEquals(15, second.skipped());

            // 3. Clean stores have zero divergences.
            ConsistencyChecker checker = new ConsistencyChecker(sql, docs);
            assertTrue(checker.check().isEmpty(), "Expected zero divergences after clean backfill");

            // 4. Deliberately tamper with DynamoDB: alter a category and delete a message pointer.
            NormalizedTxn sample = docs.forAccountMonth("4821", YearMonth.of(2026, 6)).get(0);
            docs.client().updateItem(UpdateItemRequest.builder()
                    .tableName(docs.tableName())
                    .key(Map.of(
                            "pk", AttributeValue.builder().s(DynamoDbDocumentStore.txnPk("4821", YearMonth.of(2026, 6))).build(),
                            "sk", AttributeValue.builder().s(DynamoDbDocumentStore.txnSk(sample)).build()))
                    .updateExpression("SET category = :c")
                    .expressionAttributeValues(Map.of(":c", AttributeValue.builder().s(Category.TRANSFER.name()).build()))
                    .build());

            docs.client().deleteItem(DeleteItemRequest.builder()
                    .tableName(docs.tableName())
                    .key(Map.of(
                            "pk", AttributeValue.builder().s(DynamoDbDocumentStore.msgPk(sample.sourceMessageIds().get(0))).build(),
                            "sk", AttributeValue.builder().s("TXN").build()))
                    .build());

            List<ConsistencyChecker.Divergence> found = checker.check();
            assertTrue(found.stream().anyMatch(d -> d.what().endsWith(".category")),
                    "Should detect tampered category: " + found);
            assertTrue(found.stream().anyMatch(d -> d.what().startsWith("message:")),
                    "Should detect deleted message pointer: " + found);
        }
    }

    private static boolean isDynamoDbUp() {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress("127.0.0.1", 8000), 300);
            return true;
        } catch (Exception e) {
            return false;
        }
    }
}
