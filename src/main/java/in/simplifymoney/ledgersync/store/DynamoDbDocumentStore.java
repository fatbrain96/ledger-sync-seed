package in.simplifymoney.ledgersync.store;

import in.simplifymoney.ledgersync.model.Category;
import in.simplifymoney.ledgersync.model.Direction;
import in.simplifymoney.ledgersync.model.NormalizedTxn;
import in.simplifymoney.ledgersync.parse.Dates;
import java.math.BigDecimal;
import java.net.URI;
import java.time.OffsetDateTime;
import java.time.YearMonth;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.ReturnValue;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;

/**
 * Single-table DynamoDB implementation of {@link DocumentStore}.
 *
 * <p>Key layout:
 * <ul>
 *   <li>Transaction item (Q1): PK = ACCT#{last4}#YM#{yyyy-MM}, SK = TXN#{isoIst}#{dir}#{amount}</li>
 *   <li>Totals item      (Q2): PK = ACCT#{last4}#TOTALS,       SK = SUMMARY</li>
 *   <li>Message pointer  (Q3): PK = MSG#{messageId},           SK = TXN</li>
 * </ul>
 */
public final class DynamoDbDocumentStore implements DocumentStore, AutoCloseable {

    public static final String DEFAULT_ENDPOINT = "http://localhost:8000";
    public static final String DEFAULT_TABLE = "ledger_sync";

    private static final DateTimeFormatter SORTABLE_IST =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ssXXX");

    private final DynamoDbClient client;
    private final String tableName;
    private final boolean ownsClient;

    private volatile QueryMetrics lastQ1Metrics = new QueryMetrics(0, 0);
    private volatile QueryMetrics lastQ2Metrics = new QueryMetrics(0, 0);
    private volatile QueryMetrics lastQ3Metrics = new QueryMetrics(0, 0);

    public DynamoDbDocumentStore(String endpoint, String tableName) {
        this(buildLocalClient(endpoint), tableName, true);
    }

    public DynamoDbDocumentStore(DynamoDbClient client, String tableName) {
        this(client, tableName, false);
    }

    private DynamoDbDocumentStore(DynamoDbClient client, String tableName, boolean ownsClient) {
        this.client = client;
        this.tableName = tableName;
        this.ownsClient = ownsClient;
        ensureTable();
    }

    public static DynamoDbClient buildLocalClient(String endpoint) {
        return DynamoDbClient.builder()
                .endpointOverride(URI.create(endpoint))
                .region(Region.AP_SOUTH_1)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("local", "local")))
                .httpClientBuilder(UrlConnectionHttpClient.builder())
                .build();
    }

    public void ensureTable() {
        try {
            client.describeTable(DescribeTableRequest.builder().tableName(tableName).build());
        } catch (ResourceNotFoundException e) {
            client.createTable(CreateTableRequest.builder()
                    .tableName(tableName)
                    .billingMode(BillingMode.PAY_PER_REQUEST)
                    .keySchema(
                            KeySchemaElement.builder().attributeName("pk").keyType(KeyType.HASH).build(),
                            KeySchemaElement.builder().attributeName("sk").keyType(KeyType.RANGE).build())
                    .attributeDefinitions(
                            AttributeDefinition.builder().attributeName("pk").attributeType(ScalarAttributeType.S).build(),
                            AttributeDefinition.builder().attributeName("sk").attributeType(ScalarAttributeType.S).build())
                    .build());
        }
    }

    public void recreateTable() {
        try {
            client.deleteTable(DeleteTableRequest.builder().tableName(tableName).build());
        } catch (ResourceNotFoundException ignored) {
            // Table did not exist yet.
        }
        ensureTable();
    }

    public String tableName() {
        return tableName;
    }

    public DynamoDbClient client() {
        return client;
    }

    public QueryMetrics lastQ1Metrics() {
        return lastQ1Metrics;
    }

    public QueryMetrics lastQ2Metrics() {
        return lastQ2Metrics;
    }

    public QueryMetrics lastQ3Metrics() {
        return lastQ3Metrics;
    }

    @Override
    public List<NormalizedTxn> forAccountMonth(String accountLast4, YearMonth month) {
        String pk = txnPk(accountLast4, month);
        List<NormalizedTxn> out = new ArrayList<>();
        int totalScanned = 0;
        int totalCount = 0;
        Map<String, AttributeValue> lastKey = null;

        do {
            QueryRequest.Builder req = QueryRequest.builder()
                    .tableName(tableName)
                    .keyConditionExpression("pk = :pk")
                    .expressionAttributeValues(Map.of(":pk", s(pk)))
                    .scanIndexForward(false);
            if (lastKey != null && !lastKey.isEmpty()) {
                req.exclusiveStartKey(lastKey);
            }
            QueryResponse resp = client.query(req.build());
            totalScanned += resp.scannedCount();
            totalCount += resp.count();
            for (Map<String, AttributeValue> item : resp.items()) {
                out.add(fromItem(item));
            }
            lastKey = resp.lastEvaluatedKey();
        } while (lastKey != null && !lastKey.isEmpty());

        lastQ1Metrics = new QueryMetrics(totalScanned, totalCount);
        return out;
    }

    @Override
    public Map<Category, BigDecimal> categoryTotals(String accountLast4) {
        QueryResponse resp = client.query(QueryRequest.builder()
                .tableName(tableName)
                .keyConditionExpression("pk = :pk")
                .expressionAttributeValues(Map.of(":pk", s(totalsPk(accountLast4))))
                .build());
        lastQ2Metrics = new QueryMetrics(resp.scannedCount(), resp.count());

        Map<Category, BigDecimal> totals = new LinkedHashMap<>();
        for (Category c : Category.values()) {
            totals.put(c, BigDecimal.ZERO.setScale(2));
        }
        if (!resp.items().isEmpty()) {
            Map<String, AttributeValue> item = resp.items().get(0);
            for (Category c : Category.values()) {
                AttributeValue v = item.get(c.name());
                if (v != null && v.n() != null) {
                    long paise = Long.parseLong(v.n());
                    totals.put(c, BigDecimal.valueOf(paise, 2));
                }
            }
        }
        return totals;
    }

    @Override
    public Optional<NormalizedTxn> byMessageId(String messageId) {
        QueryResponse resp = client.query(QueryRequest.builder()
                .tableName(tableName)
                .keyConditionExpression("pk = :pk")
                .expressionAttributeValues(Map.of(":pk", s(msgPk(messageId))))
                .build());
        lastQ3Metrics = new QueryMetrics(resp.scannedCount(), resp.count());

        if (resp.items().isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(fromItem(resp.items().get(0)));
    }

    @Override
    public void save(NormalizedTxn txn) {
        Map<String, AttributeValue> txnItem = toTxnItem(txn);
        PutItemResponse prev = client.putItem(PutItemRequest.builder()
                .tableName(tableName)
                .item(txnItem)
                .returnValues(ReturnValue.ALL_OLD)
                .build());

        long newPaise = toPaise(txn.amount());
        if (!prev.hasAttributes() || prev.attributes().isEmpty()) {
            adjustTotals(txn.accountLast4(), null, 0L, txn.category(), newPaise);
        } else {
            Category oldCat = Category.valueOf(prev.attributes().get("category").s());
            long oldPaise = toPaise(new BigDecimal(prev.attributes().get("amount").s()));
            if (oldCat != txn.category() || oldPaise != newPaise) {
                adjustTotals(txn.accountLast4(), oldCat, oldPaise, txn.category(), newPaise);
            }
        }

        for (String msgId : txn.sourceMessageIds()) {
            client.putItem(PutItemRequest.builder()
                    .tableName(tableName)
                    .item(toMsgItem(msgId, txn))
                    .build());
        }
    }

    /**
     * High-throughput batch loader used for seeding fresh tables (e.g. 100k benchmark).
     * Assumes the table is empty or contains non-overlapping keys.
     */
    public void bulkLoad(List<NormalizedTxn> txns) {
        Map<String, EnumMap<Category, Long>> totalsByAccount = new HashMap<>();
        List<WriteRequest> allWrites = new ArrayList<>(txns.size() * 2);

        for (NormalizedTxn txn : txns) {
            allWrites.add(WriteRequest.builder()
                    .putRequest(PutRequest.builder().item(toTxnItem(txn)).build())
                    .build());
            for (String msgId : txn.sourceMessageIds()) {
                allWrites.add(WriteRequest.builder()
                        .putRequest(PutRequest.builder().item(toMsgItem(msgId, txn)).build())
                        .build());
            }
            EnumMap<Category, Long> acctTotals = totalsByAccount.computeIfAbsent(
                    txn.accountLast4(), k -> new EnumMap<>(Category.class));
            acctTotals.merge(txn.category(), toPaise(txn.amount()), Long::sum);
        }

        for (Map.Entry<String, EnumMap<Category, Long>> e : totalsByAccount.entrySet()) {
            Map<String, AttributeValue> summary = new HashMap<>();
            summary.put("pk", s(totalsPk(e.getKey())));
            summary.put("sk", s("SUMMARY"));
            for (Category c : Category.values()) {
                summary.put(c.name(), n(e.getValue().getOrDefault(c, 0L)));
            }
            allWrites.add(WriteRequest.builder()
                    .putRequest(PutRequest.builder().item(summary).build())
                    .build());
        }

        List<List<WriteRequest>> batches = new ArrayList<>((allWrites.size() + 24) / 25);
        for (int i = 0; i < allWrites.size(); i += 25) {
            batches.add(allWrites.subList(i, Math.min(i + 25, allWrites.size())));
        }

        int threads = Math.min(8, Math.max(1, Runtime.getRuntime().availableProcessors()));
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>(batches.size());
            for (List<WriteRequest> batch : batches) {
                futures.add(pool.submit(() -> writeBatchWithRetry(batch)));
            }
            for (Future<?> f : futures) {
                f.get();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("bulkLoad interrupted", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("bulkLoad failed", e.getCause());
        } finally {
            pool.shutdown();
        }
    }

    private void writeBatchWithRetry(List<WriteRequest> batch) {
        Map<String, List<WriteRequest>> remaining = Map.of(tableName, batch);
        while (!remaining.isEmpty()) {
            BatchWriteItemResponse resp = client.batchWriteItem(BatchWriteItemRequest.builder()
                    .requestItems(remaining)
                    .build());
            remaining = resp.unprocessedItems();
        }
    }

    private void adjustTotals(String acct, Category oldCat, long oldPaise, Category newCat, long newPaise) {
        Map<String, AttributeValue> key = Map.of("pk", s(totalsPk(acct)), "sk", s("SUMMARY"));
        Map<String, String> names = new HashMap<>();
        Map<String, AttributeValue> values = new HashMap<>();
        String expr;

        if (oldCat == null) {
            names.put("#n", newCat.name());
            values.put(":nv", n(newPaise));
            expr = "ADD #n :nv";
        } else if (oldCat == newCat) {
            names.put("#n", newCat.name());
            values.put(":dv", n(newPaise - oldPaise));
            expr = "ADD #n :dv";
        } else {
            names.put("#o", oldCat.name());
            names.put("#n", newCat.name());
            values.put(":ov", n(-oldPaise));
            values.put(":nv", n(newPaise));
            expr = "ADD #o :ov, #n :nv";
        }

        client.updateItem(UpdateItemRequest.builder()
                .tableName(tableName)
                .key(key)
                .updateExpression(expr)
                .expressionAttributeNames(names)
                .expressionAttributeValues(values)
                .build());
    }

    public static String txnPk(String accountLast4, YearMonth month) {
        return "ACCT#" + accountLast4 + "#YM#" + month;
    }

    public static String txnSk(NormalizedTxn txn) {
        OffsetDateTime ist = txn.occurredAt().withOffsetSameInstant(Dates.IST);
        return "TXN#" + SORTABLE_IST.format(ist) + "#" + txn.direction().name() + "#" + txn.amount().toPlainString();
    }

    public static String totalsPk(String accountLast4) {
        return "ACCT#" + accountLast4 + "#TOTALS";
    }

    public static String msgPk(String messageId) {
        return "MSG#" + messageId;
    }

    private static Map<String, AttributeValue> toTxnItem(NormalizedTxn txn) {
        OffsetDateTime ist = txn.occurredAt().withOffsetSameInstant(Dates.IST);
        Map<String, AttributeValue> m = new HashMap<>();
        m.put("pk", s(txnPk(txn.accountLast4(), YearMonth.from(ist))));
        m.put("sk", s(txnSk(txn)));
        putTxnFields(m, txn);
        return m;
    }

    private static Map<String, AttributeValue> toMsgItem(String msgId, NormalizedTxn txn) {
        Map<String, AttributeValue> m = new HashMap<>();
        m.put("pk", s(msgPk(msgId)));
        m.put("sk", s("TXN"));
        putTxnFields(m, txn);
        return m;
    }

    private static void putTxnFields(Map<String, AttributeValue> m, NormalizedTxn txn) {
        m.put("account_last4", s(txn.accountLast4()));
        m.put("occurred_at", s(txn.occurredAt().toString()));
        m.put("direction", s(txn.direction().name()));
        m.put("amount", s(txn.amount().toPlainString()));
        m.put("category", s(txn.category().name()));
        m.put("merchant", s(txn.merchant()));
        List<AttributeValue> ids = txn.sourceMessageIds().stream().map(DynamoDbDocumentStore::s).toList();
        m.put("source_message_ids", AttributeValue.builder().l(ids).build());
    }

    private static NormalizedTxn fromItem(Map<String, AttributeValue> item) {
        List<String> ids = item.get("source_message_ids").l().stream()
                .map(AttributeValue::s)
                .toList();
        return new NormalizedTxn(
                item.get("account_last4").s(),
                OffsetDateTime.parse(item.get("occurred_at").s()),
                Direction.valueOf(item.get("direction").s()),
                new BigDecimal(item.get("amount").s()),
                Category.valueOf(item.get("category").s()),
                item.get("merchant").s(),
                ids);
    }

    private static long toPaise(BigDecimal amount) {
        return amount.movePointRight(2).longValueExact();
    }

    private static AttributeValue s(String v) {
        return AttributeValue.builder().s(v).build();
    }

    private static AttributeValue n(long v) {
        return AttributeValue.builder().n(Long.toString(v)).build();
    }

    @Override
    public void close() {
        if (ownsClient) {
            client.close();
        }
    }

    public record QueryMetrics(int scannedCount, int count) {}
}