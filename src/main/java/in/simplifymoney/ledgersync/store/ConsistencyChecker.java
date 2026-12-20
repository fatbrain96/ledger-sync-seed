package in.simplifymoney.ledgersync.store;

import in.simplifymoney.ledgersync.ingest.IngestService;
import in.simplifymoney.ledgersync.model.Category;
import in.simplifymoney.ledgersync.model.NormalizedTxn;
import in.simplifymoney.ledgersync.parse.Dates;
import java.math.BigDecimal;
import java.time.YearMonth;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * Proves the SQL store and DocumentStore agree, and pinpoints exact divergences
 * across transactions, sort order, category totals, and message-id lookups.
 */
public final class ConsistencyChecker {

    private final SqlLedgerStore sql;
    private final DocumentStore documents;

    public ConsistencyChecker(SqlLedgerStore sql, DocumentStore documents) {
        this.sql = sql;
        this.documents = documents;
    }

    public List<Divergence> check() {
        List<Divergence> divergences = new ArrayList<>();
        List<NormalizedTxn> canonicalSql = Backfill.canonicalize(sql.all());

        // Group canonical SQL rows by account -> month -> naturalKey
        Map<String, Map<YearMonth, Map<String, NormalizedTxn>>> sqlByAcctMonth = new LinkedHashMap<>();
        Map<String, EnumMap<Category, BigDecimal>> expectedTotalsByAcct = new LinkedHashMap<>();
        Map<String, NormalizedTxn> expectedByMsgId = new LinkedHashMap<>();

        for (NormalizedTxn t : canonicalSql) {
            YearMonth ym = YearMonth.from(t.occurredAt().withOffsetSameInstant(Dates.IST));
            sqlByAcctMonth
                    .computeIfAbsent(t.accountLast4(), k -> new LinkedHashMap<>())
                    .computeIfAbsent(ym, k -> new LinkedHashMap<>())
                    .put(IngestService.naturalKey(t), t);

            EnumMap<Category, BigDecimal> totals = expectedTotalsByAcct.computeIfAbsent(
                    t.accountLast4(), k -> zeroTotals());
            totals.put(t.category(), totals.get(t.category()).add(t.amount()));

            for (String msgId : t.sourceMessageIds()) {
                expectedByMsgId.put(msgId, t);
            }
        }

        // 1. Check Q1: forAccountMonth (missing, extra, field-level diffs, newest-first order)
        for (Map.Entry<String, Map<YearMonth, Map<String, NormalizedTxn>>> acctEntry : sqlByAcctMonth.entrySet()) {
            String acct = acctEntry.getKey();
            for (Map.Entry<YearMonth, Map<String, NormalizedTxn>> ymEntry : acctEntry.getValue().entrySet()) {
                YearMonth ym = ymEntry.getKey();
                Map<String, NormalizedTxn> expectedMap = ymEntry.getValue();
                List<NormalizedTxn> actualList = documents.forAccountMonth(acct, ym);

                // Verify newest-first ordering
                for (int i = 1; i < actualList.size(); i++) {
                    if (actualList.get(i).occurredAt().isAfter(actualList.get(i - 1).occurredAt())) {
                        divergences.add(new Divergence(
                                "order:" + acct + ":" + ym,
                                "newest-first",
                                actualList.get(i - 1).occurredAt() + " before " + actualList.get(i).occurredAt()));
                        break;
                    }
                }

                Map<String, NormalizedTxn> actualMap = new LinkedHashMap<>();
                for (NormalizedTxn docTxn : actualList) {
                    String key = IngestService.naturalKey(docTxn);
                    if (actualMap.put(key, docTxn) != null) {
                        divergences.add(new Divergence(
                                "duplicate:" + key,
                                "1 row",
                                "multiple rows in document store"));
                    }
                }

                for (Map.Entry<String, NormalizedTxn> e : expectedMap.entrySet()) {
                    String key = e.getKey();
                    NormalizedTxn exp = e.getValue();
                    NormalizedTxn act = actualMap.get(key);
                    if (act == null) {
                        divergences.add(new Divergence(
                                "missing:" + key,
                                describe(exp),
                                "<missing>"));
                        continue;
                    }
                    compareFields("txn:" + key, exp, act, divergences);
                }

                for (Map.Entry<String, NormalizedTxn> e : actualMap.entrySet()) {
                    if (!expectedMap.containsKey(e.getKey())) {
                        divergences.add(new Divergence(
                                "extra:" + e.getKey(),
                                "<absent>",
                                describe(e.getValue())));
                    }
                }
            }
        }

        // 2. Check Q2: categoryTotals per account
        for (Map.Entry<String, EnumMap<Category, BigDecimal>> e : expectedTotalsByAcct.entrySet()) {
            String acct = e.getKey();
            Map<Category, BigDecimal> expectedTotals = e.getValue();
            Map<Category, BigDecimal> actualTotals = documents.categoryTotals(acct);

            for (Category c : Category.values()) {
                BigDecimal expVal = expectedTotals.getOrDefault(c, BigDecimal.ZERO.setScale(2));
                BigDecimal actVal = actualTotals.getOrDefault(c, BigDecimal.ZERO.setScale(2));
                if (expVal.compareTo(actVal) != 0) {
                    divergences.add(new Divergence(
                            "total:" + acct + ":" + c.name(),
                            expVal.toPlainString(),
                            actVal.toPlainString()));
                }
            }
        }

        // 3. Check Q3: byMessageId for every message_id in canonical SQL
        for (Map.Entry<String, NormalizedTxn> e : expectedByMsgId.entrySet()) {
            String msgId = e.getKey();
            NormalizedTxn exp = e.getValue();
            Optional<NormalizedTxn> actOpt = documents.byMessageId(msgId);
            if (actOpt.isEmpty()) {
                divergences.add(new Divergence(
                        "message:" + msgId,
                        describe(exp),
                        "<missing>"));
                continue;
            }
            NormalizedTxn act = actOpt.get();
            if (!Backfill.sameTransaction(exp, act)) {
                divergences.add(new Divergence(
                        "message:" + msgId,
                        describe(exp),
                        describe(act)));
            }
        }

        return divergences;
    }

    private static void compareFields(
            String prefix, NormalizedTxn exp, NormalizedTxn act, List<Divergence> out) {
        if (exp.category() != act.category()) {
            out.add(new Divergence(prefix + ".category", exp.category().name(), act.category().name()));
        }
        if (!exp.merchant().equals(act.merchant())) {
            out.add(new Divergence(prefix + ".merchant", exp.merchant(), act.merchant()));
        }
        Set<String> expIds = new TreeSet<>(exp.sourceMessageIds());
        Set<String> actIds = new TreeSet<>(act.sourceMessageIds());
        if (!expIds.equals(actIds)) {
            out.add(new Divergence(prefix + ".sourceMessageIds", expIds.toString(), actIds.toString()));
        }
    }

    private static EnumMap<Category, BigDecimal> zeroTotals() {
        EnumMap<Category, BigDecimal> m = new EnumMap<>(Category.class);
        for (Category c : Category.values()) {
            m.put(c, BigDecimal.ZERO.setScale(2));
        }
        return m;
    }

    private static String describe(NormalizedTxn t) {
        return t.accountLast4() + "|" + t.occurredAt() + "|" + t.direction()
                + "|" + t.amount().toPlainString() + "|" + t.category()
                + "|" + t.merchant() + "|" + t.sourceMessageIds();
    }

    /** One place the two stores disagree. */
    public record Divergence(String what, String inSql, String inDocuments) {}
}