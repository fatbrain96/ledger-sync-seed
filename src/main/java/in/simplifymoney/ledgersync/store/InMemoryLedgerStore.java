package in.simplifymoney.ledgersync.store;

import in.simplifymoney.ledgersync.model.NormalizedTxn;
import in.simplifymoney.ledgersync.parse.Dates;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.math.BigDecimal;

/** Used by SelfCheck and by tests. */
public final class InMemoryLedgerStore implements LedgerStore {

    private final List<NormalizedTxn> rows = new ArrayList<>();
    private final Map<String, Integer> indexByKey = new LinkedHashMap<>();
    private final Map<String, BigDecimal> balancesByKey = new LinkedHashMap<>();

    @Override
    public void save(NormalizedTxn txn) {
        rows.add(txn);
    }

    @Override
    public void upsert(NormalizedTxn txn) {
        String key = naturalKey(txn);
        Integer existingIdx = indexByKey.get(key);

        if (existingIdx == null) {
            TreeSet<String> sortedIds = new TreeSet<>(txn.sourceMessageIds());
            indexByKey.put(key, rows.size());
            rows.add(new NormalizedTxn(
                    txn.accountLast4(), txn.occurredAt(), txn.direction(),
                    txn.amount(), txn.category(), txn.merchant(),
                    new ArrayList<>(sortedIds)));
            return;
        }

        NormalizedTxn existing = rows.get(existingIdx);
        TreeSet<String> mergedIds = new TreeSet<>(existing.sourceMessageIds());
        mergedIds.addAll(txn.sourceMessageIds());
        String merchant = !existing.merchant().isBlank() ? existing.merchant() : txn.merchant();

        rows.set(existingIdx, new NormalizedTxn(
                existing.accountLast4(), existing.occurredAt(), existing.direction(),
                existing.amount(), txn.category(), merchant,
                new ArrayList<>(mergedIds)));
    }

    @Override
    public List<NormalizedTxn> all() {
        return Collections.unmodifiableList(rows);
    }

    @Override
    public long count() {
        return rows.size();
    }

    @Override
    public void recordBalance(String txnKey, BigDecimal statedBalance) {
        if (txnKey != null && statedBalance != null) {
            balancesByKey.put(txnKey, statedBalance);
        }
    }

    @Override
    public Map<String, BigDecimal> statedBalances() {
        return Collections.unmodifiableMap(balancesByKey);
    }

    

    private static String naturalKey(NormalizedTxn t) {
        String minute = t.occurredAt()
                .withOffsetSameInstant(Dates.IST)
                .truncatedTo(ChronoUnit.MINUTES)
                .toString();
        return t.accountLast4() + "|" + minute + "|" + t.direction() + "|" + t.amount().toPlainString();
    }
}