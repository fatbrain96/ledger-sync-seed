package in.simplifymoney.ledgersync.store;

import in.simplifymoney.ledgersync.model.NormalizedTxn;
import java.util.List;
import java.math.BigDecimal;
import java.util.Collections;
import java.util.Map;


/**
 * Where transactions live.
 */
public interface LedgerStore {

    /** Record a bank-stated balance observed alongside a transaction key. */
    default void recordBalance(String txnKey, BigDecimal statedBalance) {}

    /** All recorded bank-stated balances keyed by transaction natural key. */
    default Map<String, BigDecimal> statedBalances() {
        return Collections.emptyMap();
    }

    void save(NormalizedTxn txn);

    /**
     * Insert a transaction, or merge its sourceMessageIds and update its
     * category if the same transaction already exists.
     */
    default void upsert(NormalizedTxn txn) {
        save(txn);
    }

    List<NormalizedTxn> all();

    long count();
}