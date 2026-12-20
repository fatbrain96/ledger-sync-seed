package in.simplifymoney.ledgersync.store;

import in.simplifymoney.ledgersync.model.NormalizedTxn;
import java.util.List;

/**
 * Where transactions live.
 */
public interface LedgerStore {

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