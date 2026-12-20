package in.simplifymoney.ledgersync.store;

import in.simplifymoney.ledgersync.ingest.IngestService;
import in.simplifymoney.ledgersync.model.NormalizedTxn;
import in.simplifymoney.ledgersync.parse.Dates;
import java.time.OffsetDateTime;
import java.time.YearMonth;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;

/**
 * Moves everything already in the SQL store into the document store.
 * Deduplicates legacy SQL rows and is idempotent across re-runs and partial failures.
 */
public final class Backfill {

    private final SqlLedgerStore source;
    private final DocumentStore target;

    public Backfill(SqlLedgerStore source, DocumentStore target) {
        this.source = source;
        this.target = target;
    }

    public Result run() {
        List<NormalizedTxn> rawRows = source.all();
        long read = rawRows.size();

        List<NormalizedTxn> canonical = canonicalize(rawRows);
        long collapsedDuplicates = read - canonical.size();

        Map<String, Map<String, NormalizedTxn>> existingByPartition = new HashMap<>();
        long written = 0;
        long alreadyPresent = 0;

        for (NormalizedTxn txn : canonical) {
            YearMonth ym = YearMonth.from(txn.occurredAt().withOffsetSameInstant(Dates.IST));
            String partitionKey = txn.accountLast4() + "|" + ym;
            Map<String, NormalizedTxn> partition = existingByPartition.computeIfAbsent(partitionKey, k -> {
                Map<String, NormalizedTxn> m = new HashMap<>();
                for (NormalizedTxn existing : target.forAccountMonth(txn.accountLast4(), ym)) {
                    m.put(IngestService.naturalKey(existing), existing);
                }
                return m;
            });

            String key = IngestService.naturalKey(txn);
            NormalizedTxn existing = partition.get(key);
            if (existing != null && sameTransaction(existing, txn) && allMessagePointersMatch(txn)) {
                alreadyPresent++;
                continue;
            }

            target.save(txn);
            partition.put(key, txn);
            written++;
        }

        return new Result(read, written, collapsedDuplicates + alreadyPresent);
    }

    private boolean allMessagePointersMatch(NormalizedTxn txn) {
        for (String msgId : txn.sourceMessageIds()) {
            Optional<NormalizedTxn> mapped = target.byMessageId(msgId);
            if (mapped.isEmpty() || !sameTransaction(mapped.get(), txn)) {
                return false;
            }
        }
        return true;
    }

    static List<NormalizedTxn> canonicalize(List<NormalizedTxn> rawRows) {
        Map<String, MutableRow> byKey = new LinkedHashMap<>();
        for (NormalizedTxn r : rawRows) {
            OffsetDateTime at = IngestService.normalizeTime(r.occurredAt());
            String key = IngestService.naturalKey(r.accountLast4(), at, r.direction(), r.amount());
            MutableRow acc = byKey.computeIfAbsent(key, k -> new MutableRow(
                    r.accountLast4(), at, r.direction(), r.amount(), r.category(), r.merchant()));
            if (acc.merchant.isBlank() && r.merchant() != null && !r.merchant().isBlank()) {
                acc.merchant = r.merchant();
            }
            acc.messageIds.addAll(r.sourceMessageIds());
        }

        List<NormalizedTxn> out = new ArrayList<>(byKey.size());
        for (MutableRow m : byKey.values()) {
            out.add(new NormalizedTxn(
                    m.accountLast4, m.occurredAt, m.direction, m.amount,
                    m.category, m.merchant, new ArrayList<>(m.messageIds)));
        }
        return out;
    }

    static boolean sameTransaction(NormalizedTxn a, NormalizedTxn b) {
        if (!a.accountLast4().equals(b.accountLast4())) return false;
        if (!a.occurredAt().isEqual(b.occurredAt())) return false;
        if (a.direction() != b.direction()) return false;
        if (a.amount().compareTo(b.amount()) != 0) return false;
        if (a.category() != b.category()) return false;
        if (!a.merchant().equals(b.merchant())) return false;
        return new TreeSet<>(a.sourceMessageIds()).equals(new TreeSet<>(b.sourceMessageIds()));
    }

    private static final class MutableRow {
        final String accountLast4;
        final OffsetDateTime occurredAt;
        final in.simplifymoney.ledgersync.model.Direction direction;
        final java.math.BigDecimal amount;
        final in.simplifymoney.ledgersync.model.Category category;
        String merchant;
        final TreeSet<String> messageIds = new TreeSet<>();

        MutableRow(String accountLast4, OffsetDateTime occurredAt,
                   in.simplifymoney.ledgersync.model.Direction direction,
                   java.math.BigDecimal amount,
                   in.simplifymoney.ledgersync.model.Category category,
                   String merchant) {
            this.accountLast4 = accountLast4;
            this.occurredAt = occurredAt;
            this.direction = direction;
            this.amount = amount;
            this.category = category;
            this.merchant = merchant == null ? "" : merchant;
        }
    }

    public record Result(long read, long written, long skipped) {}
}