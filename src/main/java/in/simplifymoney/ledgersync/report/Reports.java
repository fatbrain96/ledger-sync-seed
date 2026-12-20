package in.simplifymoney.ledgersync.report;

import in.simplifymoney.ledgersync.ingest.IngestService;
import in.simplifymoney.ledgersync.model.Category;
import in.simplifymoney.ledgersync.model.Direction;
import in.simplifymoney.ledgersync.model.NormalizedTxn;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

public final class Reports {

    private Reports() {}

    private static final BigDecimal ZERO = BigDecimal.ZERO.setScale(2);

    public static Map<String, Object> summary(List<NormalizedTxn> ledger) {
        Map<String, Object> accounts = new LinkedHashMap<>();
        for (String acct : new TreeSet<>(ledger.stream()
                .map(NormalizedTxn::accountLast4).toList())) {

            BigDecimal spend = ZERO;
            BigDecimal income = ZERO;
            int microCount = 0;
            BigDecimal microTotal = ZERO;
            BigDecimal transferredOut = ZERO;
            BigDecimal transferredIn = ZERO;

            for (NormalizedTxn t : ledger) {
                if (!t.accountLast4().equals(acct)) continue;
                switch (t.category()) {
                    case SPEND -> spend = spend.add(t.amount());
                    case INCOME -> income = income.add(t.amount());
                    case MICRO -> {
                        microCount++;
                        microTotal = microTotal.add(t.amount());
                    }
                    case TRANSFER -> {
                        if (t.direction() == Direction.DEBIT) {
                            transferredOut = transferredOut.add(t.amount());
                        } else {
                            transferredIn = transferredIn.add(t.amount());
                        }
                    }
                }
            }

            Map<String, Object> a = new LinkedHashMap<>();
            a.put("spend", spend.toPlainString());
            a.put("income", income.toPlainString());
            a.put("micro_count", microCount);
            a.put("micro_total", microTotal.toPlainString());
            a.put("transferred_out", transferredOut.toPlainString());
            a.put("transferred_in", transferredIn.toPlainString());
            accounts.put(acct, a);
        }
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("accounts", accounts);
        return doc;
    }

    public static Map<String, Object> ledgerDocument(List<NormalizedTxn> ledger) {
        List<Object> rows = ledger.stream().map(t -> {
            Map<String, Object> r = new LinkedHashMap<>();
            r.put("account_last4", t.accountLast4());
            r.put("occurred_at", t.occurredAt().toString());
            r.put("direction", t.direction().name().toLowerCase());
            r.put("amount", t.amount().toPlainString());
            r.put("category", t.category().name());
            r.put("merchant", t.merchant());
            r.put("source_message_ids", t.sourceMessageIds());
            return (Object) r;
        }).toList();
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("transactions", rows);
        return doc;
    }

    public static Map<String, Object> reconciliation(List<NormalizedTxn> ledger) {
        return reconciliation(ledger, Map.of());
    }

    /**
     * Walks each account's transactions chronologically and compares the
     * computed running balance against bank-stated Avl Bal observations.
     */
    public static Map<String, Object> reconciliation(
            List<NormalizedTxn> ledger, Map<String, BigDecimal> statedBalances) {
        List<Object> discrepancies = new ArrayList<>();

        for (String acct : new TreeSet<>(ledger.stream()
                .map(NormalizedTxn::accountLast4).toList())) {
            List<NormalizedTxn> txns = ledger.stream()
                    .filter(t -> t.accountLast4().equals(acct))
                    .sorted(Comparator.comparing(NormalizedTxn::occurredAt)
                            .thenComparing(NormalizedTxn::direction)
                            .thenComparing(NormalizedTxn::amount)
                            .thenComparing(NormalizedTxn::merchant))
                    .toList();

            BigDecimal running = null;
            OffsetDateTime lastCheckedAt = null;

            for (NormalizedTxn t : txns) {
                BigDecimal stated = statedBalances.get(IngestService.naturalKey(t));

                if (running == null) {
                    if (stated != null) {
                        running = stated;
                        lastCheckedAt = t.occurredAt();
                    }
                    continue;
                }

                running = (t.direction() == Direction.DEBIT)
                        ? running.subtract(t.amount())
                        : running.add(t.amount());

                if (stated != null) {
                    BigDecimal diff = running.subtract(stated);
                    if (diff.compareTo(BigDecimal.ZERO) != 0) {
                        String kind = diff.signum() > 0 ? "missing debit" : "missing credit";
                        String gap = diff.abs().setScale(2, RoundingMode.HALF_UP).toPlainString();

                        Map<String, Object> d = new LinkedHashMap<>();
                        d.put("account_last4", acct);
                        d.put("occurred_at", t.occurredAt().toString());
                        d.put("amount", gap);
                        d.put("note", String.format(
                                "Unexplained %s of %s between %s and %s: ledger expected balance %s, "
                                        + "bank stated %s (no supporting message in corpus; no synthetic row created).",
                                kind, gap, lastCheckedAt, t.occurredAt(),
                                running.setScale(2, RoundingMode.HALF_UP).toPlainString(),
                                stated.setScale(2, RoundingMode.HALF_UP).toPlainString()));
                        discrepancies.add(d);

                        // Re-anchor so subsequent transactions don't re-report the same gap.
                        running = stated;
                    }
                    lastCheckedAt = t.occurredAt();
                }
            }
        }

        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("discrepancies", discrepancies);
        return doc;
    }

    public static Map<Category, BigDecimal> byCategory(List<NormalizedTxn> ledger) {
        Map<Category, BigDecimal> out = new LinkedHashMap<>();
        for (Category c : Category.values()) out.put(c, ZERO);
        for (NormalizedTxn t : ledger) {
            out.put(t.category(), out.get(t.category()).add(t.amount()));
        }
        return out;
    }
}