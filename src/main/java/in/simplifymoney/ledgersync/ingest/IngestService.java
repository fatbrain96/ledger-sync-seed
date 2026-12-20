package in.simplifymoney.ledgersync.ingest;

import in.simplifymoney.ledgersync.json.Json;
import in.simplifymoney.ledgersync.model.Category;
import in.simplifymoney.ledgersync.model.Direction;
import in.simplifymoney.ledgersync.model.NormalizedTxn;
import in.simplifymoney.ledgersync.model.RawMessage;
import in.simplifymoney.ledgersync.parse.Amounts;
import in.simplifymoney.ledgersync.parse.Dates;
import in.simplifymoney.ledgersync.parse.ParsedTxn;
import in.simplifymoney.ledgersync.parse.Parsers;
import in.simplifymoney.ledgersync.store.LedgerStore;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Stream;

public final class IngestService {

    private static final BigDecimal MICRO_LIMIT = new BigDecimal("100.00");
    private static final Duration TRANSFER_WINDOW = Duration.ofMinutes(15);
    private static final Pattern UPI_MERCHANT = Pattern.compile("\\bUPI\\b", Pattern.CASE_INSENSITIVE);

    private final Parsers parsers;
    private final LedgerStore store;

    public IngestService(Parsers parsers, LedgerStore store) {
        this.parsers = parsers;
        this.store = store;
    }

    public Stats ingestFile(Path corpus) throws IOException {
        return ingestMessages(readCorpus(corpus));
    }

    public Stats ingestMessages(List<RawMessage> messages) {
        int skipped = 0;

        // 1. Seed with existing transactions so overlapping batches and split transfers merge cleanly.
        Map<String, Candidate> byKey = new LinkedHashMap<>();
        for (NormalizedTxn existing : store.all()) {
            OffsetDateTime at = normalizeTime(existing.occurredAt());
            String key = naturalKey(existing.accountLast4(), at, existing.direction(), existing.amount());
            Candidate c = byKey.computeIfAbsent(key, k -> new Candidate(
                    k, existing.accountLast4(), at, existing.direction(), existing.amount(), existing.merchant()));
            c.messageIds.addAll(existing.sourceMessageIds());
        }

        // 2. Parse incoming messages and group duplicates by natural key.
        Set<String> touchedKeys = new HashSet<>();
        for (RawMessage m : messages) {
            Optional<ParsedTxn> parsed = parsers.parse(m);
            if (parsed.isEmpty()) {
                skipped++;
                continue;
            }
            ParsedTxn p = parsed.get();
            OffsetDateTime at = normalizeTime(p.occurredAt());
            String key = naturalKey(p.accountLast4(), at, p.direction(), p.amount());

            Candidate c = byKey.computeIfAbsent(key, k -> new Candidate(
                    k, p.accountLast4(), at, p.direction(), p.amount(), p.merchant()));
            if (c.merchant.isBlank() && p.merchant() != null && !p.merchant().isBlank()) {
                c.merchant = p.merchant();
            }
            c.messageIds.add(p.sourceMessageId());
            BigDecimal bal = Amounts.statedAccountBalance(m.body());
            if (bal != null) {
                c.statedBalance = bal;
            }
            touchedKeys.add(key);
        }

        // 3. Sort chronologically and pair cross-account self-transfers.
        List<Candidate> all = new ArrayList<>(byKey.values());
        all.sort(Comparator.comparing((Candidate c) -> c.occurredAt)
                .thenComparing(c -> c.accountLast4)
                .thenComparing(c -> c.direction)
                .thenComparing(c -> c.amount));

        Map<Candidate, Candidate> transferPartner = findTransferPartners(all);

        // 4. Upsert transactions touched by this batch (plus any prior leg newly paired as a transfer).
        for (Candidate c : all) {
            Candidate partner = transferPartner.get(c);
            boolean shouldUpsert = touchedKeys.contains(c.key)
                    || (partner != null && touchedKeys.contains(partner.key));
            if (!shouldUpsert) continue;

            Category cat = classify(c, partner != null);
            store.upsert(new NormalizedTxn(
                    c.accountLast4,
                    c.occurredAt,
                    c.direction,
                    c.amount,
                    cat,
                    c.merchant,
                    new ArrayList<>(c.messageIds)));

            if (c.statedBalance != null) {
                store.recordBalance(c.key, c.statedBalance);
            }
        }

        return new Stats(messages.size(), touchedKeys.size(), skipped);
    }

    private static Map<Candidate, Candidate> findTransferPartners(List<Candidate> all) {
        Map<Candidate, Candidate> partners = new HashMap<>();
        List<Candidate> debits = all.stream().filter(c -> c.direction == Direction.DEBIT).toList();
        List<Candidate> credits = all.stream().filter(c -> c.direction == Direction.CREDIT).toList();

        for (Candidate debit : debits) {
            Candidate bestCredit = null;
            long bestGapSeconds = Long.MAX_VALUE;

            for (Candidate credit : credits) {
                if (partners.containsKey(credit)) continue;
                if (debit.accountLast4.equals(credit.accountLast4)) continue;
                if (debit.amount.compareTo(credit.amount) != 0) continue;

                long gapSeconds = Math.abs(
                        Duration.between(debit.occurredAt, credit.occurredAt).getSeconds());
                if (gapSeconds <= TRANSFER_WINDOW.getSeconds() && gapSeconds < bestGapSeconds) {
                    bestGapSeconds = gapSeconds;
                    bestCredit = credit;
                }
            }

            if (bestCredit != null) {
                partners.put(debit, bestCredit);
                partners.put(bestCredit, debit);
            }
        }
        return partners;
    }

    private static Category classify(Candidate c, boolean isTransfer) {
        if (isTransfer) return Category.TRANSFER;
        if (c.direction == Direction.CREDIT) return Category.INCOME;
        if (c.amount.compareTo(MICRO_LIMIT) <= 0
                && UPI_MERCHANT.matcher(c.merchant).find()) {
            return Category.MICRO;
        }
        return Category.SPEND;
    }

    public static OffsetDateTime normalizeTime(OffsetDateTime t) {
        return t.withOffsetSameInstant(Dates.IST).truncatedTo(ChronoUnit.MINUTES);
    }

    public static String naturalKey(NormalizedTxn t) {
        return naturalKey(t.accountLast4(), normalizeTime(t.occurredAt()), t.direction(), t.amount());
    }

    public static String naturalKey(String acct, OffsetDateTime at, Direction dir, BigDecimal amt) {
        return acct + "|" + at + "|" + dir + "|" + amt.toPlainString();
    }

    public static List<RawMessage> readCorpus(Path corpus) throws IOException {
        List<RawMessage> out = new ArrayList<>();
        try (Stream<String> lines = Files.lines(corpus)) {
            for (String line : (Iterable<String>) lines.filter(s -> !s.isBlank())::iterator) {
                Map<String, Object> o = Json.parseObject(line);
                out.add(new RawMessage(
                        (String) o.get("message_id"),
                        (String) o.get("channel"),
                        (String) o.get("sender"),
                        OffsetDateTime.parse((String) o.get("received_at")),
                        (String) o.get("device_id"),
                        (String) o.get("body")));
            }
        }
        return out;
    }

    private static final class Candidate {
        final String key;
        final String accountLast4;
        final OffsetDateTime occurredAt;
        final Direction direction;
        final BigDecimal amount;
        String merchant;
        BigDecimal statedBalance;
        final TreeSet<String> messageIds = new TreeSet<>();

        Candidate(String key, String accountLast4, OffsetDateTime occurredAt, Direction direction,
                  BigDecimal amount, String merchant) {
            this.key = key;
            this.accountLast4 = accountLast4;
            this.occurredAt = occurredAt;
            this.direction = direction;
            this.amount = amount;
            this.merchant = merchant == null ? "" : merchant;
        }
    }

    public record Stats(int messagesRead, int transactionsWritten, int messagesSkipped) {}
}