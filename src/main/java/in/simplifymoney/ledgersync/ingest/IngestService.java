package in.simplifymoney.ledgersync.ingest;

import in.simplifymoney.ledgersync.json.Json;
import in.simplifymoney.ledgersync.model.Category;
import in.simplifymoney.ledgersync.model.Direction;
import in.simplifymoney.ledgersync.model.NormalizedTxn;
import in.simplifymoney.ledgersync.model.RawMessage;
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
        List<RawMessage> messages = readCorpus(corpus);
        int skipped = 0;

        // 1. Group messages that describe the same real transaction.
        Map<String, Candidate> byKey = new LinkedHashMap<>();
        for (RawMessage m : messages) {
            Optional<ParsedTxn> parsed = parsers.parse(m);
            if (parsed.isEmpty()) {
                skipped++;
                continue;
            }
            ParsedTxn p = parsed.get();
            OffsetDateTime at = p.occurredAt()
                    .withOffsetSameInstant(Dates.IST)
                    .truncatedTo(ChronoUnit.MINUTES);
            String key = p.accountLast4() + "|" + at + "|" + p.direction() + "|" + p.amount().toPlainString();

            Candidate c = byKey.computeIfAbsent(key, k -> new Candidate(
                    p.accountLast4(), at, p.direction(), p.amount(), p.merchant()));
            c.messageIds.add(p.sourceMessageId());
        }

        // 2. Sort chronologically so transfer matching and ledger output are deterministic.
        List<Candidate> all = new ArrayList<>(byKey.values());
        all.sort(Comparator.comparing((Candidate c) -> c.occurredAt)
                .thenComparing(c -> c.accountLast4)
                .thenComparing(c -> c.direction)
                .thenComparing(c -> c.amount));

        // 3. Pair cross-account self-transfers, then classify and save each transaction.
        Set<Candidate> transferLegs = findTransferLegs(all);
        for (Candidate c : all) {
            Category cat = classify(c, transferLegs.contains(c));
            store.save(new NormalizedTxn(
                    c.accountLast4,
                    c.occurredAt,
                    c.direction,
                    c.amount,
                    cat,
                    c.merchant,
                    new ArrayList<>(c.messageIds)));
        }

        return new Stats(messages.size(), all.size(), skipped);
    }

    private static Set<Candidate> findTransferLegs(List<Candidate> all) {
        Set<Candidate> paired = new HashSet<>();
        List<Candidate> debits = all.stream().filter(c -> c.direction == Direction.DEBIT).toList();
        List<Candidate> credits = all.stream().filter(c -> c.direction == Direction.CREDIT).toList();

        for (Candidate debit : debits) {
            Candidate bestCredit = null;
            long bestGapSeconds = Long.MAX_VALUE;

            for (Candidate credit : credits) {
                if (paired.contains(credit)) continue;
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
                paired.add(debit);
                paired.add(bestCredit);
            }
        }
        return paired;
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
        final String accountLast4;
        final OffsetDateTime occurredAt;
        final Direction direction;
        final BigDecimal amount;
        final String merchant;
        final TreeSet<String> messageIds = new TreeSet<>();

        Candidate(String accountLast4, OffsetDateTime occurredAt, Direction direction,
                  BigDecimal amount, String merchant) {
            this.accountLast4 = accountLast4;
            this.occurredAt = occurredAt;
            this.direction = direction;
            this.amount = amount;
            this.merchant = merchant == null ? "" : merchant;
        }
    }

    public record Stats(int messagesRead, int transactionsWritten, int messagesSkipped) {}
}