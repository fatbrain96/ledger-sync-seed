package in.simplifymoney.ledgersync.parse;

import in.simplifymoney.ledgersync.model.Direction;
import in.simplifymoney.ledgersync.model.RawMessage;
import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Bank transaction alert emails.
 */
public final class EmailParser implements MessageParser {

    private static final Pattern DATE_HEADER = Pattern.compile("(?m)^Date:\\s*(.+)$");
    private static final Pattern TXN_LINE = Pattern.compile(
            "account ending (?<acct>\\d{4}) has been (?<dir>debited|credited) with\\b",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern MERCHANT = Pattern.compile(
            "(?m)^Merchant\\s*/\\s*Remarks:\\s*(.+)$",
            Pattern.CASE_INSENSITIVE);

    @Override
    public boolean supports(RawMessage m) {
        return "email".equals(m.channel());
    }

    @Override
    public Optional<ParsedTxn> parse(RawMessage m) {
        String body = m.body();
        if (body == null) return Optional.empty();

        Matcher txn = TXN_LINE.matcher(body);
        Matcher date = DATE_HEADER.matcher(body);
        Matcher merchant = MERCHANT.matcher(body);
        if (!txn.find() || !date.find() || !merchant.find()) {
            return Optional.empty();
        }

        BigDecimal amount = Amounts.first(body);
        OffsetDateTime at = Dates.rfc1123Ist(date.group(1));
        if (amount == null || at == null) return Optional.empty();

        Direction dir = "debited".equalsIgnoreCase(txn.group("dir"))
                ? Direction.DEBIT : Direction.CREDIT;
        return Optional.of(new ParsedTxn(
                txn.group("acct"),
                at,
                dir,
                amount,
                merchant.group(1).trim(),
                Amounts.statedBalance(body),
                m.messageId()));
    }
}