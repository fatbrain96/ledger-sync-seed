package in.simplifymoney.ledgersync.parse;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class Amounts {

    private Amounts() {}

    private static final String NUMBER = "([0-9]+(?:,[0-9]+)*(?:\\.[0-9]{1,2})?)";

    private static final Pattern AMOUNT = Pattern.compile(
            "(?:\\b(?:Rs\\.?|INR)|\u20B9)\\s*" + NUMBER,
            Pattern.CASE_INSENSITIVE);

    private static final Pattern BALANCE = Pattern.compile(
            "(?:Avl\\s*Bal|Available\\s*Balance|BalAvl|Avl\\s*Limit)\\s*:?\\s*"
                    + "(?:(?:Rs\\.?|INR)|\u20B9)\\s*" + NUMBER,
            Pattern.CASE_INSENSITIVE);

    private static final Pattern ACCOUNT_BALANCE = Pattern.compile(
            "(?:Avl\\s*Bal|Available\\s*Balance|BalAvl)\\s*:?\\s*"
                    + "(?:(?:Rs\\.?|INR)|\u20B9)\\s*" + NUMBER,
            Pattern.CASE_INSENSITIVE);

    /** The transaction amount: the first non-balance rupee figure in the message. */
    public static BigDecimal first(String body) {
        if (body == null) return null;
        String withoutBalance = BALANCE.matcher(body).replaceAll(" ");
        Matcher m = AMOUNT.matcher(withoutBalance);
        if (!m.find()) return null;
        return toDecimal(m.group(1));
    }

    /** The balance the bank quoted, if it quoted one. */
    public static BigDecimal statedBalance(String body) {
        if (body == null) return null;
        Matcher m = BALANCE.matcher(body);
        if (!m.find()) return null;
        return toDecimal(m.group(1));
    }

    /** Bank account balance only (excludes credit-card Avl Limit). */
    public static BigDecimal statedAccountBalance(String body) {
        if (body == null) return null;
        Matcher m = ACCOUNT_BALANCE.matcher(body);
        if (!m.find()) return null;
        return toDecimal(m.group(1));
    }

    private static BigDecimal toDecimal(String raw) {
        return new BigDecimal(raw.replace(",", "")).setScale(2, RoundingMode.UNNECESSARY);
    }
}