package com.dsp.ass2.ngrams;

import java.util.Locale;

/**
 * Utilities for parsing Google Ngrams SequenceFile records.
 *
 * key = ngram (Text)
 * value = "YEAR<TAB>MATCH_COUNT<TAB>VOLUME_COUNT" (Text)
 */
public final class NgramParser {

    private NgramParser() {
    }

    public static final class ParsedValue {
        public final int year;
        public final long matchCount;
        public final long volumeCount;

        public ParsedValue(int year, long matchCount, long volumeCount) {
            this.year = year;
            this.matchCount = matchCount;
            this.volumeCount = volumeCount;
        }
    }

    /**
     * Parses value string: "year \t matchCount \t volumeCount"
     */
    public static ParsedValue parseValue(String value) {
        if (value == null)
            return null;
        String[] parts = value.split("\t");
        if (parts.length < 2)
            return null;

        try {
            int year = Integer.parseInt(parts[0]);
            long match = Long.parseLong(parts[1]);
            long volume = (parts.length >= 3) ? Long.parseLong(parts[2]) : 0L;
            return new ParsedValue(year, match, volume);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * Example: 1997 -> 1990
     */
    public static int decadeOf(int year) {
        return (year / 10) * 10;
    }

    /**
     * Minimal normalization for English + Hebrew
     */
    public static String normalizeToken(String token) {
        if (token == null)
            return "";
        return token.trim()
                .replaceAll("\\s+", " ")
                .toLowerCase(Locale.ROOT);
    }

    /**
     * Splits a 2-gram key ("w1 w2") into tokens
     */
    public static String[] splitBigramKey(String ngramKey) {
        if (ngramKey == null)
            return null;
        String[] toks = ngramKey.trim().split("\\s+");
        if (toks.length != 2)
            return null;

        toks[0] = normalizeToken(toks[0]);
        toks[1] = normalizeToken(toks[1]);

        if (toks[0].isEmpty() || toks[1].isEmpty())
            return null;
        return toks;
    }

    /**
     * language|decade key (e.g., eng|1990)
     */
    public static String langDecadeKey(String lang, int decade) {
        return lang + "|" + decade;
    }
}
