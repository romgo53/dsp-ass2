package com.dsp.ass2;

import com.dsp.ass2.ngrams.NgramParser;
import org.junit.Test;

public class TestNgramParser {

        @Test
        public void runMainAsTest() {
                // Call the existing main to exercise the parsing logic;
                // Surefire will treat this as a test.
                TestNgramParser.main(new String[0]);
        }

        public static void main(String[] args) {

                // ---- Test 1: parsing value ----
                String value = "1997\t42\t10";
                NgramParser.ParsedValue pv = NgramParser.parseValue(value);

                System.out.println("Year = " + pv.year); // 1997
                System.out.println("MatchCount = " + pv.matchCount); // 42
                System.out.println("Decade = " +
                                NgramParser.decadeOf(pv.year)); // 1990

                // ---- Test 2: bigram split ----
                String bigram = "New   York";
                String[] words = NgramParser.splitBigramKey(bigram);

                System.out.println("w1 = " + words[0]); // new
                System.out.println("w2 = " + words[1]); // york

                // ---- Test 3: language|decade key ----
                String key = NgramParser.langDecadeKey("eng", 1990);

                System.out.println("LangDecadeKey = " + key); // eng|1990

                // ---- Edge case tests ----
                System.out.println("Bad value test = " +
                                NgramParser.parseValue("abc\tdef"));

                System.out.println("Bad bigram test = " +
                                NgramParser.splitBigramKey("onlyoneword"));
        }
}
