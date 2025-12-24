package com.dsp.ass2.llr;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Reducer for computing Log Likelihood Ratio (LLR).
 *
 * Input:
 * key = lang|decade
 * value = U|word|count or B|w1 w2|count
 *
 * Output:
 * key = lang|decade|w1 w2
 * value = llr
 */
public class LLRReducer
        extends Reducer<Text, Text, Text, DoubleWritable> {

    private final Map<String, Long> unigramCounts = new HashMap<>();
    private final Text outKey = new Text();
    private final DoubleWritable outVal = new DoubleWritable();

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        unigramCounts.clear();

        // First pass: collect unigrams
        for (Text v : values) {
            String s = v.toString();
            if (s.startsWith("U|")) {
                String[] parts = s.split("\\|", 3);
                if (parts.length == 3) {
                    unigramCounts.put(parts[1], Long.parseLong(parts[2]));
                }
            }
        }

        // Second pass: process bigrams
        for (Text v : values) {
            String s = v.toString();
            if (!s.startsWith("B|"))
                continue;

            String[] parts = s.split("\\|", 3);
            if (parts.length != 3)
                continue;

            String[] words = parts[1].split(" ");
            if (words.length != 2)
                continue;

            String w1 = words[0];
            String w2 = words[1];
            long c12 = Long.parseLong(parts[2]);

            Long c1 = unigramCounts.get(w1);
            Long c2 = unigramCounts.get(w2);

            if (c1 == null || c2 == null)
                continue;

            double llr = computeLLR(c1, c2, c12);

            outKey.set(key.toString() + "|" + w1 + " " + w2);
            outVal.set(llr);
            context.write(outKey, outVal);
        }
    }

    /**
     * Log Likelihood Ratio computation.
     * Uses standard Dunning formulation.
     */
    private double computeLLR(long c1, long c2, long c12) {

        if (c12 == 0)
            return 0.0;

        double p = (double) c2;
        double k11 = c12;
        double k12 = c1 - c12;
        double k21 = p - c12;
        double k22 = Math.max(1.0, p - c1);

        return 2.0 * (logL(k11, k11 + k12, k11 + k21) +
                logL(k12, k11 + k12, k12 + k22) +
                logL(k21, k21 + k22, k11 + k21) +
                logL(k22, k21 + k22, k12 + k22));
    }

    private double logL(double k, double n, double x) {
        if (k == 0)
            return 0.0;
        return k * Math.log(k / (n * x));
    }
}
