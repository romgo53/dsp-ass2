package com.dsp.ass2.topk;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;
import java.util.PriorityQueue;

/**
 * Reducer for extracting Top-100 collocations per (lang, decade).
 */
public class TopKReducer
        extends Reducer<Text, Text, Text, DoubleWritable> {

    private static final int K = 100;

    private static class Entry {
        String bigram;
        double llr;

        Entry(String bigram, double llr) {
            this.bigram = bigram;
            this.llr = llr;
        }
    }

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        PriorityQueue<Entry> pq = new PriorityQueue<>(K, (a, b) -> Double.compare(a.llr, b.llr));

        for (Text v : values) {
            String[] parts = v.toString().split("\\|", 2);
            if (parts.length != 2)
                continue;

            double llr = Double.parseDouble(parts[0]);
            String bigram = parts[1];

            pq.offer(new Entry(bigram, llr));
            if (pq.size() > K) {
                pq.poll(); // remove smallest
            }
        }

        // Output in descending order
        Entry[] result = pq.toArray(new Entry[0]);
        java.util.Arrays.sort(result,
                (a, b) -> Double.compare(b.llr, a.llr));

        for (Entry e : result) {
            context.write(
                    new Text(key.toString() + "|" + e.bigram),
                    new DoubleWritable(e.llr));
        }
    }
}
