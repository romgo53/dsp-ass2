package com.dsp.ass2.common;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * Reducer for summing counts.
 *
 * Used as the final aggregation step for bigram/unigram counts.
 */
public class CountReducer
        extends Reducer<Text, LongWritable, Text, LongWritable> {

    private final LongWritable outVal = new LongWritable();

    @Override
    protected void reduce(Text key, Iterable<LongWritable> values, Context context)
            throws IOException, InterruptedException {

        long sum = 0L;
        for (LongWritable v : values) {
            sum += v.get();
        }

        outVal.set(sum);
        context.write(key, outVal);
    }
}
