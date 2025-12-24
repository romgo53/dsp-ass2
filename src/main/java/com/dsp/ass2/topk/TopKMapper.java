package com.dsp.ass2.topk;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Mapper for Top-K collocations.
 *
 * Input:
 * key = lang|decade|w1 w2
 * value = llr
 *
 * Output:
 * key = lang|decade
 * value = llr|w1 w2
 */
public class TopKMapper
        extends Mapper<Text, DoubleWritable, Text, Text> {

    private final Text outKey = new Text();
    private final Text outVal = new Text();

    @Override
    protected void map(Text key, DoubleWritable value, Context context)
            throws IOException, InterruptedException {

        String[] parts = key.toString().split("\\|", 3);
        if (parts.length != 3)
            return;

        String langDecade = parts[0] + "|" + parts[1];
        String bigram = parts[2];

        outKey.set(langDecade);
        outVal.set(value.get() + "|" + bigram);

        context.write(outKey, outVal);
    }
}
