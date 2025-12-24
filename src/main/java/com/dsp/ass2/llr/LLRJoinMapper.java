package com.dsp.ass2.llr;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Mapper for Job 3: Join unigrams + bigrams for LLR computation.
 *
 * Input (from previous jobs):
 * Bigram: lang|decade|w1 w2 c12
 * Unigram: lang|decade|w c
 *
 * Output:
 * key = lang|decade
 * value = tagged record:
 * U|word|count
 * B|w1 w2|count
 */
public class LLRJoinMapper
        extends Mapper<Text, LongWritable, Text, Text> {

    private final Text outKey = new Text();
    private final Text outVal = new Text();

    @Override
    protected void map(Text key, LongWritable value, Context context)
            throws IOException, InterruptedException {

        // key format: lang|decade|...
        String[] parts = key.toString().split("\\|", 3);
        if (parts.length != 3)
            return;

        String lang = parts[0];
        String decade = parts[1];
        String rest = parts[2];

        // Reducer key: lang|decade
        outKey.set(lang + "|" + decade);

        // Decide unigram vs bigram
        if (rest.contains(" ")) {
            // Bigram
            // value format: B|w1 w2|count
            outVal.set("B|" + rest + "|" + value.get());
        } else {
            // Unigram
            // value format: U|word|count
            outVal.set("U|" + rest + "|" + value.get());
        }

        context.write(outKey, outVal);
    }
}
