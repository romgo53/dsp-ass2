package com.dsp.ass2.bigram;

import com.dsp.ass2.ngrams.NgramParser;
import com.dsp.ass2.util.StopWords;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Mapper for counting bigrams per decade.
 *
 * Input:
 * key = bigram (Text) e.g. "new york"
 * value = "YEAR\tMATCH_COUNT\tVOLUME_COUNT"
 *
 * Output:
 * key = lang|decade|w1 w2
 * value = MATCH_COUNT
 */
public class BigramCountMapper
        extends Mapper<LongWritable, Text, Text, Text> {

    private final Text outKey = new Text();
    private final Text outVal = new Text();

    private StopWords stopWords;
    private String lang;

    @Override
    protected void setup(Context context) throws IOException {
        lang = context.getConfiguration().get("lang");
        stopWords = new StopWords();
        stopWords.load(context.getConfiguration(), lang);
    }

    @Override
    protected void map(
            LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        // key format: "w1 w2\tYEAR"
        String[] line = value.toString().split("\t");
        if (line[0].split(" ").length != 2)
            return;

        String bigram = line[0];

        int year;
        try {
            year = Integer.parseInt(line[1]);
        } catch (NumberFormatException e) {
            return;
        }

        int decade = NgramParser.decadeOf(year);
        if (decade < 0)
            return;

        String[] words = NgramParser.splitBigramKey(bigram);
        if (words == null)
            return;

        String w1 = words[0];
        String w2 = words[1];

        if (stopWords.isStopWord(w1) || stopWords.isStopWord(w2))
            return;

        outKey.set(lang + "|" + decade + "|" + w1 + " " + w2);
        outVal.set(key.toString()); // count מגיע מה-LongWritable

        context.write(outKey, outVal);
    }

}
