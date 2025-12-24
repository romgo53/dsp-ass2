package com.dsp.ass2.unigram;

import com.dsp.ass2.ngrams.NgramParser;
import com.dsp.ass2.util.StopWords;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Mapper for counting unigrams per decade.
 *
 * Input:
 * key = unigram (Text)
 * value = "YEAR\tMATCH_COUNT\tVOLUME_COUNT"
 *
 * Output:
 * key = lang|decade|word
 * value = MATCH_COUNT
 */
public class UnigramCountMapper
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
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        // key format: "word\tYEAR"
        String[] keyParts = value.toString().split("\t");
        if (keyParts.length != 2)
            return;

        String word = NgramParser.normalizeToken(keyParts[0]);

        int year;
        try {
            year = Integer.parseInt(keyParts[1]);
        } catch (NumberFormatException e) {
            return;
        }

        int decade = NgramParser.decadeOf(year);
        if (decade < 0)
            return;

        if (stopWords.isStopWord(word))
            return;

        outKey.set(lang + "|" + decade + "|" + word);
        outVal.set(key.toString()); // count מגיע מה-LongWritable

        context.write(outKey, outVal);
    }

}
