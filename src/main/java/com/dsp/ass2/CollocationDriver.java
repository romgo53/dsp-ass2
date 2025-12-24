package com.dsp.ass2;

import com.dsp.ass2.bigram.BigramCountMapper;
import com.dsp.ass2.unigram.UnigramCountMapper;
import com.dsp.ass2.common.CountCombiner;
import com.dsp.ass2.common.CountReducer;
import com.dsp.ass2.llr.LLRJoinMapper;
import com.dsp.ass2.llr.LLRReducer;
import com.dsp.ass2.topk.TopKMapper;
import com.dsp.ass2.topk.TopKReducer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.*;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.net.URI;

public class CollocationDriver {

    public static void main(String[] args) throws Exception {

        if (args.length < 8) {
            System.err.println(
                    "Usage:\n" +
                            "CollocationDriver <bigramInput> <unigramInput> <out1> <out2> <out3> <out4> <lang> <stopwordsPath>");
            System.exit(1);
        }

        String bigramInput = args[0];
        String unigramInput = args[1];
        String outBigram = args[2];
        String outUnigram = args[3];
        String outLLR = args[4];
        String outTopK = args[5];
        String lang = args[6]; // eng / heb
        String stopwords = args[7]; // s3://.../stopwords_eng.txt

        Configuration conf = new Configuration();
        conf.set("lang", lang);

        /*
         * =======================
         * Job 1 – Bigram Count
         * =======================
         */
        Job job1 = Job.getInstance(conf, "Bigram Count");
        job1.setJarByClass(CollocationDriver.class);

        job1.addCacheFile(new URI(stopwords));

        job1.setMapperClass(BigramCountMapper.class);
        job1.setCombinerClass(CountCombiner.class);
        job1.setReducerClass(CountReducer.class);

        job1.setMapOutputKeyClass(Text.class);
        job1.setMapOutputValueClass(LongWritable.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(LongWritable.class);

        job1.setInputFormatClass(SequenceFileInputFormat.class);
        FileInputFormat.addInputPath(job1, new Path(bigramInput));
        FileOutputFormat.setOutputPath(job1, new Path(outBigram));

        if (!job1.waitForCompletion(true)) {
            System.exit(1);
        }

        /*
         * =======================
         * Job 2 – Unigram Count
         * =======================
         */
        Job job2 = Job.getInstance(conf, "Unigram Count");
        job2.setJarByClass(CollocationDriver.class);

        job2.addCacheFile(new URI(stopwords));

        job2.setMapperClass(UnigramCountMapper.class);
        job2.setCombinerClass(CountCombiner.class);
        job2.setReducerClass(CountReducer.class);

        job2.setMapOutputKeyClass(Text.class);
        job2.setMapOutputValueClass(LongWritable.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(LongWritable.class);

        job2.setInputFormatClass(SequenceFileInputFormat.class);
        FileInputFormat.addInputPath(job2, new Path(unigramInput));
        FileOutputFormat.setOutputPath(job2, new Path(outUnigram));

        if (!job2.waitForCompletion(true)) {
            System.exit(1);
        }

        /*
         * =======================
         * Job 3 – Join + LLR
         * =======================
         */
        Job job3 = Job.getInstance(conf, "LLR Join");
        job3.setJarByClass(CollocationDriver.class);

        MultipleInputs.addInputPath(
                job3,
                new Path(outBigram),
                TextInputFormat.class,
                LLRJoinMapper.class);

        MultipleInputs.addInputPath(
                job3,
                new Path(outUnigram),
                TextInputFormat.class,
                LLRJoinMapper.class);

        job3.setReducerClass(LLRReducer.class);

        job3.setMapOutputKeyClass(Text.class);
        job3.setMapOutputValueClass(Text.class);
        job3.setOutputKeyClass(Text.class);
        job3.setOutputValueClass(DoubleWritable.class);

        FileOutputFormat.setOutputPath(job3, new Path(outLLR));

        if (!job3.waitForCompletion(true)) {
            System.exit(1);
        }

        /*
         * =======================
         * Job 4 – Top 100
         * =======================
         */
        Job job4 = Job.getInstance(conf, "Top-100 Collocations");
        job4.setJarByClass(CollocationDriver.class);

        job4.setMapperClass(TopKMapper.class);
        job4.setReducerClass(TopKReducer.class);

        job4.setMapOutputKeyClass(Text.class);
        job4.setMapOutputValueClass(Text.class);
        job4.setOutputKeyClass(Text.class);
        job4.setOutputValueClass(DoubleWritable.class);

        FileInputFormat.addInputPath(job4, new Path(outLLR));
        FileOutputFormat.setOutputPath(job4, new Path(outTopK));

        System.exit(job4.waitForCompletion(true) ? 0 : 1);
    }
}
