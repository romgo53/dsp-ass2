package com.dsp.ass2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import com.dsp.ass2.steps.Step1;
import com.dsp.ass2.steps.Step2;
import com.dsp.ass2.steps.Step3;
import com.dsp.ass2.steps.Step4;

import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;

public class CollocationDriver {

    public static void main(String[] args) throws Exception {

        /*
         * Args:
         * 0 - input path (Google 2-grams)
         * 1 - base output path
         * 2 - language (eng / heb)
         *
         * Example:
         * s3a://datasets.elasticmapreduce/ngrams/.../2gram/data
         * s3a://my-bucket/output
         * eng
         */

        if (args.length < 3) {
            System.err.println(
                    "Usage: CollocationDriver <input> <output> <lang> [text] - optional text input format");
            System.exit(1);
        }

        String inputPath = args[0];
        String outputBase = args[1];
        String lang = args[2];

        /*
         * ======================
         * ===== STEP 1 ========
         * ======================
         */

        Configuration conf1 = new Configuration();
        conf1.set("lang", lang);

        Job job1 = Job.getInstance(conf1, "Step1 - Count Bigrams");
        job1.setJarByClass(CollocationDriver.class);

        job1.setMapperClass(Step1.MapperClass.class);
        job1.setCombinerClass(Step1.Combiner.class);
        job1.setReducerClass(Step1.ReducerClass.class);
        job1.setPartitionerClass(Step1.PartitionerClass.class);

        job1.setMapOutputKeyClass(Text.class);
        job1.setMapOutputValueClass(Text.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(Text.class);

        // job1.setInputFormatClass(SequenceFileInputFormat.class);
        if (args.length > 3 && args[3].equals("text")) {
            job1.setInputFormatClass(TextInputFormat.class);
        } else {
            job1.setInputFormatClass(SequenceFileInputFormat.class);
        }

        FileInputFormat.addInputPath(job1, new Path(inputPath));
        FileOutputFormat.setOutputPath(job1, new Path(outputBase + "/step1"));

        if (!job1.waitForCompletion(true)) {
            System.err.println("Step1 failed");
            System.exit(1);
        }

        /*
         * ======================
         * ===== STEP 2 ========
         * ======================
         */

        Configuration conf2 = new Configuration();
        Job job2 = Job.getInstance(conf2, "Step2 - Join c(w2)");
        job2.setJarByClass(CollocationDriver.class);

        job2.setMapperClass(Step2.MapperClass.class);
        job2.setReducerClass(Step2.ReducerClass.class);
        job2.setPartitionerClass(Step2.PartitionerClass.class);

        job2.setMapOutputKeyClass(Text.class);
        job2.setMapOutputValueClass(Text.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job2, new Path(outputBase + "/step1"));
        FileOutputFormat.setOutputPath(job2, new Path(outputBase + "/step2"));

        if (!job2.waitForCompletion(true)) {
            System.err.println("Step2 failed");
            System.exit(1);
        }

        /*
         * ======================
         * ===== STEP 3 ========
         * ======================
         */

        Configuration conf3 = new Configuration();

        // ---------------------------------------------------------
        // CRITICAL FIX: Pass N counts from Step 1 to Step 3
        // ---------------------------------------------------------
        org.apache.hadoop.mapreduce.Counters counters = job1.getCounters();
        org.apache.hadoop.mapreduce.CounterGroup group = counters.getGroup("NCounter");

        if (group != null) {
            for (org.apache.hadoop.mapreduce.Counter counter : group) {
                // This passes "N_1990", "N_2000" etc. into the Step 3 config
                conf3.set(counter.getName(), String.valueOf(counter.getValue()));
                // Debug print to ensure it's working
                System.out.println("Passing to Step 3: " + counter.getName() + " = " + counter.getValue());
            }
        }
        // ---------------------------------------------------------

        Job job3 = Job.getInstance(conf3, "Step3 - Compute LLR");
        job3.setJarByClass(CollocationDriver.class);

        job3.setMapperClass(Step3.MapperClass.class);
        job3.setReducerClass(Step3.ReducerClass.class);

        job3.setMapOutputKeyClass(Text.class);
        job3.setMapOutputValueClass(Text.class);
        job3.setOutputKeyClass(Text.class);
        job3.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job3, new Path(outputBase + "/step2"));
        FileOutputFormat.setOutputPath(job3, new Path(outputBase + "/step3"));

        if (!job3.waitForCompletion(true)) {
            System.err.println("Step3 failed");
            System.exit(1);
        }

        /*
         * ======================
         * ===== STEP 4 ========
         * ======================
         */

        Configuration conf4 = new Configuration();
        Job job4 = Job.getInstance(conf4, "Step4 - Top 100 Per Decade");
        job4.setJarByClass(CollocationDriver.class);

        job4.setMapperClass(Step4.MapperClass.class);
        job4.setReducerClass(Step4.ReducerClass.class);
        job4.setPartitionerClass(Step4.PartitionerClass.class);

        job4.setMapOutputKeyClass(Text.class);
        job4.setMapOutputValueClass(Text.class);
        job4.setOutputKeyClass(Text.class);
        job4.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job4, new Path(outputBase + "/step3"));
        FileOutputFormat.setOutputPath(job4, new Path(outputBase + "/final"));

        if (!job4.waitForCompletion(true)) {
            System.err.println("Step4 failed");
            System.exit(1);
        }

        System.out.println("✅ Pipeline completed successfully");
    }
}
