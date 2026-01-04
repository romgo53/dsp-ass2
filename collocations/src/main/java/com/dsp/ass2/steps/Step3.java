package com.dsp.ass2.steps;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

public class Step3 {

    /*
     * =======================
     * ========== MAPPER ======
     * =======================
     */

    public static class MapperClass
            extends Mapper<LongWritable, Text, Text, Text> {

        @Override
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            // Input:
            // w1,w2,decade c12@c1@c2
            String[] parts = value.toString().split("\t");
            if (parts.length != 2)
                return;

            String[] keyParts = parts[0].split(",");
            if (keyParts.length != 3)
                return;

            String w1 = keyParts[0];
            String w2 = keyParts[1];
            String decade = keyParts[2];

            String[] counts = parts[1].split("@");
            if (counts.length != 3)
                return;

            double c12 = Double.parseDouble(counts[0]);
            double c1 = Double.parseDouble(counts[1]);
            double c2 = Double.parseDouble(counts[2]);

            // Get N for this decade from counters
            // Get N for this decade from Configuration (passed from Driver)
            String nString = context.getConfiguration().get("N_" + decade);

            if (nString == null) {
                // Should not happen if Step 1 worked, but good for safety
                System.err.println("Missing N for decade: " + decade);
                return;
            }

            long N = Long.parseLong(nString);

            if (N == 0)
                return;

            if (c12 > c1 || c12 > c2)
                return;
            if (c1 > N || c2 > N)
                return;

            double k12 = c1 - c12;
            double k21 = c2 - c12;
            double k22 = N - c1 - c2 + c12;

            if (k12 < 0 || k21 < 0 || k22 < 0)
                return;

            double llr = computeLLR(c12, c1, c2, N);

            context.write(
                    new Text(decade),
                    new Text(llr + "@" + w1 + "@" + w2));
        }

        /*
         * ======================
         * ===== LLR MATH =======
         * ======================
         */

        private double computeLLR(double c12, double c1, double c2, double N) {

            double k11 = c12;
            double k12 = c1 - c12;
            double k21 = c2 - c12;
            double k22 = N - c1 - c2 + c12;

            return 2.0 * (term(k11, (double) c1 * c2 / N) +
                    term(k12, (double) c1 * (N - c2) / N) +
                    term(k21, (double) (N - c1) * c2 / N) +
                    term(k22, (double) (N - c1) * (N - c2) / N));
        }

        private double term(double k, double e) {
            if (k == 0 || e == 0)
                return 0.0;
            return k * Math.log(k / e);
        }
    }

    /*
     * =======================
     * ========= REDUCER ======
     * =======================
     */

    public static class ReducerClass
            extends Reducer<Text, Text, Text, Text> {

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            // Identity reducer (pass-through)
            for (Text v : values) {
                context.write(key, v);
            }
        }
    }
}
