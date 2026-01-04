package com.dsp.ass2.steps;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;

public class Step2 {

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
            // w1,w2,decade c12@c1
            String[] parts = value.toString().split("\t");
            if (parts.length != 2)
                return;

            String[] keyParts = parts[0].split(",");
            if (keyParts.length != 3)
                return;
            String w1 = keyParts[0];
            String w2 = keyParts[1];
            String decade = keyParts[2];

            String counts = parts[1]; // c12@c1

            // Marker to compute c(w2)
            context.write(new Text(w2 + "," + decade + ",0"), new Text(counts));

            // Carry bigram info
            context.write(new Text(w2 + "," + decade + ",1," + w1), new Text(counts));

        }
    }

    /*
     * =========================
     * ========= REDUCER =======
     * =========================
     */

    public static class ReducerClass
            extends Reducer<Text, Text, Text, Text> {

        private String currentW2 = null;
        private String currentDecade = null;
        private long cw2 = 0;

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            String[] parts = key.toString().split(",");

            String w2 = parts[0];
            String decade = parts[1];
            int type = Integer.parseInt(parts[2]);

            if (type == 0) {
                // Marker: w2,decade,0 -> compute c2 = sum(c12) over all w1
                long sumC2 = 0;
                for (Text v : values) {
                    String[] cnt = v.toString().split("@"); // c12@c1
                    sumC2 += Long.parseLong(cnt[0]); // add c12
                }
                currentW2 = w2;
                currentDecade = decade;
                cw2 = sumC2;
                return;
            }

            // Carry: w2,decade,1,w1
            if (!w2.equals(currentW2) || !decade.equals(currentDecade)) {
                return;
            }

            String w1 = parts[3];

            // Aggregate (defensive): sum c12 and sum c1 for this reduce key
            long sumC12 = 0;
            long sumC1 = 0;

            for (Text v : values) {
                String[] cnt = v.toString().split("@"); // c12@c1
                sumC12 += Long.parseLong(cnt[0]);
                sumC1 += Long.parseLong(cnt[1]);
            }

            context.write(
                    new Text(w1 + "," + w2 + "," + decade),
                    new Text(sumC12 + "@" + sumC1 + "@" + cw2));
        }
    }

    /*
     * =========================
     * ======== PARTITIONER ====
     * =========================
     */

    public static class PartitionerClass
            extends Partitioner<Text, Text> {

        @Override
        public int getPartition(Text key, Text value, int numPartitions) {
            String[] parts = key.toString().split(",");
            String decade = parts[1];
            return Math.abs(decade.hashCode()) % numPartitions;
        }
    }
}