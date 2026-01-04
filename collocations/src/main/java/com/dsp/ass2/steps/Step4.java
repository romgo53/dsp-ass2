package com.dsp.ass2.steps;

import java.io.IOException;
import java.util.PriorityQueue;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;

public class Step4 {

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
            // decade LLR@w1@w2
            String[] parts = value.toString().split("\t");
            if (parts.length != 2)
                return;

            context.write(
                    new Text(parts[0]), // decade
                    new Text(parts[1]) // LLR@w1@w2
            );
        }
    }

    /*
     * =========================
     * ========= REDUCER =======
     * =========================
     */

    public static class ReducerClass
            extends Reducer<Text, Text, Text, Text> {

        private static final int TOP_K = 100;

        private static class Entry implements Comparable<Entry> {
            double llr;
            String w1;
            String w2;

            Entry(double llr, String w1, String w2) {
                this.llr = llr;
                this.w1 = w1;
                this.w2 = w2;
            }

            @Override
            public int compareTo(Entry other) {
                return Double.compare(this.llr, other.llr); // min-heap
            }
        }

        @Override
        protected void reduce(Text decade, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            PriorityQueue<Entry> heap = new PriorityQueue<>(TOP_K);

            for (Text v : values) {
                // v = LLR@w1@w2
                String[] parts = v.toString().split("@");
                if (parts.length != 3)
                    continue;

                double llr = Double.parseDouble(parts[0]);
                String w1 = parts[1];
                String w2 = parts[2];

                heap.offer(new Entry(llr, w1, w2));

                if (heap.size() > TOP_K) {
                    heap.poll(); // remove smallest
                }
            }

            // Output in descending order
            PriorityQueue<Entry> reverse = new PriorityQueue<>((a, b) -> Double.compare(b.llr, a.llr));
            reverse.addAll(heap);

            while (!reverse.isEmpty()) {
                Entry e = reverse.poll();
                context.write(
                        decade,
                        new Text(e.w1 + " " + e.w2 + "\t" + e.llr));
            }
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
            return Math.abs(key.hashCode()) % numPartitions;
        }
    }
}
