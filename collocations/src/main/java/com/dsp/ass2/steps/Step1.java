package com.dsp.ass2.steps;

import java.io.BufferedReader;
import java.io.IOException;
import java.util.Arrays;

import java.io.InputStreamReader;
import java.util.HashSet;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;

public class Step1 {

    /*
     * =======================
     * ========== MAPPER ======
     * =======================
     */

    public static class MapperClass
            extends Mapper<LongWritable, Text, Text, Text> {

        private String[] HEB_STOPWORDS = {
                "״", "׳", "של", "רב", "פי", "עם", "עליו", "עליהם", "על", "עד", "מן", "מכל",
                "מי", "מהם", "מה", "מ", "למה", "לכל", "לי", "לו", "להיות", "לה", "לא",
                "כן", "כמה", "כלי", "כל", "כי", "יש", "ימים", "יותר", "יד", "י", "זה",
                "ז", "ועל", "ומי", "ולא", "וכן", "וכל", "והיא", "והוא", "ואם", "ו",
                "הרבה", "הנה", "היו", "היה", "היא", "הזה", "הוא", "דבר", "ד", "ג",
                "בני", "בכל", "בו", "בה", "בא", "את", "אשר", "אם", "אלה", "אל", "אך",
                "איש", "אין", "אחת", "אחר", "אחד", "אז", "אותו", "־", "^", "?", ";", "@",
                ":", "1", ".", "-", "*", "\"", "!", "שלשה", "בעל", "פני", ")", "גדול",
                "שם", "עלי", "עולם", "מקום", "לעולם", "לנו", "להם", "ישראל", "יודע",
                "זאת", "השמים", "הזאת", "הדברים", "הדבר", "הבית", "האמת", "דברי",
                "במקום", "בהם", "אמרו", "אינם", "אחרי", "אותם", "אדם", "(", "חלק",
                "שני", "שכל", "שאר", "ש", "ר", "פעמים", "נעשה", "ן", "ממנו", "מלא",
                "מזה", "ם", "לפי", "ל", "כמו", "כבר", "כ", "זו", "ומה", "ולכל",
                "ובין", "ואין", "הן", "היתה", "הא", "ה", "בל", "בין", "בזה", "ב",
                "אף", "אי", "אותה", "או", "אבל", "א"
        };
        String[] ENG_STOPWORDS = {
                "a", "about", "above", "across", "after", "afterwards", "again", "against", "all",
                "almost", "alone", "along", "already", "also", "although", "always", "am", "among",
                "amongst", "amoungst", "amount", "an", "and", "another", "any", "anyhow", "anyone",
                "anything", "anyway", "anywhere", "are", "around", "as", "at", "back", "be", "became",
                "because", "become", "becomes", "becoming", "been", "before", "beforehand", "behind",
                "being", "below", "beside", "besides", "between", "beyond", "bill", "both", "bottom",
                "but", "by", "call", "can", "cannot", "cant", "co", "computer", "con", "could",
                "couldnt", "cry", "de", "describe", "detail", "do", "done", "down", "due", "during",
                "each", "eg", "eight", "either", "eleven", "else", "elsewhere", "empty", "enough",
                "etc", "even", "ever", "every", "everyone", "everything", "everywhere", "except",
                "few", "fifteen", "fify", "fill", "find", "fire", "first", "five", "for", "former",
                "formerly", "forty", "found", "four", "from", "front", "full", "further", "get",
                "give", "go", "had", "has", "hasnt", "have", "he", "hence", "her", "here", "hereafter",
                "hereby", "herein", "hereupon", "hers", "herself", "him", "himself", "his", "how",
                "however", "hundred", "i", "ie", "if", "in", "inc", "indeed", "interest", "into", "is",
                "it", "its", "itself", "keep", "last", "latter", "latterly", "least", "less", "ltd",
                "made", "many", "may", "me", "meanwhile", "might", "mill", "mine", "more", "moreover",
                "most", "mostly", "move", "much", "must", "my", "myself", "name", "namely", "neither",
                "never", "nevertheless", "next", "nine", "no", "nobody", "none", "noone", "nor", "not",
                "nothing", "now", "nowhere", "of", "off", "often", "on", "once", "one", "only", "onto",
                "or", "other", "others", "otherwise", "our", "ours", "ourselves", "out", "over", "own",
                "part", "per", "perhaps", "please", "put", "rather", "re", "same", "see", "seem",
                "seemed", "seeming", "seems", "serious", "several", "she", "should", "show", "side",
                "since", "sincere", "six", "sixty", "so", "some", "somehow", "someone", "something",
                "sometime", "sometimes", "somewhere", "still", "such", "system", "take", "ten",
                "than", "that", "the", "their", "them", "themselves", "then", "thence", "there",
                "thereafter", "thereby", "therefore", "therein", "thereupon", "these", "they",
                "thick", "thin", "third", "this", "those", "though", "three", "through", "throughout",
                "thru", "thus", "to", "together", "too", "top", "toward", "towards", "twelve",
                "twenty", "two", "un", "under", "until", "up", "upon", "us", "very", "via", "was", "we",
                "well", "were", "what", "whatever", "when", "whence", "whenever", "where",
                "whereafter", "whereas", "whereby", "wherein", "whereupon", "wherever", "whether",
                "which", "while", "whither", "who", "whoever", "whole", "whom", "whose", "why", "will",
                "with", "within", "without", "would", "yet", "you", "your", "yours", "yourself",
                "yourselves", "!", "\"", "#", "$", "%", "&", "'", "(", ")", "*", "+", ",", "-", ".", "/"
        };

        private HashSet<String> banned = new HashSet<>();

        @Override
        protected void setup(Context context)
                throws IOException, InterruptedException {

            String lang = context.getConfiguration().get("lang");
            if ("heb".equalsIgnoreCase(lang)) {
                banned = new HashSet<String>(Arrays.asList(HEB_STOPWORDS));
            } else if ("eng".equalsIgnoreCase(lang)) {
                banned = new HashSet<String>(Arrays.asList(ENG_STOPWORDS));
            } else {
                // error
                throw new IOException("Unsupported language: " + lang);
            }

        }

        private boolean hasAtLeastTwoLetters(String w) {
            int letters = 0;
            for (char c : w.toCharArray()) {
                if (Character.isLetter(c)) {
                    letters++;
                    if (letters >= 2)
                        return true;
                }
            }
            return false;
        }

        @Override
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String[] parts = value.toString().split("\t");
            // Parsing Fix: Accept lines with at least 3 columns (ignore vol count)
            if (parts.length < 3)
                return;

            String[] words = parts[0].split(" ");
            if (words.length != 2)
                return;

            String w1 = words[0].toLowerCase();
            String w2 = words[1].toLowerCase();

            // // Symbol Filtering Fix:
            // // Allow only valid English (a-z) or Hebrew (\u0590-\u05FF) letters.
            // // This rejects punctuation, numbers, and garbage.
            // if (!w1.matches("^[a-zA-Z\u0590-\u05FF,'\\-]+$") ||
            // !w2.matches("^[a-zA-Z\u0590-\u05FF,'\\-]+$")) {
            // return;
            // }

            if (banned.contains(w1) || banned.contains(w2))
                return;

            int year;
            try {
                year = Integer.parseInt(parts[1]);
            } catch (Exception e) {
                return;
            }

            int decade = year - (year % 10);
            String decadeStr = String.valueOf(decade);

            long count;
            try {
                count = Long.parseLong(parts[2]);
            } catch (Exception e) {
                return;
            }

            // Emit unigram marker
            context.write(new Text(w1 + "," + decadeStr + ",0"), new Text(String.valueOf(count)));

            // Emit bigram
            context.write(new Text(w1 + "," + decadeStr + ",1," + w2), new Text(String.valueOf(count)));

            // Increment N counter
            context.getCounter("NCounter", "N_" + decadeStr)
                    .increment(count);
        }
    }

    /*
     * =========================
     * ======== COMBINER =======
     * =========================
     */

    public static class Combiner
            extends Reducer<Text, Text, Text, Text> {

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            // Long Fix: Use long accumulator to prevent overflow
            long sum = 0;
            for (Text v : values) {
                sum += Long.parseLong(v.toString());
            }
            context.write(key, new Text(String.valueOf(sum)));
        }
    }

    /*
     * =========================
     * ========= REDUCER =======
     * =========================
     */

    public static class ReducerClass
            extends Reducer<Text, Text, Text, Text> {

        private String currentW1 = null;
        private String currentDecade = null;
        private long cw1 = 0;

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            String[] parts = key.toString().split(",");

            String w1 = parts[0];
            String decade = parts[1];
            int type = Integer.parseInt(parts[2]);

            long sum = 0;
            for (Text v : values) {
                sum += Long.parseLong(v.toString());
            }

            if (type == 0) {
                // Unigram: w1,decade,0 -> c1
                currentW1 = w1;
                currentDecade = decade;
                cw1 = sum;
                return;
            }

            // Bigram: w1,decade,1,w2 -> c12
            if (!w1.equals(currentW1) || !decade.equals(currentDecade)) {
                return;
            }

            String w2 = parts[3];

            context.write(
                    new Text(w1 + "," + w2 + "," + decade),
                    new Text(sum + "@" + cw1));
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