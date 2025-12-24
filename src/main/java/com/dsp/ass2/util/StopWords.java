package com.dsp.ass2.util;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * StopWords loader for Hadoop (EMR compatible).
 *
 * Expected usage:
 * - Add stopwords files using job.addCacheFile(...)
 * - One file per language
 */
public class StopWords {

    private final Set<String> stopWords = new HashSet<>();

    /**
     * Load stopwords from DistributedCache.
     *
     * @param conf Hadoop configuration
     * @param lang "eng" or "heb"
     */
    public void load(Configuration conf, String lang) throws IOException {
        Path[] cachedFiles = org.apache.hadoop.mapreduce.filecache.DistributedCache.getLocalCacheFiles(conf);
        if (cachedFiles == null)
            return;

        for (Path p : cachedFiles) {
            File f = new File(p.toString());
            if (f.getName().toLowerCase(Locale.ROOT).contains(lang)) {
                loadFile(f);
            }
        }
    }

    private void loadFile(File file) throws IOException {
        try (BufferedReader br = new BufferedReader(new FileReader(file))) {
            String line;
            while ((line = br.readLine()) != null) {
                String w = normalize(line);
                if (!w.isEmpty()) {
                    stopWords.add(w);
                }
            }
        }
    }

    public boolean isStopWord(String word) {
        if (word == null)
            return true;
        return stopWords.contains(normalize(word));
    }

    private String normalize(String w) {
        return w.trim().toLowerCase(Locale.ROOT);
    }

    public int size() {
        return stopWords.size();
    }
}
