## Part 1

1. Why does reducer output Text not DecadeTokenKey?
   - Because default text output formats are easier to read and debug.
     Also it avoids needing a custom OutputFormat.

### BigramCountsPerDecade:

❓ Why filter stop words in the mapper?

✅ To reduce intermediate data and network traffic.

❓ Why not compute LLR here?

✅ Requires unigram counts (c1, c2, N) from Job 1.

❓ Why ordered bigrams?

✅ Google N-grams are ordered; LLR is defined over ordered pairs.

❓ Why no TOTAL here?

✅ TOTAL is only needed for unigrams to compute N.
