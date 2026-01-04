# Statistics Reports - Assignment 2

## Dataset

- Google Books 2-grams
- Language: English
- Time span: all decades

### Run A - W/o Combiner

| Metric               | Value             |
| -------------------- | ----------------- |
| Map input records    | 317362178         |
| Map output records   | 317362178         |
| Map output bytes     | 12501224104 bytes |
| Reduce input records | 317362178         |
| Reduce shuffle bytes | 8181400315 bytes  |

### Run B - With Combiner

| Metric               | Value             |
| -------------------- | ----------------- |
| Map input records    | 317362178         |
| Map output records   | 317362178         |
| Map output bytes     | 12501224104 bytes |
| Reduce input records | 317362178         |
| Reduce shuffle bytes | 8177600030 bytes  |

## Dataset

- Google Books 2-grams
- Language: Hebrew
- Time span: all decades

### Run A - W/o Combiner

| Metric               | Value            |
| -------------------- | ---------------- |
| Map input records    | 252069581        |
| Map output records   | 237306910        |
| Map output bytes     | 5729527054 bytes |
| Reduce input records | 237306910        |
| Reduce shuffle bytes | 1085178496 bytes |

### Run B - With Combiner

| Metric               | Value            |
| -------------------- | ---------------- |
| Map input records    | 252069581        |
| Map output records   | 237306910        |
| Map output bytes     | 5729527054 bytes |
| Reduce input records | 38214136         |
| Reduce shuffle bytes | 388853861 bytes  |
