# Parameter choice

Data: 9303 real GDELT GKG articles (2026-12-01, 00:00-02:00), 5851 unique titles.
Sample: 5000 unique titles, so exact matches don't hide the real near-duplicates.

Files:
- `minhash_vs_exact_all.csv` - all articles (most pairs are identical titles)
- `minhash_vs_exact_unique_titles.csv` - unique titles, 1-word shingles, 1..20 hash tables
- `charts/` - time, recall, estimate error and memory vs number of hash tables
- `parameter_experiments.csv` - shingle size 1/2/3 words x distance threshold 0.3/0.5/0.7

## What we saw

Exact Jaccard on 5000 titles = 12.5M pairs, about 25-29 s.
MinHash LSH = about 1 s or less. No false positives in almost all runs, because Spark
checks the real distance of every candidate pair.

Pairs found (exact):

| shingle | sim > 0.7 | sim > 0.5 | sim > 0.3 |
|---|---|---|---|
| 1 word  | 76 | 300 | 1729 |
| 2 words | 32 | 85  | 309  |
| 3 words | 25 | 55  | 174  |

We read 8 random pairs from each similarity range to see if they are really the same story:
- sim 0.3-0.5: about half are different stories with the same template
  ("X is Officially the #16 Stock Among Hedge Funds", law firm press releases).
- sim 0.5-0.7: almost all the same story
  ("Beach Boys co-founder Mike Love dead at 85" / "... dies at 85").
- sim > 0.7: same story, except series like "Replay (Pt. 1)" / "(Pt. 2)".

Titles are short (about 7 words after removing stop words), so 2 and 3 word shingles miss
many real duplicates: one changed word breaks two or three shingles.

## Chosen

- shingle size = 1 word
- distance threshold = 0.5 (similarity above 0.5)
- hash tables = 5 (recall 1.000 for this setting, 40 bytes per article)

## Memory

A signature is 8 bytes per hash table (40 bytes with 5 tables). A title's shingle set is
about 50 bytes, so for short titles the memory saving is small. The real gain of MinHash LSH
here is time: it avoids comparing all n*(n-1)/2 pairs (about 1 s instead of 29 s for
5000 titles, and the gap grows with n^2).

## Limits

Same story with different words is not found, for example
"Judge Halts Execution Of Nidal Hasan" / "US judge pauses execution of Nidal Hasan for killing 13 at Fort Hood"
(similarity 0.36). MinHash compares words, not meaning.
