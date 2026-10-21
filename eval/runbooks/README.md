# Datasets, runbook and ground truth (M7): on-disk formats

These formats are the contract between M7 (writer) and M8/M9 (readers). Changing one breaks both.

## Building everything

```
python eval/datasets/fetch.py --out data/sift1m                  # SIFT1M -> base.fbin, query.fbin
python eval/runbooks/make_runbook.py --base data/sift1m/base.fbin --out data/sift1m
python eval/datasets/stats.py --runbook data/sift1m/runbook.jsonl
python eval/gt/compute.py --data data/sift1m --queries 1000  --out data/sift1m/gt-q1000
python eval/gt/compute.py --data data/sift1m --queries 10000 --out data/sift1m/gt-q10000
```

`data/` is not committed. The runbook is a pure function of `base.fbin` and `--seed`
(default 20231), so its sha256 identifies it: SIFT1M gives
`bddde56ba5bd372bf7deb4113588a24f70461f7765d319dc3954b4dea912db76`.

## Files in `data/sift1m/`

| File | Format |
|---|---|
| `base.fbin`, `query.fbin` | big-ann-benchmarks `.fbin`: `uint32 n, uint32 d`, then `n*d` little-endian float32. SIFT1M: 1,000,000 and 10,000 rows of dim 128, metric l2 |
| `base-clustered.fbin` | `base.fbin` with rows permuted so each of the 64 k-means clusters is contiguous. **Vector ids are row numbers in this file.** The system, the baselines and the ground truth all use it |
| `permutation.npy` | row `i` of `base-clustered.fbin` is row `permutation[i]` of `base.fbin` |
| `centroids.bin` | the 64 cluster centroids, in M2's format (`uint32 k, uint32 d`, then `k*d` float32). This is `VS_CENTROIDS_PATH` for centroid placement |
| `runbook.jsonl` | one step per line (below) |
| `gt-q<N>/step-NNNN.ibin` | exact top-10 for the first `N` queries at search step `NNNN`: `uint32 nq, uint32 k`, then `nq*k` int32 ids, nearest first; `-1` pads when fewer than `k` points are live |
| `gt-q<N>/step-NNNN.json` | `{"step", "live", "queries", "k"}`: the live-set size the ground truth was computed against |

## Runbook

```
{"step": 0, "op": "insert", "start": 0, "end": 4166}
{"step": 1, "op": "search"}
{"step": 128, "op": "delete", "start": 0, "end": 3014}
```

`insert` and `delete` cover ids `[start, end)`. `search` runs the fixed query set. It is the
NeurIPS'23 streaming final runbook adapted to 1M: 64 clusters and 5 rounds, where each round
inserts a share of every cluster one at a time and then deletes 50–90% of each cluster. That
makes 1,280 steps, 640 of them searches.

## Numbers (SIFT1M)

From `stats.py`: 999,847 inserts, 908,588 deletes, peak live set **334,250**, final live set
91,259. Deleted ids are never re-inserted, so hnswlib needs **999,847 slots** (peak live set
plus unreclaimed tombstones) summed over all shards. `VS_INDEX_MAX_ELEMENTS` = 1,500,000
covers it even if one shard held everything.

## Query set

The first `N` rows of `query.fbin`, fixed across all runs. Intermediate steps may use the
1,000-query subset (the runtime lever in PROJECT_PLAN §7.3); results record which one they used.
