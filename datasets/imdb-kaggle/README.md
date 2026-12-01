# IMDb (Kaggle)

The IMDb dataset used in the original DataFarm paper:

> F. Ventura, Z. Kaoudi, J.-A. Quiané-Ruiz, V. Markl. *Expand your Training Limits! Generating Training Data for
> ML-based Data Management.* SIGMOD 2021.

```bash
python RunGenerator.py --dataset imdb-kaggle --platform flink --plans 10 --jobs-per-plan 2
```

It has five tables of the IMDb dump: `name_basics`, `title_basics`, `title_akas`, `title_principals` and
`title_ratings`, joined on `titleId` and `nconst` (see `schema.sql`). The data is not included.

- **Data:** the files `name.basics.csv`, `title.basics.csv`, `title.akas.csv`, `title.principals.csv` and
  `title.ratings.csv`, preprocessed from the IMDb dump into `;`-separated files without quotes and without a header
  line (see `format` and `files` in `dataset.json`).
- **Statistics:** the filters, their selectivities, the group-by fields and their distinct counts in `dataset.json` are
  those of the original DataFarm, measured on the paper's data. To measure them on your copy instead:

  ```bash
  python -m datafarm.dataset_setup.add_dataset datasets/imdb-kaggle --data /path/to/imdb
  ```

- **Input workload:** there are no seed queries. As in the paper, the jobs are generated from the TPC-H input workload
  ([`input-workloads/tpch/`](../../input-workloads/tpch/)), set in `DEFAULT_WORKLOADS` of `CONFIG.py`. Pass
  `--workload` to use another one.
