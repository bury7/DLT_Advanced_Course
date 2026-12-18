# dlt Advanced Course

This is a repository for the homework I did on the dltHub **dlt Advanced** course. The homework was about performance: take a pipeline on a public API and make it as fast as possible, while keeping the results correct. My optimized pipeline ran about **4 times faster** than the naive version.

## Overview of the Course

The dlt Advanced course goes deeper into [dlt](https://dlthub.com), the open-source Python library for loading data. It looks at how a pipeline works inside, step by step (extract, normalize, load), and how to tune each step for speed and memory: chunking, parallelism, buffer control, file rotation and worker tuning. The homework puts all of them into one pipeline.

## The homework: speed up your pipeline

The task was to build a dlt pipeline on the public [Jaffle Shop API](https://jaffle-shop.scalevector.ai/docs), load the `/customers`, `/orders` and `/products` endpoints into DuckDB, and apply everything from the course about performance. Each endpoint returns paged responses, so the pipeline also has to handle pagination.

- **The naive version**

  I started with a baseline. It used a page size of 100, processed every row one by one, extracted the endpoints one after another, and kept the default buffer and worker settings. Almost all of its time went to the extract step, because the small pages turned into many sequential API calls.

- **[The optimized version](homework.py)**

  Then I applied the optimizations one group at a time:

  1. **Chunking.** The page size went from 100 to 5,000, and whole pages are yielded instead of single rows, so there are far fewer requests and far less overhead per row.
  2. **Parallelism.** Every resource has `parallelized=True`, so the three endpoints are extracted at the same time.
  3. **Worker tuning.** 6 extract workers, 4 normalize workers and 4 load workers, to use the available CPU.
  4. **Buffer control and file rotation.** Larger buffers (10,000 items when extracting, 20,000 when normalizing) and a file rotation limit of 20,000 items, so the writers flush less often and the files stay a manageable size.
  5. **One source.** The three resources are grouped in one `@dlt.source`, a cleaner structure for the pipeline.

- **The results**

  | Version | Total | Extract | Normalize | Load |
  |---|---|---|---|---|
  | Naive | 10:41.80 | 10:10.22 | 13.39 s | 18.16 s |
  | Optimized | 02:33.04 | 02:06.50 | 12.19 s | 14.33 s |

  The optimized pipeline finished about 4 times faster with the same data. The biggest gain came from parallel extraction and larger pages, which removed the overhead of many small API requests. Normalize and load were already fast, so tuning them changed little.

- **[Running it on GitHub Actions](.github/workflows/run_jaffle_shop_pipeline_optimized_workflow.yml)**

  The repository also has a GitHub Actions workflow that runs the optimized pipeline on demand. It installs the project with uv on Python 3.13, sets the worker and buffer settings as environment variables, and runs `homework.py`. A duplicate-run check skips the job if the same run is already in progress.

## How to run it

You need [uv](https://docs.astral.sh/uv/).

```bash
uv sync
uv run python homework.py
```

The pipeline loads into a local DuckDB file and prints the trace of the run, with the time of every step.

## Postscript

The full homework notebook, with both versions and their outputs, was submitted as a GitHub Gist for the course certificate. This repository keeps the final, optimized script.

## License

This repository is provided for educational and reference purposes under the MIT License.
