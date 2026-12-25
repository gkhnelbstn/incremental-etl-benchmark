# Incremental ETL benchmark

<p>
<picture><source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/img/hero-tall-dark.svg"><source media="(max-width: 600px)" srcset="docs/img/hero-tall-light.svg"><source media="(prefers-color-scheme: dark)" srcset="docs/img/hero-wide-dark.svg"><img src="docs/img/hero-wide-light.svg" width="100%" alt="Four copies of the same table after five syncs. Full reload took 109 seconds and rowversion 25.6, both with no wrong rows. Windowed took 6.9 seconds and left 142,877 wrong rows. Watermark took 4.0 seconds and left 10,125."></picture>
</p>

Four ways to keep a PostgreSQL copy of a SQL Server table in sync, measured for speed, storage **and correctness**. It is a public version, on generated data, of a pattern I used at work to cut a nightly accounting load from about 42 hours to minutes.

## Results

5,000,000 rows, five rounds of ordinary changes, one sync per round. After the last round, each copy is compared with the source row by row.

| Strategy | One sync | Wrong rows | Use it when |
| --- | ---: | ---: | --- |
| Full reload | 109.0 s | **0** | the table is small, or time does not matter |
| Rowversion + delete pass | 25.6 s | **0** | the copy has to be exact |
| Windowed (last 30 days) | 6.9 s | 142,877 | older rows can never change |
| `modified_at` watermark | 4.0 s | 10,125 | every writer sets the date, and nothing is deleted |

The watermark misses two things: a script that updates rows without setting `modified_at` (5,088 stale rows), and rows deleted at the source (5,037 left over). No sync fails. You only find out if you compare.

## Run it

You need Docker and [uv](https://docs.astral.sh/uv/).

```sh
cp .env.example .env        # set both passwords
docker compose up -d --wait # SQL Server 2022 Developer + PostgreSQL 17
uv sync
set -a; . ./.env; set +a
uv run etl-bench run --rows 200000 --rounds 5
```

This takes under a minute. The full run (`--rows 5000000`) takes about 25 minutes on a laptop. Starting SQL Server accepts Microsoft's licence; the Developer edition is free for development and testing only.

## Read more

- [How each strategy works, and when it breaks](docs/details.md#the-four-strategies-and-when-each-one-breaks)
- [Storage](docs/details.md#storage) and [fairness notes](docs/details.md#fairness-notes)
- [`tests/test_bench.py`](tests/test_bench.py) runs the benchmark on 20,000 rows and checks these claims on every push

MIT licensed.
