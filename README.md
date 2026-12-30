### TL;DR

- A typed Parquet export needs an explicit field contract before text from a page becomes a table.
- This project preserves decimal amounts, known nulls, UTC instants, and source evidence while separating invalid records from accepted rows.
- The writer reads its Parquet file back and checks both the Arrow schema and every accepted value.
- The original demo exports three rows, rejects five candidates, and withholds one uncertain page observation.
- Nstdata Crawl supplies optional HTML acquisition; the adapter, Parquet conversion, and review policy are implemented locally.

## A readable number still needs a storage type

A web record is ready for typed storage only when its values have unambiguous meanings. The string `0.10`, a missing date element, and a date element explicitly marked null represent different decisions. Converting everything to strings postpones those decisions; guessing types can hide them.

This repository uses a small instrument catalog to make the boundaries visible. The pipeline is `accepted HTML → explicit adapter → typed rows → Parquet → round-trip check`. Every candidate has a source URL, observation time, HTML digest, and source row number. Rejected candidates remain available for inspection.

The [Arrow Parquet guide](https://arrow.apache.org/docs/python/parquet/parquet.html) describes writing and reading Arrow tables. This example builds a fixed table directly instead of inferring a schema from a dataframe. The resulting binary dataset can support later analysis, while the companion JSON files explain what entered it.

## Install the writer and run the original example

The package uses Python 3.12 and pins `pyarrow==27.0.0`, `nstdata-ai-crawl==1.0.1`, and its HTML parsing dependencies. Run the commands from the repository root:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
python dataset.py demo --out runs/demo
```

Use a fresh output directory. Existing directories are refused so a review cannot overwrite an earlier result. The local tests include actual SDK requests to a loopback HTTP server with a fictional key. No cloud account is contacted by the demo or those contract tests.

Live collection additionally requires your own valid API key, service access, network access, and permission to collect the selected public page. Authenticated collection was not executed for this package. The fixture catalog, prices, identifiers, and timestamps were authored for this example and do not describe real offers.

## Define the columns before converting records

The fixed schema expresses storage decisions that the HTML alone cannot provide. Its main business fields are:

| Field | Arrow type | Local rule |
|---|---|---|
| `item_id` | String, required | A unique `ITEM-` identifier with three digits |
| `name` | String, required | Nonempty text within the local length limit |
| `unit_price` | Decimal with precision 12 and scale 2 | Nonnegative USD amount with at most two fractional digits |
| `currency` | String, required | Explicitly `USD` |
| `stock_count` | Signed 32-bit integer, required | Integer text from zero through one million |
| `available_at` | Nullable microsecond timestamp in UTC | Explicit null or a timezone-aware timestamp |

The [decimal type definition](https://arrow.apache.org/docs/python/generated/pyarrow.decimal128.html) distinguishes precision from scale. The adapter accepts `12.3` and stores `12.30`, but rejects `12.345`. It never rounds an extra fractional digit silently. Binary floating-point inputs, exponent notation, negative amounts, and values beyond the contract are also rejected.

An available date must contain an explicit timezone and no more than microsecond precision. The parser normalizes an offset timestamp to the same instant in UTC. A date without a timezone remains a review item. Arrow's [timestamp type](https://arrow.apache.org/docs/python/generated/pyarrow.timestamp.html) records the unit and timezone used by the table.

## Parse an explicit layout and preserve uncertainty

The HTML adapter reads `article.record` elements containing six named `data-field` values. The [original fixture](fixtures/catalog.html) demonstrates that layout. Duplicate fields, extra fields, and missing fields produce review evidence rather than a guessed repair.

An empty `available_at` element with `data-null="true"` means known null. Removing that element means the producer did not supply a required field, even though the column permits null. A nonempty element carrying the null marker is inconsistent and is rejected. This distinction keeps an unexpected layout change from silently erasing dates.

Each page must have a completed task, a successful result, a known successful HTTP status, and an explicitly false truncation flag before its HTML is parsed. An unknown truncation state withholds the page. The loader accepts one to ten page observations, limits each input file to 2 MiB, and permits at most 100 candidate records per page.

The duplicate-ID rule applies across the collected candidates. Every occurrence of a conflicting ID is rejected. The tool does not choose a winner from page order, capture time, or a plausible-looking price.

## Write accepted rows and verify the binary file

The writer saves only accepted rows into `records.parquet` using the fixed schema. Source URL, observation time, HTML digest, and row number travel in the same table. The writer uses Parquet version 2.6, retains the Arrow schema metadata, and uses deliberately small row groups for the demonstration.

After writing, the code reads the file through the installed Parquet library. Verification compares field types, nullability, schema metadata, and the complete typed row list. A matching row count alone would miss a changed decimal, an altered timestamp, or an incorrectly typed column.

The local `verify` command checks an existing file's schema and required-column nulls. During a build, the stronger comparison also checks values against the accepted input rows. The standalone command has no original input list and therefore cannot establish value equality with an earlier capture.

```bash
python dataset.py verify --file runs/demo/records.parquet
```

The checks establish behavior for the pinned writer and reader. Other consumers should be tested separately, particularly when their treatment of Arrow metadata or timestamp types differs. No cross-engine compatibility or performance benchmark is implied.

## Read the report together with the dataset

The demo report records eight candidates: three accepted, five rejected, and one additional page withheld before candidate extraction. The three accepted rows produce two row groups. The Parquet schema and values both pass the build's round-trip comparison.

Inspect the [committed report](examples/demo/report.md), [accepted preview](examples/demo/accepted-preview.json), [rejected candidates](examples/demo/rejected.json), and [binary dataset](examples/demo/records.parquet). The schema manifest records column types and writer settings. The accepted preview is a convenience representation with decimal strings and ISO timestamps; Parquet retains the typed values.

The following build command intentionally exits **2** because the fixture includes review cases. It still writes the accepted dataset and its reports. Exit 0 means a completed build has no rejected or withheld inputs; exit 1 means the operation failed. Demo mode exits 0 after reproducing its intentional review scenario.

```bash
python dataset.py build --manifest fixtures/manifest.json --out runs/review
```

An export with accepted rows can still describe an incomplete source batch. Check `complete_input`, `all_rows_accepted`, and the withheld-page list before treating the file as a complete inventory.

## Collect HTML through the same input boundary

The optional collector uses the [Nstdata Python SDK](https://docs.nstdata.io/docs/sdks/python/overview?utm_source=github-post&utm_content=web-data-to-parquet) to retrieve one HTML observation. It requests the full returned HTML so the local adapter can inspect its explicit fields. Acquisition and storage remain separate stages, which also allows a carefully prepared local observation manifest.

The repository reads `NSTDATA_API_KEY` from the process environment and passes it to the client. `.env.example` is a template; the Python script does not automatically load an `.env` file. Content reference getters run while the client is open. The collector records uncertain outcomes and does not automatically resubmit an unsuccessful or ambiguous task.

**Credential gap:** the next command requires your own valid key and has not been run against the live service. Replace the fictional URL with an authorized public page using the demonstrated record layout, or adapt and test the parser first.

```bash
python collect.py --url https://catalog.example.test/instruments --out captures/catalog
python dataset.py build --manifest captures/catalog/manifest.json --out runs/catalog
```

Keep real captures and operational datasets private according to your retention rules. A schema match does not authorize collection, establish source accuracy, or make business-sensitive records suitable for a public repository. Publish original fixtures with a clear provenance note when sharing the implementation.

## FAQ

**Q: Does Nstdata export this Parquet schema directly?**

No. Nstdata supplies the HTML observation. The repository defines the layout adapter, field contract, typed table, Parquet writer, and verification rules.

**Q: Why reject an amount with three decimal places?**

The local contract allows two fractional digits. Rejecting an incompatible value preserves the issue for review instead of silently changing its meaning through rounding.

**Q: Is a missing nullable field equivalent to null?**

No. A known null needs the explicit marker in the demonstrated HTML layout. A missing element indicates an incomplete record or a changed adapter contract.

**Q: Can the example run without an API key?**

Yes. Original HTML, the manifest, Parquet conversion, round-trip checks, and SDK loopback tests run without a real service credential. Only optional live acquisition requires one.

**Q: Does a successful round trip prove every source page was collected?**

No. A round trip checks the accepted typed rows. The report separately preserves withheld observations and rejected candidates, which may make the source batch incomplete.

**Q: Can an arbitrary catalog page use this adapter unchanged?**

Only a page matching the explicit record layout can use this adapter unchanged. Update the selectors, field rules, original tests, and schema together when adapting another source.
