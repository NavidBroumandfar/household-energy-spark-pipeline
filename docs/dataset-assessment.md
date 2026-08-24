# Dataset assessment

Decision status: **implemented source contract**.

Research was verified against authoritative dataset pages on 2026-08-24. The selected snapshot was downloaded from UCI and its source contract was verified locally.

| Candidate | Requirement fit | Access and licence | Batch/ML use case | Cost and risk |
|---|---|---|---|---|
| **UCI Individual Household Electric Power Consumption** | 2,075,259 one-minute observations; every row has Date and Time; 9 variables; about 1.25% of measurement rows contain missing values | 19.7 MB download / 126.8 MB text file; CC BY 4.0; DOI `10.24432/C58K54` | Clean, aggregate, and create hourly/daily features for quarterly energy-demand forecasting | Lowest operational and licensing risk; older single-household data limits generalization |
| **UCI MetroPT-3** | 1,516,948 timestamped sensor observations; 15 signals; no missing values | 208.3 MB CSV; CC BY 4.0; DOI `10.24432/C5VW3R` | Aggregate sensor behaviour and prepare features for compressor anomaly detection or predictive maintenance | Strong industrial story, but failure windows and domain interpretation add complexity |
| **NYC Yellow Taxi Trip Data (fixed 2023 snapshot)** | About 38.3 million trips with pickup/drop-off timestamps and 19 columns | Official NYC Open Data CSV/API and TLC monthly Parquet; dataset-specific licence is unspecified and city terms apply | Aggregate hourly/zone demand, duration, distance, and fare features for quarterly prediction | Stronger scale signal, but much larger data, changing schemas, privacy treatments, and less-clear reuse terms increase Phase 2 risk |

## Recommendation

Select **UCI Individual Household Electric Power Consumption**.

It passes the numerical and timestamp requirements with the smallest download and the clearest licence. The missing measurements provide a real preprocessing problem without requiring complex domain labels. Its 47-month time span naturally supports a reproducible backfill of monthly ingestion batches and quarterly feature delivery. A prepared hourly/daily feature table has a direct, defensible use in a future forecasting model while the ML model remains outside scope.

This option is intentionally less impressive than the taxi dataset. That is a strength for a 5-ECTS assessment because the pipeline can be executed repeatedly on a normal laptop and verified thoroughly. The main limitation is external validity: one household in Sceaux, France does not represent broader populations. The project will state that limitation and will not make population-level claims.

## Proposed source contract

- Source: UCI Machine Learning Repository dataset 235.
- Citation: Hebrail, G. and Berard, A. (2006), *Individual Household Electric Power Consumption*.
- Licence: CC BY 4.0; preserve attribution.
- Input: semicolon-delimited text; Date `dd/mm/yyyy`; Time `hh:mm:ss`.
- Natural key: combined event timestamp.
- Expected observations: 2,075,259 before quality handling.
- Pinned ZIP SHA-256: `9f84b46ade8a2d8e1286ec4b2b6c2987a45a755c59f263be3b3b3d10dfbda3ff`.
- Pinned ZIP size: 20,640,916 bytes; extracted text size: 132,960,755 bytes.
- Missing measurements: preserve raw input, record null rates, and define imputation/exclusion only in curated output.
- Reproducibility: record retrieval URL/date, file size, checksum, schema, and row counts.
- Protection: keep raw data local and out of Git even though it is public; do not enrich it with personal data.

## Authoritative sources

- UCI household dataset: <https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption>
- UCI MetroPT-3 dataset: <https://archive.ics.uci.edu/dataset/791/metropt+3+dataset>
- NYC Open Data 2023 Yellow Taxi Trips: <https://data.cityofnewyork.us/Transportation/2023-Yellow-Taxi-Trip-Data/4b4i-vvec>
- NYC TLC Trip Record Data: <https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page>
