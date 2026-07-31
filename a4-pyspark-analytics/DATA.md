# Data

The analytics job reads two files. Neither is committed — the CSV is multi-gigabyte and the
text file is ~35 MB / 1,000,000 rows. A tiny real sample of the text file is included as
[`sample_flights_data.txt`](sample_flights_data.txt) so Problem 1 can be run without the full
download.

## 1. `flights_data.txt` — used by Problem 1 (RDD / MapReduce)

One flight per line, three comma-separated fields:

```
date,airline,origin
2021-12-10,Southwest Airlines Co.,IAH
2021-09-27,American Airlines Inc.,AMA
2021-08-29,Delta Air Lines Inc.,LGA
```

- `date` — flight date, `YYYY-MM-DD`
- `airline` — carrier name (a few carrier names contain a comma and are quoted in the source data)
- `origin` — origin airport IATA code

This file is a three-column projection of the CSV below (`FlightDate`, `Airline`, `Origin`).
You can regenerate it from the CSV with a one-liner:

```python
import csv
with open("Combined_Flights_2021.csv") as fin, open("flights_data.txt", "w") as fout:
    r = csv.reader(fin)
    next(r)  # skip header
    for row in r:
        fout.write(f"{row[0]},{row[1]},{row[2]}\n")  # FlightDate, Airline, Origin
```

## 2. `Combined_Flights_2021.csv` — used by Problem 2 (DataFrame)

The full 2021 US domestic flights table (61 columns). This matches the public
**"Flight Status Prediction"** dataset (`Combined_Flights_2021.csv`) available on Kaggle; in the
course it was distributed as a zip.

Header (abbreviated — the columns actually referenced by the queries):

```
FlightDate, Airline, Origin, Dest, Cancelled, Diverted, DepTime, AirTime,
Year, Month, DayofMonth, OriginCityName, DestCityName, ...
```

Example row:

```
2021-03-03,SkyWest Airlines Inc.,SGU,PHX,False,False,724,714.0,...,49.0,...,2021,1,3,3,...
```

## Where to put the files

`analytics.py` reads (relative to where you run it):

- `flights_data.txt`
- `Dataset/Combined_Flights_2021.csv`

These paths can be overridden with the environment variables `AIRLINE_TXT_FILE`,
`AIRLINE_CSV_FILE`, and `SPARK_CONTEXT` (loaded via `.env` if present). To try Problem 1 on the
bundled sample:

```bash
AIRLINE_TXT_FILE=sample_flights_data.txt python3 analytics.py
```

(Problem 2 will then fail on the missing CSV, which is expected without the full download.)
