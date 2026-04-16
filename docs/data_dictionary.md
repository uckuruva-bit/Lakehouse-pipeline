# Data Dictionary

## Bronze — `data/delta/bronze`

Raw ingestion layer. Schema-on-read, all columns stored as `StringType`.

| Column | Type | Description |
|--------|------|-------------|
| VendorID | string | Taxi vendor identifier (1 = Creative Mobile, 2 = VeriFone) |
| tpep_pickup_datetime | string | Trip pickup timestamp (raw string from source) |
| tpep_dropoff_datetime | string | Trip dropoff timestamp (raw string from source) |
| passenger_count | string | Number of passengers |
| trip_distance | string | Trip distance in miles |
| RatecodeID | string | Rate code (1=Standard, 2=JFK, 3=Newark, 4=Nassau, 5=Negotiated, 6=Group) |
| store_and_fwd_flag | string | Whether trip data was held in vehicle memory before sending (Y/N) |
| PULocationID | string | TLC taxi zone for pickup |
| DOLocationID | string | TLC taxi zone for dropoff |
| payment_type | string | Payment method (1=Credit, 2=Cash, 3=No charge, 4=Dispute) |
| fare_amount | string | Meter fare |
| extra | string | Miscellaneous extras (rush hour / overnight surcharges) |
| mta_tax | string | MTA tax |
| tip_amount | string | Tip amount (auto-populated for credit card tips) |
| tolls_amount | string | Total tolls paid |
| improvement_surcharge | string | Improvement surcharge assessed at flag drop |
| total_amount | string | Total charged to passenger |
| congestion_surcharge | string | Congestion surcharge for trips in/from Manhattan south of 96th St |
| _partition_date | string | Processing date YYYY-MM-DD |
| _ingested_at | timestamp | Timestamp when row was written to Bronze |
| _source_file | string | Source file path |
| _pipeline_run_id | string | Unique run identifier for lineage |
| _corrupt_record | string | Raw content of malformed rows (PERMISSIVE mode) |

---

## Silver — `data/delta/silver`

Clean, typed, deduplicated layer. Strict schema enforced.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| trip_id | string | No | SHA-256 surrogate key derived from pickup_datetime + dropoff_datetime + VendorID + total_amount |
| vendor_id | int | Yes | Cast from VendorID |
| pickup_datetime | timestamp | No | Cast from tpep_pickup_datetime |
| dropoff_datetime | timestamp | No | Cast from tpep_dropoff_datetime |
| passenger_count | int | Yes | Cast from passenger_count |
| trip_distance_miles | double | Yes | Cast from trip_distance |
| rate_code_id | int | Yes | Cast from RatecodeID |
| store_and_fwd_flag | boolean | Yes | Y → true, N → false |
| pickup_location_id | int | Yes | Cast from PULocationID |
| dropoff_location_id | int | Yes | Cast from DOLocationID |
| payment_type | int | Yes | Cast from payment_type |
| fare_amount | double | Yes | Cast from fare_amount |
| extra | double | Yes | |
| mta_tax | double | Yes | |
| tip_amount | double | Yes | |
| tolls_amount | double | Yes | |
| total_amount | double | Yes | |
| congestion_surcharge | double | Yes | |
| trip_duration_minutes | double | Yes | (dropoff_datetime - pickup_datetime) in minutes |
| is_valid_trip | boolean | Yes | True if trip passes all business validity rules |
| _partition_date | string | No | Processing date |
| _pipeline_run_id | string | No | |
| _updated_at | timestamp | No | Last write timestamp |

**Business validity rules (is_valid_trip = True when ALL pass):**
- fare_amount between 0 and 1,000
- trip_distance_miles between 0 and 200
- trip_duration_minutes between 0 and 480
- pickup_datetime is not null
- dropoff_datetime is not null
- pickup_datetime < dropoff_datetime

---

## Gold — `data/delta/gold/daily_trip_metrics`

Daily aggregations for BI and operational reporting.

| Column | Type | Description |
|--------|------|-------------|
| pickup_location_id | int | TLC pickup zone |
| dropoff_location_id | int | TLC dropoff zone |
| pickup_hour | int | Hour of pickup (0–23) |
| payment_type | int | Payment method |
| total_trips | long | Count of valid trips |
| total_revenue | double | Sum of total_amount |
| avg_fare | double | Average fare_amount |
| avg_tip | double | Average tip_amount |
| avg_distance_miles | double | Average trip distance |
| avg_duration_minutes | double | Average trip duration |
| total_passengers | long | Sum of passenger_count |
| median_fare | double | Approximate median fare (percentile_approx 0.5) |
| p95_duration_minutes | double | 95th percentile trip duration |
| revenue_per_mile | double | total_revenue / total_trips / avg_distance_miles |
| _partition_date | string | Processing date |
| _pipeline_run_id | string | |
| _created_at | timestamp | |

---

## Gold — `data/delta/gold/zone_features`

ML feature table: one row per pickup zone per day. Designed for feature store consumption.

| Column | Type | Description |
|--------|------|-------------|
| pickup_location_id | int | TLC pickup zone (join key) |
| daily_trips | long | Trips on this date |
| daily_revenue | double | Revenue on this date |
| trips_7d | long | Rolling 7-day trip count |
| revenue_7d | double | Rolling 7-day revenue |
| avg_fare_7d | double | Rolling 7-day avg fare |
| tip_rate_7d | double | Rolling 7-day % trips with tip |
| trips_30d | long | Rolling 30-day trip count |
| revenue_30d | double | Rolling 30-day revenue |
| avg_fare_30d | double | Rolling 30-day avg fare |
| tip_rate_30d | double | Rolling 30-day % trips with tip |
| weekend_trip_pct | double | % of trips on weekends (Sat/Sun) |
| peak_trip_pct | double | % of trips during peak hours (7–9am, 4–7pm) |
| _feature_date | string | Date these features represent |
| _partition_date | string | Processing date |
| _pipeline_run_id | string | |
| _created_at | timestamp | |
