# Chicago Traffic Crashes Data Engineering Pipeline Plan



## Source

- What: Chicago Traffic Crashes Data
- Where:https://data.cityofchicago.org/api/v3/views/u6pd-qa9d/query.json
- Format: JSON, one list per field
- Terms: free for non-commercial use
- inspect data using: `curl "https://data.cityofchicago.org/api/v3/views/u6pd-qa9d/query.json"`



## Record key

- One record = Each column in [the dataset](https://data.cityofchicago.org/api/v3/views/u6pd-qa9d/query.json?pageNumber=1&pageSize=10&app_token=$YOUR_APP_TOKEN) is represented by a single field.
- Key:`person_id`

## Data contract (what "valid" means)



Required fields:


| Column name | Data type | Original field name |
|---|---|---|
| `person_id` | text | PERSON_ID |
| `person_type` | text | PERSON_TYPE |
| `crash_record_id` | text | CRASH_RECORD_ID |
| `vehicle_id` | text | VEHICLE_ID |
| `crash_date` | floating_timestamp | CRASH_DATE |
| `seat_no` | text | SEAT_NO |
| `city` | text | CITY |
| `state` | text | STATE |
| `zipcode` | text | ZIPCODE |
| `sex` | text | SEX |
| `age` | number | AGE |
| `drivers_license_state` | text | DRIVERS_LICENSE_STATE |
| `drivers_license_class` | text | DRIVERS_LICENSE_CLASS |
| `safety_equipment` | text | SAFETY_EQUIPMENT |
| `airbag_deployed` | text | AIRBAG_DEPLOYED |
| `ejection` | text | EJECTION |
| `injury_classification` | text | INJURY_CLASSIFICATION |
| `hospital` | text | HOSPITAL |
| `ems_agency` | text | EMS_AGENCY |
| `ems_run_no` | text | EMS_RUN_NO |
| `driver_action` | text | DRIVER_ACTION |
| `driver_vision` | text | DRIVER_VISION |
| `physical_condition` | text | PHYSICAL_CONDITION |
| `pedpedal_action` | text | PEDPEDAL_ACTION |
| `pedpedal_visibility` | text | PEDPEDAL_VISIBILITY |
| `pedpedal_location` | text | PEDPEDAL_LOCATION |
| `bac_result` | text | BAC_RESULT |
| `bac_result_value` | number | BAC_RESULT VALUE |
| `cell_phone_use` | text | CELL_PHONE_USE |

Rules:

1. `person_id` must be a positive number and cannot be null.
2. `crash_record_id` must not be null.
3. `crash_date` must be a valid timestamp and cannot be in the future.
4. `age` must be a non-negative number within a reasonable human age range.
5. `zipcode` must follow a valid ZIP code format where provided.
6. `bac_result_value` must be a non-negative number where provided.
7. `person_type` must contain an accepted category where provided.
8. `injury_classification` must contain an accepted injury classification where provided.
9. No duplicate `person_id` records.
10. Every `person_id` must be associated with a valid `crash_record_id`.



## Layers

- **Bronze:** Stores the original Chicago Traffic Crashes API JSON responses exactly as received, alongside source information and ingestion timestamps. Data is partitioned by ingestion date.

- **Silver:** Cleans, validates, and standardizes crash participant records. Enforces required identifiers, validates data types and important fields, and quarantines invalid records.

- **Gold:** Produces analytics-ready crash data and machine-learning features using Polars. Derives `serious_injury`, `crash_hour`, `crash_month`, `crash_weekday`, `is_weekend`, `is_night`, `age_group`, and `crash_time_period`. Outputs processed data in Parquet format.



## Cadence

- The source adds one day per day and revises recent days for a while
- Run once a day, re-reading the last 3 days each time



## What could go wrong

- API down or slow -> retry
- A field renamed or removed -> reject the batch, keep the Bronze copy
- A missed day -> the next run catches up