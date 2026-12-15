# Troubleshooting Guide – Chicago Traffic Crashes Pipeline

## 1. Purpose

This document provides guidance for diagnosing and resolving common problems in the Chicago Traffic Crashes Data Engineering Pipeline.

It covers deployment issues, ingestion failures, data validation, database connectivity, storage, Prefect monitoring, and CI checks.

Before troubleshooting, inspect the failed Prefect flow run and its logs. Identify the failing stage before changing configuration or rerunning the pipeline.

---

## 2. Prefect Deployment Issues

### Problem: Deployment not found

**Possible cause:** The deployment name or flow name supplied to the Prefect CLI does not match the registered deployment identifier.

**Diagnostic steps:**

1. List available deployments:
   ```bash
   uv run prefect deployment ls
   ```
2. Confirm the registered flow and deployment names.
3. Use the full deployment identifier when running the deployment.

**Example:**
```bash
uv run prefect deployment run "chicago-traffic-crashes-pipeline/chicago-traffic-crashes-daily"
```

**Development lesson:** An incorrect flow name was previously used when attempting to run the deployment. Checking the registered deployment list helped identify the correct identifier.

---

## 3. Pipeline Parameter Validation

### Problem: Backfill execution fails with a date validation error

**Observed error:**
```text
ValueError: Provide both start and end dates for backfill.
```

**Cause:** The pipeline was given a start date without a corresponding end date.

**Resolution:** Supply both dates when performing an explicit backfill.

**Example:**
```bash
uv run prefect deployment run "chicago-traffic-crashes-pipeline/chicago-traffic-crashes-daily" --params '{"start": "2026-12-01", "end": "2026-12-05"}'
```

The dates above are illustrative. Choose a range appropriate to the records you intend to backfill.

**Important:** Do not use an incomplete date range as a way to test production failure alerts. Use a controlled test that you understand and can safely recover from.

---

## 4. Chicago API and Data Extraction

### Problem: API extraction fails

**Possible causes:**
- Temporary network connectivity problems.
- An unavailable or unresponsive Chicago Data Portal API.
- An invalid application token, if one is configured.
- An invalid request or unsupported query parameters.

**Diagnostic steps:**
1. Inspect the extraction task logs in Prefect.
2. Check internet connectivity.
3. Verify the configured `CHICAGO_APP_TOKEN`, if applicable.
4. Confirm that the API endpoint is accessible.
5. Retry only after identifying whether the failure is temporary or configuration-related.

**API endpoint:**
```text
https://data.cityofchicago.org/resource/u6pd-qa9d.json
```

Do not assume that an extraction failure means the source dataset is empty.

---

## 5. Data Validation and Transformation

### Problem: Records are rejected during Silver transformation

**Possible causes:**
- Missing required fields.
- Invalid or missing identifiers.
- Age values outside the accepted range.
- Negative BAC values.
- Invalid date or timestamp values.

**Diagnostic steps:**
1. Inspect the transformation logs.
2. Review the rejected records in the quarantine output.
3. Compare the affected records with the validation rules.
4. Determine whether the source data is genuinely invalid or whether the validation logic needs revision.

**Validation considerations:**
- `person_id` must be present.
- Required source fields must be available.
- Age must be within the accepted range of 0–120.
- BAC values must be nonnegative.
- Date fields must be valid.

**Important:** Do not automatically move quarantined records into Silver. Investigate the reason for rejection first.

---

## 6. Database Connectivity

### Problem: PostgreSQL connection fails

**Possible causes:**
- Incorrect `DATABASE_URL`.
- Incorrect database credentials.
- Missing or invalid connection parameters.
- Network or database availability problems.
- SSL configuration problems.

**Diagnostic steps:**
1. Check that `DATABASE_URL` is configured correctly.
2. Confirm that the database service is available.
3. Verify that the connection string uses the expected PostgreSQL URI format.
4. Confirm that the required database driver is installed.
5. Check the Prefect logs for the underlying connection error.

The PostgreSQL connection uses SSL with `sslmode=require`.

### Problem: Database tables are not populated

Check the following:

1. Did extraction complete successfully?
2. Did transformation produce valid Silver and Gold records?
3. Did the database loading task execute?
4. Did the database transaction complete successfully?
5. Are you inspecting the database selected by the current configuration?

The pipeline supports SQLite and PostgreSQL. Confirm which backend is active before investigating the tables.

**Database tables:**
- `silver_traffic_people`
- `gold_traffic_injury`

The database loading process uses upserts based on `person_id` to avoid duplicate identifiers during repeated processing.

---

## 7. Configuration and Secrets

### Problem: A required configuration value is missing

**Possible causes:**
- The environment variable is not defined.
- The Prefect Secret block does not exist.
- The secret block name is incorrect.
- Prefect secret loading is not enabled.

**Diagnostic steps:**
1. Check the local environment configuration.
2. Confirm that the expected Prefect Secret block exists.
3. Verify the secret block name.
4. Check whether `PREFECT_LOAD_SECRETS` is enabled when the deployment is expected to load Prefect secrets.

**Secret block names used by the pipeline:**

| Configuration | Prefect Secret block |
|---|---|
| `DATABASE_URL` | `pipeline-database-url` |
| `SUPABASE_URL` | `pipeline-supabase-url` |
| `SUPABASE_SECRET_KEY` | `pipeline-supabase-secret-key` |
| `CHICAGO_APP_TOKEN` | `pipeline-chicago-app-token` |

Never print secret values in logs or commit them to version control.

---

## 8. Storage Problems

### Problem: Pipeline cannot access stored Bronze data

**Possible causes:**
- Incorrect storage backend configuration.
- Incorrect storage directory.
- Missing Supabase configuration.
- Storage service or network connectivity problems.

**Diagnostic steps:**
1. Check `STORAGE_BACKEND`.
2. Confirm whether the pipeline is configured for `local` or `supabase`.
3. For local storage, inspect the configured `BRONZE_DIR`.
4. For Supabase storage, verify the URL, secret key, and bucket configuration.
5. Inspect the relevant task logs to identify the failing storage operation.

**Default configuration:**
```text
STORAGE_BACKEND=local
BRONZE_DIR=data/bronze
SUPABASE_BUCKET=traffic-crash-data
```

Do not delete Bronze data while investigating a failure. It may be needed for recovery or debugging.

---

## 9. Prefect Failure Alerts

### Problem: No email notification is received after a failed run

**Diagnostic steps:**
1. Open Prefect Cloud.
2. Locate the automation named `Chicago Traffic Crashes – Failure Alerts`.
3. Confirm that the automation monitors failed or crashed flow-run states.
4. Confirm that the correct pipeline flow is selected.
5. Inspect the automation's related events.
6. Check the configured email notification destination and delivery status.

**Verified implementation:** The failure-alert automation was tested using a controlled invalid deployment parameter. The resulting failed flow run generated an email notification.

Do not assume that an automation is working simply because it has been saved. Confirm that an actual failure event produces the expected notification.

---

## 10. GitHub Actions and Code Quality

### Problem: CI workflow fails

**Diagnostic steps:**
1. Open the failed GitHub Actions workflow run.
2. Identify the failing step.
3. Review the error message.
4. Reproduce the failure locally where possible.
5. Fix the underlying issue and rerun the checks.

The current CI workflow runs:

```bash
uv sync --locked --all-groups
uv audit --locked --preview-features audit
uv run ruff check .
uv run ruff format --check .
uv run pytest
```

**Common checks:**

| Failed step | What to investigate |
|---|---|
| Dependency installation | `pyproject.toml`, `uv.lock`, Python version |
| Security audit | Reported dependency vulnerabilities |
| Ruff check | Linting and import errors |
| Ruff format | Formatting inconsistencies |
| Pytest | Failing tests and their assertions |

The current workflow performs continuous integration checks. It does not automatically deploy the production pipeline.

---

## 11. Safe Recovery Procedure

When a production flow run fails:

1. Open the failed flow run in Prefect Cloud.
2. Identify the failing task.
3. Read the task logs and determine the underlying cause.
4. Check whether extraction, transformation, storage, or database loading was affected.
5. Correct the issue before retrying.
6. Confirm that the required source data and configuration are available.
7. Rerun the deployment using the appropriate parameters.
8. Verify the resulting flow-run state.
9. Inspect the relevant database tables and storage outputs.
10. Confirm that the failure alert and recovery process behaved as expected.

Avoid deleting existing data or changing production configuration without understanding the consequences.

---

## 12. Operational Best Practices

- Monitor scheduled Prefect deployments.
- Investigate failed and crashed flow runs promptly.
- Keep secrets outside source control.
- Preserve raw Bronze data for traceability and recovery.
- Review quarantined records instead of silently discarding them.
- Maintain database backups and verify recovery procedures.
- Run automated tests before merging code changes.
- Keep deployment configuration and documentation updated.
- Record recurring incidents and their resolutions.

---

## 13. Support and Maintenance

When documenting a new incident, record:

- Date and time of failure.
- Flow-run identifier.
- Failing task or pipeline stage.
- Error message.
- Root cause.
- Resolution applied.
- Whether data integrity was verified.

This information creates an operational history that makes future troubleshooting more efficient.