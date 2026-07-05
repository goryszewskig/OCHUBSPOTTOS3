# HubSpot to dbt Incremental Pipeline

Incremental ETL pipeline that extracts deals (and other objects) from HubSpot CRM and loads into S3 or PostgreSQL for dbt transformation.

## Project Structure

```
hubspot-dbt-pipeline/
├── src/
│   ├── __init__.py
│   ├── config.py              # Configuration management
│   ├── extractor.py           # HubSpot API extraction
│   ├── state_manager.py       # Tracks last run for incremental loads
│   └── loaders/
│       ├── __init__.py
│       ├── s3_loader.py       # S3 destination
│       └── postgres_loader.py # PostgreSQL destination
├── state/                     # State file (gitignored)
├── run_pipeline.py           # Main entry point
├── requirements.txt
├── .env.example
└── README.md
```

## Step-by-Step Setup

### 1. Prerequisites

- Python 3.9+
- HubSpot Private App with CRM read access
- AWS account (for S3) OR PostgreSQL database
- dbt Cloud or dbt Core (for transformation)

### 2. Clone and Setup Virtual Environment

```bash
cd hubspot-dbt-pipeline
python -m venv venv
source venv/bin/activate  # Linux/Mac
# venv\Scripts\activate   # Windows

pip install -r requirements.txt
```

### 3. Configure Environment Variables

Copy `.env.example` to `.env` and fill in your values:

```bash
cp .env.example .env
```

**For S3 target:**
```env
HUBSPOT_ACCESS_TOKEN=your_hubspot_private_app_token
AWS_ACCESS_KEY_ID=your_aws_key
AWS_SECRET_ACCESS_KEY=your_aws_secret
S3_BUCKET=your-bucket-name
S3_PREFIX=hubspot/deals
TARGET=s3
DAYS_BACK=1
```

**For PostgreSQL target:**
```env
HUBSPOT_ACCESS_TOKEN=your_hubspot_private_app_token
POSTGRES_HOST=your-db-host
POSTGRES_PORT=5432
POSTGRES_DB=your_database
POSTGRES_USER=your_user
POSTGRES_PASSWORD=your_password
POSTGRES_TABLE=hubspot_deals
TARGET=postgres
DAYS_BACK=1
```

### 4. Get HubSpot Access Token

1. Go to HubSpot > Settings > Integrations > Private Apps
2. Create a new Private App
3. Grant `crm.objects.deals.read` scope (and contacts/companies if needed)
4. Copy the Access Token into `.env`

### 5. Test the Pipeline

**Dry run (just fetch, no load):**
```bash
# Edit run_pipeline.py temporarily to add print statements
# or run with logging
python -c "
from src.extractor import HubspotExtractor
from src.config import get_config
config = get_config()
ext = HubspotExtractor(config.hubspot_access_token)
count = 0
for deal in ext.get_all_deals():
    print(deal['properties'].get('dealname', 'No name'))
    count += 1
    if count >= 5:
        break
print(f'Sample: {count} deals fetched successfully')
"
```

**Run incremental load:**
```bash
python run_pipeline.py --mode incremental
```

**Run full refresh:**
```bash
python run_pipeline.py --mode full-refresh
```

## Orchestration Options

### Option A: GitHub Actions (Free, Simple)

Create `.github/workflows/hubspot-pipeline.yml`:

```yaml
name: HubSpot Daily Pipeline

on:
  schedule:
    - cron: '0 6 * * *'  # Run daily at 6 AM UTC
  workflow_dispatch:      # Manual trigger

jobs:
  extract:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'

      - name: Install dependencies
        run: pip install -r requirements.txt

      - name: Run pipeline
        env:
          HUBSPOT_ACCESS_TOKEN: ${{ secrets.HUBSPOT_ACCESS_TOKEN }}
          AWS_ACCESS_KEY_ID: ${{ secrets.AWS_ACCESS_KEY_ID }}
          AWS_SECRET_ACCESS_KEY: ${{ secrets.AWS_SECRET_ACCESS_KEY }}
          S3_BUCKET: ${{ secrets.S3_BUCKET }}
        run: python run_pipeline.py --mode incremental

      - name: Trigger dbt Cloud Job
        if: success()
        run: |
          curl -X POST "https://cloud.getdbt.com/api/v2/accounts/{account_id}/jobs/{job_id}/run/" \
            -H "Authorization: Token ${{ secrets.DBT_CLOUD_API_TOKEN }}"
```

Add secrets in GitHub > Settings > Secrets.

### Option B: dbt Cloud Schedules

1. Set up the pipeline as a dbt Cloud Hook or External Schedule
2. Use dbt Cloud's job scheduling to trigger the extraction
3. Configure the job to run before your dbt transformation runs

### Option C: Airflow (Enterprise)

```python
# airflow/dags/hubspot_dag.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG('hubspot_incremental', default_args=default_args, schedule_interval='0 6 * * *')

run_pipeline = PythonOperator(
    task_id='run_hubspot_pipeline',
    python_callable=lambda: exec(open('/path/to/run_pipeline.py').read()),
    dag=dag,
)
```

## dbt Integration

### 1. Source Definition (dbt model: `src_hubspot_deals.sql`)

```sql
{{ config(materialized='table') }}

-- For BigQuery
SELECT
    properties:id::STRING as deal_id,
    properties:dealname::STRING as deal_name,
    properties:amount::FLOAT as amount,
    properties:closedate::TIMESTAMP as close_date,
    properties:dealstage::STRING as deal_stage,
    properties:pipeline::STRING as pipeline,
    properties:hs_lastmodifieddate::TIMESTAMP as last_modified,
    created_at,
    updated_at
FROM your_external_schema.hubspot_deals
```

### 2. Incremental Model

```sql
{{ config(materialized='incremental', unique_key='deal_id') }}

SELECT *
FROM {{ source('hubspot', 'deals') }}
{% if is_incremental() %}
  WHERE last_modified > (SELECT MAX(last_modified) FROM {{ this }})
{% endif %}
```

## Supported HubSpot Objects

The `HubspotExtractor` supports:
- `deals` (default)
- `contacts`
- `companies`

To fetch other objects, modify `extractor.py`:

```python
extractor = HubspotExtractor(access_token)
for obj_type, obj_data in extractor.fetch_all_object_types(since="2024-01-01T00:00:00Z"):
    # obj_type: 'deals', 'contacts', 'companies'
    # obj_data: dict with properties
    pass
```

## Troubleshooting

**"No such file or directory: 'state/last_run.json'"**
- State directory is auto-created. Check write permissions.

**"Invalid token" from HubSpot**
- Regenerate your Private App token
- Verify scopes include `crm.objects.deals.read`

**S3 upload fails**
- Verify AWS credentials have `s3:PutObject` permission
- Check bucket CORS policy if accessing from browser

**PostgreSQL connection refused**
- Verify host/port and that database accepts connections from your IP
- Check `pg_hba.conf` for authentication settings
