# Mozambique News Scraper

Scrapes 9+ Mozambican news sources 3× daily and uploads enriched CSV files to Google Cloud Storage.

## What gets collected

Each article row includes:
- `title`, `description`, `url`, `pub_date`, `source_name`, `language`
- `province` — which of Mozambique's 11 provinces the article is about
- `category` — politics, economy, security, society, sport, environment, infrastructure
- `sentiment` — positive, negative, neutral, mixed
- `keywords` — extracted key terms from the headline
- `desc_word_count`, `has_image`, `day_of_week`, `hour_published`

## GCS bucket structure

Files are stored under a date prefix:

```
gs://your-bucket/news/2026/05/05/mozambique_news_20260505_0600.csv
gs://your-bucket/news/2026/05/05/mozambique_news_20260505_1200.csv
gs://your-bucket/news/2026/05/05/mozambique_news_20260505_1700.csv
```

## Setup

### 1. Fork / clone this repo

### 2. Create a GCS bucket
[console.cloud.google.com/storage](https://console.cloud.google.com/storage)

### 3. Create a GCP service account
- IAM & Admin → Service Accounts → Create
- Role: **Storage Object Admin**
- Create JSON key and download it

### 4. Add GitHub Secrets
Repo → Settings → Secrets and variables → Actions:

| Secret | Value |
|--------|-------|
| `GCP_SA_KEY` | Full contents of your JSON key file |
| `GCS_BUCKET` | Your bucket name |

### 5. Enable GitHub Actions
The workflow runs automatically at 06:00, 12:00, 17:00 UTC.
You can also trigger it manually from the **Actions** tab.

## Running locally

```bash
pip install -r requirements.txt

# Save your GCP key locally
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/key.json"

# Run
python moz_news_scraper.py --upload --gcs-bucket your-bucket-name

# Filter options
python moz_news_scraper.py --filter security --province "Cabo Delgado"
python moz_news_scraper.py --search "gás natural" --sentiment negative
```

## Sources

| ID | Name | Language |
|----|------|----------|
| opais | O País | PT |
| noticias | Jornal Notícias | PT |
| rm | Rádio Moçambique | PT |
| verdade | A Verdade | PT |
| domingo | Jornal Domingo | PT |
| carta | Carta de Moçambique | PT |
| club | Club of Mozambique | EN |
| zitamar | Zitamar News | EN |
| allafrica | AllAfrica — Mozambique | EN |

> **Note:** Savana, Canal de Moçambique, AIM, TVM, Stop are commented out — they geo-block non-Mozambican IPs. Uncomment them in `moz_news_scraper.py` if running from a MZ server or VPN.
