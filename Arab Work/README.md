# Arab's MongoDB and analytics work

This slice expects CSV records with the agreed columns:

`id,url,source,title,event_time,story_id`

Rows with the same `story_id` are grouped into one story. Repeated `id` values are removed before aggregation.

## Run the sample analytics

From the repository root in PowerShell:

```powershell
sbt 'runMain NewsAnalytics --input "Arab Work/sample_news.csv" --output "Arab Work/output"'
```

The run creates `summary.json` and `top_stories.json` in the output directory. Open `Arab Work/dashboard/index.html` in a browser and load those JSON files to view the results. The page also starts with demonstration data so the dashboard can be reviewed before the Spark job runs.

## Live page with every story

The second page, `Arab Work/dashboard/live.html`, loads `summary.json` and `all_stories.json` automatically every five seconds. It shows every story and a search field. Because browsers restrict local file reads, serve the repository from the project root in PowerShell:

```powershell
py -3.9 -m http.server 8000 --bind 127.0.0.1
```

Then open `http://127.0.0.1:8000/Arab%20Work/dashboard/live.html`. Keep that PowerShell window open. After rerunning Spark, the page picks up the updated files on its next refresh.

## Write story clusters to MongoDB

Start MongoDB locally or set `MONGODB_URI`, then run:

```powershell
$env:MONGODB_URI = 'mongodb://localhost:27017'
sbt 'runMain NewsAnalytics --input "Arab Work/sample_news.csv" --output "Arab Work/output" --write-mongo'
```

The job appends one aggregate document per `story_id` to `news_detector.story_clusters`. Each document includes the article count, distinct source count and names, URLs, first/latest event times, and an example title. The demo CSV is temporary; pass the real CSV path with `--input` when it arrives.

`event_time` accepts ISO timestamps (including a trailing `Z`), `yyyy-MM-dd HH:mm:ss`, or `yyyy-MM-dd`. Source names and IDs are kept as strings.
