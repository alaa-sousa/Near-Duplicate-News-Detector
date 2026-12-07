# Arab's analytics and MongoDB work

The pipeline expects CSV columns `id,url,source,title,event_time,story_id`. Repeated `id` values are removed, and all records with the same `story_id` are grouped into one story.

## How the site gets data

1. Spark reads the CSV, groups articles, and writes one MongoDB document for each `story_id` to `news_detector.story_clusters`.
2. `DashboardServer` reads the story documents from MongoDB and serves them through `/api/dashboard`.
3. Both dashboard pages fetch that API every five seconds. The browser never receives the MongoDB connection string.

Each Spark run replaces the contents of `news_detector.story_clusters` with the stories from the selected CSV. This keeps the site aligned with the latest input and prevents stale or duplicate stories. The local JSON output files are still generated as exports, but the website no longer reads them.

## Run the pipeline and website

Start the MongoDB service. By default, the code connects to `mongodb://localhost:27017`. If MongoDB uses another URI, set it in PowerShell without putting credentials in source files:

```powershell
$env:MONGODB_URI = 'mongodb://localhost:27017'
```

Write the sample data to MongoDB:

```powershell
sbt 'runMain NewsAnalytics --input "Arab Work/sample_news.csv" --output "Arab Work/output" --write-mongo'
```

For the real dataset, pass its path after `--input`:

```powershell
sbt 'runMain NewsAnalytics --input "data/your-file.csv" --output "Arab Work/output" --write-mongo'
```

Start the API and dashboard server in a second PowerShell window:

```powershell
sbt 'runMain DashboardServer'
```

Open <http://127.0.0.1:8080/> for the top stories or <http://127.0.0.1:8080/live> for all stories. Keep the server running while using the pages. Both pages refresh from MongoDB every five seconds.

The server binds to `127.0.0.1` by default, so it is available only on this computer. Set `DASHBOARD_HOST` or `DASHBOARD_PORT` if the local setup needs another address or port.

`event_time` accepts ISO timestamps (including a trailing `Z`), `yyyy-MM-dd HH:mm:ss`, or `yyyy-MM-dd`.
