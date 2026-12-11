# Rideau Canal Skateway – Real-time Monitoring System

## 1. Project Title and Description

CST8916 Remote Data and Real-time Applications · Final Project (Fall 2026)

A real-time data pipeline that monitors ice conditions on the Rideau Canal Skateway. Simulated IoT sensors at three locations stream readings to Azure IoT Hub. Azure Stream Analytics turns them into 5-minute safety summaries, which are stored in Azure Cosmos DB and archived in Azure Blob Storage. A web dashboard on Azure App Service shows live conditions, safety status and trends.

**Live dashboard:** https://rideau-dashboard-han00163-ejemh6f2e0cyhnc6.mexicocentral-01.azurewebsites.net

---

## 2. Student Information

| | |
|---|---|
| **Name** | Dapeng Han |
| **Student ID** | 041290819 |
| **Course** | CST8916 – Remote Data and Real-time Applications |
| **GitHub** | [han00163](https://github.com/han00163) |

---

## 3. Scenario Overview

### Problem statement
The Rideau Canal Skateway in Ottawa is a 7.8 km UNESCO World Heritage skating route. Whether it is safe depends on ice thickness and temperature, which change through the day and differ by location. The National Capital Commission (NCC) needs to see conditions at several points **as they change**, not from occasional manual checks, so it can open, restrict or close sections quickly.

### System objectives
- Collect sensor readings every **10 seconds** from three locations: **Dow's Lake**, **Fifth Avenue** and the **NAC**
- Process the stream in real time into **5-minute summaries** per location
- Decide a **safety status** for each location: Safe, Caution or Unsafe
- Store recent summaries for fast queries and keep a **long-term archive**
- Show everything on a **live web dashboard** that refreshes on its own

---

## 4. System Architecture

### Architecture diagram
![Architecture diagram](architecture/architecture-diagram.png)

```mermaid
flowchart LR
    subgraph PC [Local PC]
        SIM["Sensor simulator<br/>Python, 3 devices<br/>1 reading per device every 10 s"]
    end
    subgraph AZ [Microsoft Azure - resource group cst8916-final-rg]
        HUB["Azure IoT Hub<br/>rideau-iothub-han00163<br/>Free tier, West US"]
        ASA["Azure Stream Analytics<br/>5-min tumbling window per location<br/>aggregates + safety status"]
        COSMOS[("Azure Cosmos DB<br/>RideauCanalDB<br/>SensorAggregations")]
        BLOB[("Azure Blob Storage<br/>historical-data archive")]
        DASH["Web dashboard<br/>Azure App Service<br/>Flask + Chart.js"]
    end
    subgraph UserSide [User]
        USER["Browser - NCC staff"]
    end
    SIM -->|"JSON, 18 msg per min"| HUB
    HUB --> ASA
    ASA -->|"5-min summaries"| COSMOS
    ASA -->|"same rows"| BLOB
    COSMOS -->|"API queries, cached 10 s"| DASH
    DASH -->|"HTTPS, refresh every 30 s"| USER
```

### Data flow
1. **Sensors → IoT Hub.** Three simulated devices (`dows-lake`, `fifth-avenue`, `nac`) each send one JSON reading every 10 seconds (ice thickness, surface temperature, snow accumulation, external temperature), using their own device connection strings. That is 18 messages per minute.
2. **IoT Hub → Stream Analytics.** The job reads the stream, places each reading in a window using the sensor's own timestamp (`TIMESTAMP BY`), and groups readings by location into **5-minute tumbling windows**.
3. **Stream Analytics → Cosmos DB and Blob Storage.** At the end of each window, the job writes one summary per location (averages, minimums, maximums, reading count and safety status) to **both** outputs: Cosmos DB for the dashboard, Blob Storage for the archive.
4. **Cosmos DB → Dashboard.** The Flask backend queries Cosmos DB; the browser calls the backend every 30 seconds and updates the cards, status and charts.

### Azure services used

| Service | Resource | Configuration | Role |
|---|---|---|---|
| Azure IoT Hub | `rideau-iothub-han00163` | Free tier, West US, 3 devices (symmetric key) | Device registry and message ingestion |
| Azure Stream Analytics | `rideau-asa-han00163` | Mexico Central, smallest streaming unit size | Real-time windowed aggregation and safety logic |
| Azure Cosmos DB for NoSQL | `rideau-cosmos-han00163` | Free tier, 400 RU/s container, Mexico Central | Fast storage for the latest summaries |
| Azure Blob Storage | `rideaustorehan00163` | Standard LRS, private container | Long-term archive |
| Azure App Service | `rideau-dashboard-han00163` | Linux, Python 3.12, Free F1 | Hosts the web dashboard |

All resources are in the resource group `cst8916-final-rg`.

---

## 5. Implementation Overview

### IoT sensor simulation
Repository: [rideau-canal-sensor-simulation](https://github.com/han00163/rideau-canal-sensor-simulation)

A Python script (`azure-iot-device` SDK) acts as three devices, one `IoTHubDeviceClient` each. Values follow a **mean-reverting random walk**: every 10 seconds each value takes a small random step and is pulled back toward its location's baseline, so readings change gradually like real ice and weather. Baselines make each location tend toward a different status (Dow's Lake Safe, Fifth Avenue Caution, NAC Unsafe), which exercises all three branches of the safety logic.

Example message:
```json
{
  "location": "dows-lake",
  "timestamp": "2026-12-10T23:57:34Z",
  "iceThickness": 32.7,
  "surfaceTemperature": -5.7,
  "snowAccumulation": 4.3,
  "externalTemperature": -9.3
}
```
`location` uses short ids (no spaces or apostrophes) because it becomes the Cosmos DB partition key and part of each document id.

### Azure IoT Hub configuration
- **Tier:** Free (8,000 messages/day). Three devices × 6 messages/minute = 1,080 messages/hour, so about 7 hours of simulation per day
- **Devices:** `dows-lake`, `fifth-avenue`, `nac`, each with symmetric-key authentication and its own connection string
- **Partitions:** 2 (fixed on the Free tier). Stream Analytics reads both through the `$Default` consumer group

### Stream Analytics job
Full query: [stream-analytics/query.sql](stream-analytics/query.sql)

- **Input:** `iothub-input` (IoT Hub, JSON, UTF-8)
- **Outputs:** `cosmos-output` (Cosmos DB, document id column `id`) and `blob-output` (Blob, path `aggregations/{date}/{time}`, line-separated JSON)
- **Query** in three steps:
  1. `Readings`: reads the input with `TIMESTAMP BY [timestamp]`, so windows use the sensor's time
  2. `Aggregates`: `GROUP BY location, TumblingWindow(minute, 5)`, which calculates avg/min/max ice thickness, avg/min/max surface temperature, max snow, avg external temperature and `COUNT(*)`
  3. `Summaries`: adds the document `id` (`{location}-{windowEnd}`) and the safety status:

```sql
CASE
    WHEN avgIceThickness >= 30 AND avgSurfaceTemperature <= -2 THEN 'Safe'
    WHEN avgIceThickness >= 25 AND avgSurfaceTemperature <= 0  THEN 'Caution'
    ELSE 'Unsafe'
END AS safetyStatus
```
The same `Summaries` rows are written to both outputs, so the live store and the archive always match. The query structure was adapted from my Assignment 2 query.

The query was tested before starting the job with [stream-analytics/sample-input.json](stream-analytics/sample-input.json): 180 readings (10 minutes, 3 locations). The test returned the expected 6 rows (2 windows × 3 locations), each with `readingCount = 30`.

### Cosmos DB setup
- **API:** NoSQL, free-tier discount applied, total throughput limited to 1,000 RU/s
- **Database / container:** `RideauCanalDB` / `SensorAggregations`
- **Partition key:** `/location`. The dashboard's main query ("newest summary for this location") then reads a single partition
- **Document id:** `{location}-{windowEnd}`, e.g. `dows-lake-2026-12-11T02:15:00.0000000Z`

Example document (Cosmos system fields omitted):
```json
{
  "id": "dows-lake-2026-12-10T20:05:00.0000000Z",
  "location": "dows-lake",
  "windowEnd": "2026-12-10T20:05:00.0000000Z",
  "avgIceThickness": 33.18, "minIceThickness": 32.3, "maxIceThickness": 34.1,
  "avgSurfaceTemperature": -5.98, "minSurfaceTemperature": -6.8, "maxSurfaceTemperature": -5.3,
  "maxSnowAccumulation": 5.7,
  "avgExternalTemperature": -8.94,
  "readingCount": 30,
  "safetyStatus": "Safe"
}
```

### Blob Storage configuration
- **Account:** `rideaustorehan00163` (StorageV2, Standard LRS, anonymous access disabled)
- **Container:** `historical-data` (private)
- **Path pattern:** `aggregations/{date}/{time}` with date format `YYYY/MM/DD` and time format `HH`. Files are grouped by UTC date and hour, e.g. `aggregations/2026/12/11/02/`
- **Format:** line-separated JSON, one summary per line

### Web dashboard
Repository: [rideau-canal-dashboard](https://github.com/han00163/rideau-canal-dashboard)

- **Backend:** Flask with the `azure-cosmos` SDK. Endpoints: `/api/latest`, `/api/history`, `/api/status` and `/health`. Results are cached for 10 seconds. The Cosmos key stays on the server
- **Frontend:** HTML/CSS/JavaScript with Chart.js:
  - three location cards with Safe/Caution/Unsafe badges
  - an overall status, the worst of the three locations, with a **Live / Data delayed** indicator when no summary has arrived for 12 minutes
  - last-hour trend charts with dashed safety-threshold lines
  - auto-refresh every 30 seconds
- The brief suggests Node.js; Flask was used instead (any framework is allowed) to keep the project in one language and reuse my Assignment 2 patterns

### Azure App Service deployment
- Linux web app, Python 3.12, Free F1 plan, Mexico Central
- App settings: `COSMOS_ENDPOINT`, `COSMOS_KEY`, `COSMOS_DATABASE`, `COSMOS_CONTAINER`, `SCM_DO_BUILD_DURING_DEPLOYMENT=true`
- **Continuous deployment** from GitHub through Deployment Center. Azure generated a GitHub Actions workflow that authenticates with a **user-assigned managed identity** (OIDC), so no Azure password is stored in GitHub. Each push to `main` redeploys
- Gunicorn serves `app:app` (detected automatically by App Service)

---

## 6. Repository Links

| Repository | Purpose |
|---|---|
| [rideau-canal-monitoring](https://github.com/han00163/rideau-canal-monitoring) (this repo) | Documentation, architecture, Stream Analytics query, screenshots |
| [rideau-canal-sensor-simulation](https://github.com/han00163/rideau-canal-sensor-simulation) | IoT sensor simulator (Python): code, setup and data format |
| [rideau-canal-dashboard](https://github.com/han00163/rideau-canal-dashboard) | Web dashboard (Flask + Chart.js): code, API docs and deployment guide |

**Live dashboard:** https://rideau-dashboard-han00163-ejemh6f2e0cyhnc6.mexicocentral-01.azurewebsites.net

All links are also listed in [LINKS.md](LINKS.md).

---

## 7. Video Demonstration

**Video:** https://youtu.be/nRwZXtiCTlw 

Contents (under 10 minutes): introduction, architecture walkthrough, live demonstration of each component (simulator, IoT Hub, Stream Analytics, Cosmos DB, Blob Storage, dashboard), code walkthrough, and conclusion.

---

## 8. Setup Instructions

### Prerequisites
- An Azure subscription (Azure for Students is enough; all services use free or low-cost tiers)
- Python 3.12 and Git
- A GitHub account

### High-level steps
1. **Resource group:** create `cst8916-final-rg`.
2. **IoT Hub:** create a Free-tier hub and register devices `dows-lake`, `fifth-avenue` and `nac`; copy each device's primary connection string.
3. **Cosmos DB:** create a NoSQL account (free tier), database `RideauCanalDB` and container `SensorAggregations` with partition key `/location`.
4. **Storage:** create a storage account and a private container `historical-data`.
5. **Stream Analytics:**
   - create a job with input `iothub-input`, outputs `cosmos-output` (document id `id`) and `blob-output` (path `aggregations/{date}/{time}`, line-separated JSON)
   - paste [query.sql](stream-analytics/query.sql), test it with [sample-input.json](stream-analytics/sample-input.json), save it
   - start the job
6. **Simulator:** follow the [sensor simulation README](https://github.com/han00163/rideau-canal-sensor-simulation#readme): put the three connection strings in `.env`, then run `python sensor_simulator.py`.
7. **Dashboard:** follow the [dashboard README](https://github.com/han00163/rideau-canal-dashboard#readme): run it locally with the Cosmos settings in `.env`, then deploy to App Service through Deployment Center.
8. **Verify:** after 5–10 minutes, documents appear in Cosmos DB, files appear in Blob Storage, and the dashboard shows **Live data**.
9. **Cost control:** stop the Stream Analytics job when not testing (it bills while running), and delete the resource group when finished.

---

## 9. Results and Analysis

### Screenshots

| # | Screenshot | Shows |
|---|---|---|
| 1 | ![IoT Hub devices](screenshots/01-iot-hub-devices.png) | Three registered devices, enabled |
| 2 | ![IoT Hub metrics](screenshots/02-iot-hub-metrics.png) | A 5-minute test run: 90 telemetry messages received (3 devices × 6/min × 5 min) |
| 3 | ![Stream Analytics query](screenshots/03-stream-analytics-query.png) | The query and its test results on the sample input |
| 4 | ![Stream Analytics running](screenshots/04-stream-analytics-running.png) | The job in Running state |
| 5 | ![Cosmos DB data](screenshots/05-cosmos-db-data.png) | Summary documents in `SensorAggregations` |
| 6 | ![Blob Storage files](screenshots/06-blob-storage-files.png) | Archived JSON files in `historical-data/aggregations/…` |
| 7 | ![Dashboard local](screenshots/07-dashboard-local.png) | Dashboard running locally with live data |
| 8 | ![Dashboard Azure](screenshots/08-dashboard-azure.png) | Dashboard deployed on Azure App Service |

### Data analysis
Sample-input test results (10 minutes of simulated readings, 30 readings per location per window):

| Window end (UTC) | Location | Avg ice (cm) | Avg surface (°C) | Status |
|---|---|---|---|---|
| 20:05 | Dow's Lake | 33.18 | −5.98 | Safe |
| 20:05 | Fifth Avenue | 27.27 | −1.31 | Caution |
| 20:05 | NAC | 25.09 | 0.36 | Unsafe |
| 20:10 | Dow's Lake | 32.79 | −6.20 | Safe |
| 20:10 | Fifth Avenue | 27.75 | −1.16 | Caution |
| 20:10 | NAC | 25.24 | 0.01 | Unsafe |

- **Each location behaves consistently** with its baseline: Dow's Lake stays well inside the Safe limits, Fifth Avenue has enough ice for Caution but too warm a surface for Safe, and NAC hovers right at the limits.

- **NAC shows why both conditions matter:** its ice is above 25 cm, which is enough for Caution, but its average surface temperature is slightly above 0 °C, so it is classified Unsafe. A rule based on thickness alone would have marked it Caution.

- **Averaging smooths noise:** individual readings move by up to ±0.4 cm per step, but the 5-minute averages change by only a few tenths of a centimeter, so the status does not flicker between windows.

  

### System performance observations
- **Throughput:** Stream Analytics metrics showed a steady **18 input events per minute** (3 devices × 6), and **6 output events every 5 minutes** (3 summaries × 2 outputs). In a run of about 25 minutes that was 30 output events from 5 windows.
- **Latency:** results appear shortly after each 5-minute window closes. The output spikes line up with the window boundaries in the 1-minute metric charts. The dashboard adds at most 30 seconds (refresh interval) plus its 10-second cache.
- **Delivery:** the first 5-minute IoT Hub test delivered all 90 messages (90 telemetry messages sent in IoT Hub metrics). Each full window reports `readingCount = 30`; the first and last windows of a run are partial, as expected.
- **Cost:** IoT Hub (Free), Cosmos DB (free tier, 400 RU/s) and App Service (F1) cost nothing. Stream Analytics is the only service billed by the hour, so the job is stopped between sessions.
- **Free-tier limits:** the IoT Hub cap of 8,000 messages/day allows about 7 hours of simulation per day. The F1 web app sleeps when idle, so the first request after a pause is slower.

---

## 10. Challenges and Solutions

| Challenge | Solution |
|---|---|
| **IoT Hub Free tier landed in a different region (West US)** from the other services (Mexico Central) | Kept the hub (recreating it would mean re-registering devices). Placed the Stream Analytics job in Mexico Central next to its outputs, so only the small raw messages cross regions |
| **Cosmos DB ids and partition key** need safe values; "Dow's Lake" contains a space and an apostrophe | The simulator sends short ids (`dows-lake`, `fifth-avenue`, `nac`); the dashboard maps them back to display names |
| **Testing the query without spending quota or job hours** | Generated a 10-minute sample input file and used *Test query* in the portal before starting the job; the 6 result rows matched hand-calculated values |
| **First GitHub Actions deployment failed** with "No subscriptions found" at the Azure login step | The new managed identity's role assignment had not spread yet when the first workflow ran. Re-running the failed job a few minutes later succeeded |
| **Telling live data from old data** when the simulator or job is stopped | The dashboard marks data as **Data delayed** if the newest window is over 12 minutes old, and shows a message instead of empty charts |
| **Keeping secrets out of GitHub** | Connection strings and keys live only in local `.env` files (ignored by git) and App Service app settings; repos contain `.env.example` templates |
| **Controlling cost on Azure for Students credit** | Free tiers wherever possible; Stream Analytics started only for testing and recording, and stopped afterwards |
|                                                              |                                                              |

---

## 11. AI Tools Disclosure

| | |
|---|---|
| **Tool used** | Claude (Anthropic) |
| **Purpose** | Planning the project; explaining Azure services and portal settings; drafting the simulator, Stream Analytics query, dashboard code and tests; drafting documentation; troubleshooting the deployment |
| **AI-generated (then reviewed)** | First drafts of `sensor_simulator.py`, `query.sql`, the dashboard (`app.py`, `cosmos_reader.py`, `public/`), tests and READMEs |
| **My own work** | Reviewing the codes/documents, Proposing and confirming changes, Creating and configuring all Azure resources, running and testing the pipeline, verifying query results, deployment, screenshots, video,. |

Every AI-assisted file has a disclosure comment at the top. I reviewed, ran and tested all code, and can explain how each part works.

---

## 12. References

- Microsoft Learn – [Azure IoT Hub documentation](https://learn.microsoft.com/azure/iot-hub/)
- Microsoft Learn – [Choose the right IoT Hub tier and size](https://learn.microsoft.com/azure/iot-hub/iot-hub-scaling)
- Microsoft Learn – [Azure Stream Analytics documentation](https://learn.microsoft.com/azure/stream-analytics/)
- Microsoft Learn – [Stream Analytics windowing functions](https://learn.microsoft.com/azure/stream-analytics/stream-analytics-window-functions)
- Microsoft Learn – [Azure Cosmos DB for NoSQL](https://learn.microsoft.com/azure/cosmos-db/nosql/)
- Microsoft Learn – [Azure App Service: deploy a Python web app](https://learn.microsoft.com/azure/app-service/quickstart-python)
- [Azure IoT Device SDK for Python (`azure-iot-device`)](https://pypi.org/project/azure-iot-device/)
- [Azure Cosmos DB SDK for Python (`azure-cosmos`)](https://pypi.org/project/azure-cosmos/)
- [Flask documentation](https://flask.palletsprojects.com/)
- [Chart.js documentation](https://www.chartjs.org/docs/)
- CST8916 course materials: Week 10 Event Hubs lab and Assignment 2 (query and dashboard patterns reused)
- National Capital Commission – Rideau Canal Skateway (scenario background)
