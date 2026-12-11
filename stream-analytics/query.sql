-- AI disclosure: drafted with help from Claude (Anthropic), adapted from my Assignment 2 query; reviewed and tested by the student.
-- CST8916 Final Project - Rideau Canal Skateway monitoring (Azure Stream Analytics job query)
--
-- Input alias : [iothub-input]   IoT Hub rideau-iothub-han00163, JSON, UTF-8
-- Output alias: [cosmos-output]  Cosmos DB RideauCanalDB / SensorAggregations (partition key /location)
-- Output alias: [blob-output]    Blob container historical-data, path aggregations/{date}/{time}, line-separated JSON
--
-- TIMESTAMP BY makes every window use the UTC time the sensor recorded in "timestamp",
-- not the time the message happened to arrive at IoT Hub.

WITH Readings AS (
    SELECT *
    FROM [iothub-input] TIMESTAMP BY [timestamp]
),

-- One summary per location per 5-minute tumbling window
-- (fixed, non-overlapping periods: 00:00-00:05, 00:05-00:10, ...).
-- A location that sends nothing in a window produces no row.
Aggregates AS (
    SELECT
        location,
        System.Timestamp()                    AS windowEnd,
        ROUND(AVG(iceThickness), 2)           AS avgIceThickness,
        MIN(iceThickness)                     AS minIceThickness,
        MAX(iceThickness)                     AS maxIceThickness,
        ROUND(AVG(surfaceTemperature), 2)     AS avgSurfaceTemperature,
        MIN(surfaceTemperature)               AS minSurfaceTemperature,
        MAX(surfaceTemperature)               AS maxSurfaceTemperature,
        MAX(snowAccumulation)                 AS maxSnowAccumulation,
        ROUND(AVG(externalTemperature), 2)    AS avgExternalTemperature,
        COUNT(*)                              AS readingCount
    FROM Readings
    GROUP BY location, TumblingWindow(minute, 5)
),

-- Add the document id and the safety status, applied to the window averages:
--   Safe    : ice >= 30 cm AND surface <= -2 C
--   Caution : ice >= 25 cm AND surface <= 0 C
--   Unsafe  : all other conditions
Summaries AS (
    SELECT
        CONCAT(location, '-', CAST(windowEnd AS nvarchar(max))) AS id,
        location,
        windowEnd,
        avgIceThickness,
        minIceThickness,
        maxIceThickness,
        avgSurfaceTemperature,
        minSurfaceTemperature,
        maxSurfaceTemperature,
        maxSnowAccumulation,
        avgExternalTemperature,
        readingCount,
        CASE
            WHEN avgIceThickness >= 30 AND avgSurfaceTemperature <= -2 THEN 'Safe'
            WHEN avgIceThickness >= 25 AND avgSurfaceTemperature <= 0  THEN 'Caution'
            ELSE 'Unsafe'
        END AS safetyStatus
    FROM Aggregates
)

-- The same rows go to both outputs, so the live store and the archive always agree.
-- Cosmos DB: the "id" column becomes the document id; "location" is the partition key.
SELECT *
INTO [cosmos-output]
FROM Summaries

-- Blob Storage: long-term archive of every summary.
SELECT *
INTO [blob-output]
FROM Summaries
