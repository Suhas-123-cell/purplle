# Store Intelligence — System Design

## System architecture

```
┌─────────────────────────────────────────────────────────────────┐
│            STORE FLOORS  (3 stores)                             │
│  STORE_BLR_002          STORE_1              STORE_2            │
│  store_layout.json      store1_layout.json   store2_layout.json │
│  CAM_ENTRY_01 …         CAM_ENTRY_01 …      CAM_ENTRY_01 …     │
└────────┬───────────┬──────────────┬───────────────┬────────────┘
         │  MP4      │              │               │
         ▼           ▼              ▼               ▼
┌──────────────────────────────────────────────────────────────┐
│                   pipeline/detect.py                         │
│   YOLOv8n  ──►  ByteTrack  ──►  VisitorTracker (tracker.py)  │
│   (bounding boxes)  (track IDs)    (visitor IDs, sessions)   │
│                                                              │
│   run.sh  ·  run_store1.sh  ·  run_store2.sh                 │
└────────────────────────┬─────────────────────────────────────┘
                         │  HTTP POST /events/ingest
                         │  (batches ≤ 500 events, JSON)
                         ▼
┌──────────────────────────────────────────────────────────────┐
│                   app/main.py  (FastAPI)                     │
│  ┌──────────────┐  ┌──────────┐  ┌──────────┐  ┌─────────┐ │
│  │  ingestion   │  │ metrics  │  │  funnel  │  │heatmap  │ │
│  │  (idempotent)│  │          │  │          │  │         │ │
│  └──────┬───────┘  └────┬─────┘  └────┬─────┘  └────┬────┘ │
│         │               │             │              │       │
│  ┌──────▼───────────────▼─────────────▼──────────────▼────┐ │
│  │            SQLite via aiosqlite (async)                 │ │
│  │  events · visitor_sessions · pos_transactions           │ │
│  └─────────────────────────────────────────────────────────┘ │
└────────────────────────┬─────────────────────────────────────┘
                         │  fetch() every 10 s
                         ▼
              dashboard/index.html
              (vanilla JS operations console)
              store switcher dropdown — switches the 4 per-store API calls live
              (/health always asks for STORE_BLR_002)
```

## Component descriptions

### Detection pipeline (`pipeline/`)

`detect.py` runs a per-camera inference loop. Each frame is passed to **YOLOv8n**, which returns bounding boxes for the `person` class. By default it processes every 5th frame (`--sample-every 5`), which is 5 to 6 frames per second for a 25 to 30 fps clip; on a laptop CPU with a 1280×720 RTSP stream, inference sits around 12–18 fps, which is sufficient for retail analytics (people move slowly). Detections are filtered by a minimum confidence of 0.25 to prevent background objects triggering false events.

`detect.py` also runs **ByteTrack** (through Ultralytics' `model.track()`), a multi-object tracking algorithm that matches in two stages: high-confidence detections are matched to existing tracks first, then low-confidence ones are matched to the tracks left over. This helps a person briefly obscured by a shelf keep the same track ID.

`tracker.py` gives each ByteTrack ID a stable `visitor_id`. It also maintains an exited-visitor pool for re-entry matching; once a prior visitor is matched, that exited record is consumed so multiple new tracks cannot attach to the same visitor.

`detect.py` maintains per-visitor state keyed on the `visitor_id`. It splits each camera's frame into four quadrants and assigns them to the zones listed for that camera in the store's layout file (`store_layout.json` for STORE_BLR_002, `store1_layout.json` for STORE_1, `store2_layout.json` for STORE_2), then emits typed events through `emit.py`. Each pipeline launcher (`run.sh`, `run_store1.sh`, `run_store2.sh`) passes the right `--store-id` and `--layout` to `detect.py`.
- **ENTRY** — a new visitor is seen for the first time on an entry camera
- **ZONE_ENTER / ZONE_DWELL / ZONE_EXIT** — centroid enters/lingers in/leaves a zone; dwell is emitted every 30 seconds and once more on leaving. Entering the billing zone emits `BILLING_QUEUE_JOIN` instead of `ZONE_ENTER`
- **BILLING_QUEUE_JOIN / BILLING_QUEUE_ABANDON** — visitor reaches the billing zone; abandon if the pipeline has not seen them leave the zone within 10 minutes (it does not check POS data)
- **EXIT** — centroid crosses the store boundary outward
- **REENTRY** — a new track whose colour histogram matches a visitor who exited or was lost in the last 30 minutes (handled by the exited-visitor pool in `tracker.py`)

### Event stream

`detect.py` POSTs its events to `/events/ingest` in batches of 100 once a clip is finished. `ingest_events.py` replays saved event files in batches of 500, the most the API accepts per request. Batching amortises HTTP round-trip overhead. Each event carries a UUID v4 `event_id` generated at emit time; the API deduplicates on this key, so sending the same event file again does not inflate metrics. Running `detect.py` again on the same clip creates new IDs, so those events are stored a second time. Each event also carries `confidence` plus review metadata: `review_required`, `review_flags`, `confidence_bucket`, and optional reasons such as `LOW_DETECTION_CONFIDENCE`, `AMBIGUOUS_REENTRY_MATCH`, or `STAFF_FAST_MULTI_ZONE_SWEEP`.

### Intelligence API (`app/`)

The FastAPI backend is structured around five thin computation modules (`metrics.py`, `funnel.py`, `heatmap.py`, `anomalies.py`, `health.py`) each given an `AsyncSession` that they only read from. Shared business semantics live in `analytics.py`, so visitor base, conversion correlation, replay reference time, and current queue state are not reimplemented differently per endpoint. All writes go through `ingestion.py`.

Store ID normalisation (`normalize_store_id`) uses `_ALIAS_MAP` — a dictionary that maps every known alias to its canonical store ID. This covers `ST1008 → STORE_BLR_002`, `ST1 → STORE_1`, `ST2 → STORE_2`, and `ST1076 → STORE_1076`, so POS records and CCTV events join correctly even when the CSV uses a different identifier than the camera system. Any store ID not present in the alias map is accepted as-is once its first event is ingested, so new stores require no API code changes — only a new alias entry if a short alias is needed.

### Dashboard (`dashboard/`)

A single `index.html` with no build step. It polls metrics, funnel, heatmap, anomalies, and health in parallel every 10 seconds, renders the results into DOM nodes, and shows an error banner while it keeps polling if the API is unreachable. The interface is an operations console: KPI strip, conversion funnel, zone dwell heatmap, anomaly detail, and camera feed status. A store switcher dropdown at the top of the page switches the active store for the metrics, funnel, heatmap, and anomalies calls live, enabling operators to compare STORE_BLR_002, STORE_1, and STORE_2 without reloading the page. The health call always asks for the default store, STORE_BLR_002, so camera feed status does not follow the switcher.

## Data flow (end-to-end)

```
CCTV frame (any of 3 stores)
  → detect.py (YOLOv8n inference + ByteTrack, store-specific layout file)
  → tracker.py (map track IDs to stable visitor_id, match re-entries)
  → emit.py    (build events with event_id, store_id and review flags)
  → POST /events/ingest  (JSON batch)
  → ingestion.py (_ALIAS_MAP normalises store_id, dedup on event_id,
                  write EventRow + update VisitorSession)
  → SQLite  (all stores share one DB, partitioned by store_id)
  → GET /stores/{STORE_BLR_002 | STORE_1 | STORE_2}/metrics
         (aggregate EventRow + pos_transactions for that store)
  → dashboard (store switcher selects the store for every call except /health)
```

POS data flows separately: the CSV is loaded into `pos_transactions` on API startup. The shared analytics layer joins CCTV-derived billing-zone events against POS timestamps to compute conversion rate. For compressed replay clips with no direct timestamp overlap, same-day POS orders are capped by observed billing-queue visitors.

## Edge case handling

**Re-entry.** `VisitorTracker` maintains a recently exited pool keyed by appearance features from the person crop. When a visitor is detected after their EXIT, the tracker reports a re-entry and `detect.py` emits `REENTRY` rather than `ENTRY` if the feature similarity clears the match threshold. The matched exited record is removed immediately, preventing duplicate re-entry assignment. Matches below the stricter review threshold are accepted but tagged `AMBIGUOUS_REENTRY_MATCH` for audit. On the API side, `unique_visitors` counts distinct `visitor_id`s, so a re-entry is not counted twice. `_upsert_visitor_session` also keeps a single `VisitorSession` row per visitor and store.

**Staff exclusion.** The pipeline applies multiple heuristics: long sessions, high zone-crossing rate, and a fast multi-zone sweep rule where three distinct zones within 90 seconds marks a visitor as staff-like. Staff events are still emitted for audit, but the `is_staff` flag excludes them from the visitor, conversion, funnel, and queue depth numbers, and review metadata records the staff reason. The heatmap, average dwell, and abandonment rate do not filter on the flag yet, and events emitted before a visitor is flagged still count.

**Group entry.** The detector operates at the bounding-box level. Three people entering together produce three separate detections, each assigned a unique ByteTrack ID and therefore a unique `visitor_id`. No merging occurs: each member gets their own `ENTRY`. This is intentional: each person is an independent shopping decision. A `GROUP_ENTRY` event listing the members is also emitted for every processed frame in which they stay close together; this does not inflate visitor counts, which use distinct `visitor_id`s.

**Occlusion.** ByteTrack's second matching stage uses low-confidence detections to help a track survive brief occlusion. When a person is not detected at all, ByteTrack marks the track `lost` and keeps it for 30 processed frames, about 5 to 6 seconds at 25 to 30 fps with the default `--sample-every 5`. If it matches the person again in that time, they keep the same track ID and `visitor_id`. `detect.py` releases a visitor who has not been seen for 15 seconds into the exited-visitor pool, where a later colour-histogram match counts as a re-entry. Confidence degrades gracefully: detections between 0.25 and 0.40 are emitted with their actual confidence value and `LOW_DETECTION_CONFIDENCE` review flags rather than being suppressed, so the API has full information to decide how to weight them.

**Stale camera feed.** The `/health` endpoint computes `lag_seconds` per camera as `reference_now - max(event.timestamp)`, where `reference_now` is the latest event timestamp for the store. For live streams this is effectively wall-clock time while at least one camera is still sending events; for historical replay data it prevents false stale-feed alarms caused by running April data on a later date.

**Corrupted dwell guardrail.** Earlier event generation can produce impossible dwell values if real wall-clock time is mixed with frame timestamps. The pipeline now computes final dwell from frame time, and API aggregations ignore dwell rows above one hour so legacy bad rows cannot dominate heatmap or metrics output.

## Key Design Decisions

**1. Event schema: why session_seq exists.** The initial schema had no way to distinguish "visitor browsed twice" from a tracker glitch — both look like two event sequences for the same `visitor_id`. Adding a monotonic `session_seq` that starts at 0 and goes up by one on each `REENTRY` solves this at query time: filtering on `session_seq = 0` keeps only the first visit, without a complex window function. The current funnel does not need it, because it counts distinct `visitor_id`s per stage. It also makes tracker gaps visible: a visitor whose `session_seq` climbs quickly was probably lost and re-matched many times, not walking in and out of the store. Some events do not set it yet: `ZONE_EXIT`, `GROUP_ENTRY`, `BILLING_QUEUE_ABANDON`, group `ENTRY` events, and the last `ZONE_DWELL` on leaving a zone always carry 0.

**2. Anomaly detection thresholds.** The 2× multiplier for `BILLING_QUEUE_SPIKE` (billing joins in the last hour against the 7-day hourly average) and the 50% drop for `CONVERSION_DROP` are conservative starting points derived from retail analytics norms. A queue twice the rolling average is operationally significant; a 50% conversion swing in a single day is hard to explain by noise. In a production deployment these would be calibrated per store using historical p95 values. The current approach recomputes the 7-day rolling average on every request; a `daily_stats` table would be the right optimisation at scale, but adds schema complexity not justified for three stores.

**3. Persistence boundary isolated to one module.** All database access goes through `database.py` (session factory) and the ORM models. The five analytics modules receive an injected `AsyncSession` and know nothing about the underlying engine. If the system were extended to PostgreSQL or TimescaleDB, most of the change would stay in `database.py`: `DATABASE_URL`, the driver, and the SQLite-only connect options. Two things outside it would also need changes: the timezone-aware timestamps that `ingestion.py` writes (the columns have no time zone) and the same-day POS date comparison in `analytics.py`. The rest of the query code in `metrics.py`, `funnel.py`, etc. should carry over.

## AI-Assisted Decisions

Three places where an LLM shaped how I built this system, and what I actually did with the suggestion.

**1. Re-entry matching: IoU vs. histogram features — I overrode the AI suggestion**

When I asked Claude how to detect re-entry across frames, it suggested comparing bounding-box IoU between the last known position of an exited visitor and the new detection. The reasoning was reasonable: if someone steps out briefly and comes back through the same door, their bounding box at re-entry will overlap in pixel space with where they exited.

I didn't use this. IoU is a spatial overlap metric, not an identity metric. It tells you where a box is, not who is in it. It breaks the moment someone re-enters from a slightly different angle, or from a second entrance, or after other people have moved through the same pixel region. A customer who exits, checks their phone outside, and walks back in ten seconds later would generate a false ENTRY because the IoU match would fail. I went with HSV colour histogram features extracted from the person crop, matched via cosine similarity. Histograms survive moderate angle and lighting changes, which is realistic for a retail doorway, and the exited-visitor pool has a TTL so old entries don't cause phantom matches.

**2. Event schema structure: flat vs. metadata wrapper — I partially agreed**

My first prompt asked Claude to design the event schema. It returned a completely flat structure — all fields at the top level, including `queue_depth`, `sku_zone`, and `session_seq` directly on the event object. The argument was SQL simplicity: flat JSON is easier to query without JSON extraction functions.

I agreed that simplicity matters but disagreed on `queue_depth` and `sku_zone`. These fields are only meaningful for `BILLING_QUEUE_JOIN` events — putting them at the top level means every `ENTRY` and `ZONE_DWELL` carries null fields that serve no purpose. I kept the `metadata` wrapper for billing-specific and review-specific fields to keep them out of the top level. I did take one thing from the AI: it pointed out I'd originally named the ordinal field `visit_seq`, which becomes confusing with re-entries. It suggested `session_seq` as more precise. That name is in the final schema.

**3. Reference time for replay analytics: wall-clock vs. data-anchored — I agreed after pushing back**

My first version of `analytics.py` used `datetime.utcnow()` everywhere. Claude flagged this: the footage is from April 2026, but the API runs in June. Every "today" window would be empty, every camera would appear stale, and the dashboard would show zeroes for a store with hundreds of real ingested events.

My initial instinct was to add a `REPLAY_MODE` env variable that switches between wall-clock and event-anchored time. Claude said that was overengineering it — deriving reference time from the latest event timestamp in the DB works for both replay and live feeds without any config, and it's self-calibrating (live streams have latest event ≈ now anyway). I resisted briefly because it felt like the system was "lying" about the current time. But the alternative — requiring every reviewer to set an env variable before the dashboard shows anything — was clearly worse. The current `get_reference_now()` in `analytics.py` is what the AI suggested, and it was the right call.
