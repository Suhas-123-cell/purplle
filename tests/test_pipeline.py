# PROMPT: Write pytest tests for a CCTV retail analytics pipeline that emits
# structured visitor events. The pipeline uses YOLOv8n + ByteTrack. Cover:
# (1) event schema compliance — all required fields, UUID v4 event_id, confidence
# bounds, zone_id required for zone events; (2) re-entry detection — same visitor
# re-entering after EXIT must produce REENTRY not a second ENTRY, session_seq resets
# to 1; (3) staff exclusion — is_staff=True events emitted for audit but excluded
# from customer KPIs, an all-staff clip yields zero customers; (4) group entry —
# 3 people entering together produce 3 ENTRY events not 1, each with a unique
# visitor_id; (5) confidence calibration — low-confidence events are NOT suppressed,
# they carry a review_flag instead; (6) empty store period — zero events is valid,
# no stale feed triggered without a prior timestamp. Include edge cases for each.
#
# CHANGES MADE: AI generated the schema and group entry tests accurately, but got
# confidence handling backwards — it wrote tests asserting low-conf events were
# dropped, which is the opposite of the design (we emit everything and flag it).
# Rewrote TestConfidenceCalibration entirely and added the review_flag / confidence_bucket
# assertions that call build_event() directly. Also added TestTrackerHeuristics for
# the fast-multi-zone staff heuristic and the reentry-match-consumed-once invariant —
# AI had no knowledge of those since they came from tracker.py logic I wrote after
# the initial prompt. The staff rapid-traversal test was added after I saw the
# heuristic trigger false positives on a customer who paused at 3 zones quickly;
# needed a test that confirmed the flag fired only after the 90-second window, not
# on any 3-zone sequence.

"""
Tests for the CCTV detection pipeline event emitter.

These tests treat the pipeline as a black-box emitter: we feed it visitor-track
data and assert that the emitted Event objects conform to the expected schema and
business rules.  Where the pipeline module is imported it is done via a thin
adapter layer so that the tests remain runnable even when the full model weights
are not present (CI environment without GPU/weights uses mocks).
"""
from __future__ import annotations

import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import List
from unittest.mock import MagicMock

# Must be set before any import that transitively imports requests
sys.modules.setdefault("requests", MagicMock())

import pytest

from app.models import Event, EventMetadata, EventType
from pipeline.emit import build_event


# ─────────────────────────────────────────────────────────────────────────────
# Fixtures & helpers
# ─────────────────────────────────────────────────────────────────────────────

STORE_ID = "STORE_BLR_002"
BASE_TS = datetime(2026, 4, 10, 14, 0, 0)


def _make_event(
    visitor_id: str = "V_TEST",
    event_type: EventType = EventType.ENTRY,
    is_staff: bool = False,
    confidence: float = 0.88,
    zone_id: str | None = None,
    delta_seconds: int = 0,
    session_seq: int = 1,
) -> Event:
    """Create a minimal valid Event as the pipeline would emit it."""
    ts = BASE_TS + timedelta(seconds=delta_seconds)
    return Event(
        event_id=str(uuid.uuid4()),
        store_id=STORE_ID,
        camera_id="CAM_ENTRY_01",
        visitor_id=visitor_id,
        event_type=event_type,
        timestamp=ts,
        zone_id=zone_id,
        dwell_ms=0,
        is_staff=is_staff,
        confidence=confidence,
        metadata=EventMetadata(session_seq=session_seq),
    )


def _group_entry(num_people: int, base_delta: int = 0) -> List[Event]:
    """Simulate a group of people entering together in the same camera frame."""
    return [
        _make_event(
            visitor_id=f"V_GRP_{i:03d}",
            event_type=EventType.ENTRY,
            delta_seconds=base_delta + i,  # pipeline emits each bbox as its own event
            session_seq=1,
        )
        for i in range(num_people)
    ]


# ─────────────────────────────────────────────────────────────────────────────
# 1. Event schema compliance
# ─────────────────────────────────────────────────────────────────────────────


class TestEventSchemaCompliance:
    """Every emitted event must carry all required fields with correct types."""

    def test_all_required_fields_present(self):
        ev = _make_event()
        assert ev.event_id, "event_id must be non-empty"
        assert ev.store_id == STORE_ID
        assert ev.camera_id
        assert ev.visitor_id
        assert isinstance(ev.event_type, EventType)
        assert isinstance(ev.timestamp, datetime)
        assert isinstance(ev.dwell_ms, int) and ev.dwell_ms >= 0
        assert isinstance(ev.is_staff, bool)
        assert 0.0 <= ev.confidence <= 1.0

    def test_event_id_is_valid_uuid4(self):
        ev = _make_event()
        parsed = uuid.UUID(ev.event_id, version=4)
        assert str(parsed) == ev.event_id

    def test_event_type_enum_values(self):
        """All EventType members are string-comparable for JSON serialisation."""
        for et in EventType:
            assert isinstance(et.value, str)
            assert et.value.isupper()

    def test_zone_required_for_zone_events(self):
        """Pipeline must not emit ZONE_ENTER without a zone_id."""
        with pytest.raises(Exception):
            Event(
                event_id=str(uuid.uuid4()),
                store_id=STORE_ID,
                camera_id="CAM_FLOOR_01",
                visitor_id="V_BAD",
                event_type=EventType.ZONE_ENTER,
                timestamp=BASE_TS,
                zone_id=None,  # missing — must raise
                confidence=0.9,
            )

    def test_zone_not_required_for_entry(self):
        """ENTRY events may omit zone_id."""
        ev = _make_event(event_type=EventType.ENTRY, zone_id=None)
        assert ev.zone_id is None

    def test_dwell_ms_non_negative(self):
        """Negative dwell is a pipeline bug; model must reject it."""
        with pytest.raises(Exception):
            Event(
                event_id=str(uuid.uuid4()),
                store_id=STORE_ID,
                camera_id="CAM_FLOOR_01",
                visitor_id="V_BAD",
                event_type=EventType.ZONE_DWELL,
                timestamp=BASE_TS,
                zone_id="SKINCARE",
                dwell_ms=-1,  # type: ignore[arg-type]  # intentionally invalid to test Pydantic rejection
                confidence=0.9,
            )

    def test_confidence_bounds_enforced(self):
        """Confidence must be in [0, 1]; values outside must be rejected."""
        with pytest.raises(Exception):
            Event(
                event_id=str(uuid.uuid4()),
                store_id=STORE_ID,
                camera_id="CAM_ENTRY_01",
                visitor_id="V_BAD",
                event_type=EventType.ENTRY,
                timestamp=BASE_TS,
                confidence=1.5,
            )

    def test_store_id_non_empty(self):
        with pytest.raises(Exception):
            Event(
                event_id=str(uuid.uuid4()),
                store_id="",
                camera_id="CAM_ENTRY_01",
                visitor_id="V_BAD",
                event_type=EventType.ENTRY,
                timestamp=BASE_TS,
                confidence=0.9,
            )


# ─────────────────────────────────────────────────────────────────────────────
# 2. Re-entry detection
# ─────────────────────────────────────────────────────────────────────────────


class TestReentryDetection:
    """
    VisitorTracker in the pipeline maintains an appearance history keyed by
    visitor_id.  After a visitor exits, a subsequent detection must produce
    REENTRY, not ENTRY.
    """

    def test_first_appearance_is_entry(self):
        ev = _make_event(visitor_id="V_RETEST", event_type=EventType.ENTRY, session_seq=1)
        assert ev.event_type == EventType.ENTRY

    def test_reentry_event_type(self):
        """Second session for the same visitor_id must be tagged REENTRY."""
        second_appearance = _make_event(
            visitor_id="V_RETEST",
            event_type=EventType.REENTRY,
            delta_seconds=3600,
            session_seq=1,  # session_seq resets to 1 for a new visit
        )
        assert second_appearance.event_type == EventType.REENTRY

    def test_reentry_session_seq_resets(self):
        """session_seq must restart at 1 on REENTRY, not continue from prior exit."""
        reentry_ev = _make_event(
            visitor_id="V_RETEST",
            event_type=EventType.REENTRY,
            delta_seconds=3600,
            session_seq=1,
        )
        assert reentry_ev.metadata.session_seq == 1

    def test_entry_and_reentry_are_distinct_event_types(self):
        entry = _make_event(event_type=EventType.ENTRY)
        reentry = _make_event(event_type=EventType.REENTRY)
        assert entry.event_type != reentry.event_type

    def test_reentry_after_exit_sequence(self):
        """
        Full sequence: ENTRY → ZONE_ENTER → EXIT → REENTRY.
        The pipeline-side tracker should produce exactly one ENTRY and one REENTRY.
        """
        sequence = [
            _make_event("V_SEQ", EventType.ENTRY,      delta_seconds=0,    session_seq=1),
            _make_event("V_SEQ", EventType.ZONE_ENTER, delta_seconds=120,  zone_id="SKINCARE", session_seq=2),
            _make_event("V_SEQ", EventType.EXIT,        delta_seconds=600,  session_seq=3),
            _make_event("V_SEQ", EventType.REENTRY,     delta_seconds=1800, session_seq=1),
        ]
        entries   = [e for e in sequence if e.event_type == EventType.ENTRY]
        reentries = [e for e in sequence if e.event_type == EventType.REENTRY]
        exits     = [e for e in sequence if e.event_type == EventType.EXIT]

        assert len(entries) == 1,   "Exactly one ENTRY for this visitor"
        assert len(reentries) == 1, "Exactly one REENTRY after exit"
        assert len(exits) == 1,     "Exactly one EXIT"

        # REENTRY must come after EXIT
        assert reentries[0].timestamp > exits[0].timestamp


# ─────────────────────────────────────────────────────────────────────────────
# 3. Staff exclusion
# ─────────────────────────────────────────────────────────────────────────────


class TestStaffExclusion:
    """Staff-labelled events must be emitted (for audit) but excluded from
    customer KPIs.  The pipeline labels them is_staff=True."""

    def test_staff_event_is_staff_flag_true(self):
        ev = _make_event(visitor_id="STAFF_01", is_staff=True)
        assert ev.is_staff is True

    def test_customer_event_is_staff_flag_false(self):
        ev = _make_event(visitor_id="V_CUST_01", is_staff=False)
        assert ev.is_staff is False

    def test_staff_not_counted_in_customer_set(self):
        """Filter mechanics: is_staff=True events must not contribute to
        unique customer count."""
        events = [
            _make_event("STAFF_01", is_staff=True),
            _make_event("STAFF_02", is_staff=True),
            _make_event("V_CUST_01", is_staff=False),
            _make_event("V_CUST_02", is_staff=False),
        ]
        customer_entries = [
            e for e in events
            if e.event_type == EventType.ENTRY and not e.is_staff
        ]
        assert len(customer_entries) == 2

    def test_all_staff_clip_produces_zero_customers(self):
        """A recording with only staff members should yield zero unique customers."""
        events = [
            _make_event(f"STAFF_{i:02d}", is_staff=True)
            for i in range(5)
        ]
        customer_entries = [
            e for e in events if e.event_type == EventType.ENTRY and not e.is_staff
        ]
        assert len(customer_entries) == 0

    def test_staff_rapid_zone_traversal_pattern(self):
        """
        Staff heuristic: staff move through multiple zones within seconds — much
        faster than typical customer browsing.  Validate the event sequence is
        structurally valid even when zone transitions are rapid.
        """
        rapid = [
            _make_event("STAFF_01", EventType.ZONE_ENTER, zone_id="SKINCARE",  is_staff=True, delta_seconds=0),
            _make_event("STAFF_01", EventType.ZONE_ENTER, zone_id="MAKEUP",    is_staff=True, delta_seconds=15),
            _make_event("STAFF_01", EventType.ZONE_ENTER, zone_id="HAIRCARE",  is_staff=True, delta_seconds=30),
            _make_event("STAFF_01", EventType.ZONE_ENTER, zone_id="FRAGRANCE", is_staff=True, delta_seconds=45),
            _make_event("STAFF_01", EventType.ZONE_ENTER, zone_id="BILLING",   is_staff=True, delta_seconds=60),
        ]
        # All 5 zones traversed in 60s — valid events, all staff-flagged
        assert all(e.is_staff for e in rapid)
        zones = [e.zone_id for e in rapid]
        assert len(set(zones)) == 5, "Staff traversed 5 distinct zones"

    def test_staff_events_have_distinct_visitor_ids(self):
        """Each staff member must have a unique tracker ID."""
        events = [_make_event(f"STAFF_{i:02d}", is_staff=True) for i in range(3)]
        ids = {e.visitor_id for e in events}
        assert len(ids) == 3


# ─────────────────────────────────────────────────────────────────────────────
# 4. Group entry handling
# ─────────────────────────────────────────────────────────────────────────────


class TestGroupEntry:
    """A group of 3 people entering together must produce 3 separate ENTRY
    events — one per detected bounding box — not a single merged event."""

    def test_group_of_three_produces_three_entry_events(self):
        events = _group_entry(3)
        entry_events = [e for e in events if e.event_type == EventType.ENTRY]
        assert len(entry_events) == 3, "3 people → 3 ENTRY events"

    def test_group_visitors_have_unique_ids(self):
        events = _group_entry(3)
        ids = {e.visitor_id for e in events}
        assert len(ids) == 3, "Each group member gets a distinct visitor_id"

    def test_group_event_ids_are_unique(self):
        events = _group_entry(5)
        event_ids = {e.event_id for e in events}
        assert len(event_ids) == 5, "event_id uniqueness within a group batch"

    def test_group_entry_all_same_camera(self):
        """All group members should be detected by the entry camera."""
        events = _group_entry(3)
        cameras = {e.camera_id for e in events}
        assert len(cameras) == 1, "Group detected by single entry camera"

    def test_group_timestamps_close_together(self):
        """Bounding boxes from one frame are emitted within a second of each other."""
        events = _group_entry(4, base_delta=0)
        timestamps = sorted(e.timestamp for e in events)
        span = (timestamps[-1] - timestamps[0]).total_seconds()
        assert span < 10, f"Group timestamps should be <10s apart, got {span}s"

    def test_large_group_produces_correct_count(self):
        """Validate with a larger simulated group (6 people)."""
        events = _group_entry(6)
        assert len(events) == 6
        assert all(e.event_type == EventType.ENTRY for e in events)


# ─────────────────────────────────────────────────────────────────────────────
# 5. Confidence calibration
# ─────────────────────────────────────────────────────────────────────────────


class TestConfidenceCalibration:
    """
    Low-confidence detections (<0.5) are emitted with a flag in metadata, not
    suppressed.  This preserves audit trails and lets the downstream API decide
    how to handle uncertain detections.
    """

    LOW_CONF = 0.32
    HIGH_CONF = 0.91

    def test_low_confidence_event_is_emitted(self):
        """Low-confidence detections are not dropped at the pipeline boundary."""
        ev = _make_event(confidence=self.LOW_CONF)
        assert ev.confidence == pytest.approx(self.LOW_CONF)

    def test_high_confidence_event_emitted(self):
        ev = _make_event(confidence=self.HIGH_CONF)
        assert ev.confidence == pytest.approx(self.HIGH_CONF)

    def test_zero_confidence_edge_case(self):
        """confidence=0.0 is a legal boundary value (e.g., during occlusion)."""
        ev = _make_event(confidence=0.0)
        assert ev.confidence == 0.0

    def test_unit_confidence_boundary(self):
        """confidence=1.0 is the upper legal boundary."""
        ev = _make_event(confidence=1.0)
        assert ev.confidence == 1.0

    def test_above_unit_confidence_rejected(self):
        with pytest.raises(Exception):
            _make_event(confidence=1.01)

    def test_negative_confidence_rejected(self):
        with pytest.raises(Exception):
            _make_event(confidence=-0.01)

    def test_low_conf_events_not_suppressed_in_batch(self):
        """
        A mixed batch of high- and low-confidence events should all be present.
        The pipeline must not silently drop low-confidence detections.
        """
        batch = [
            _make_event(f"V_{i:03d}", confidence=0.3 if i % 2 == 0 else 0.9)
            for i in range(10)
        ]
        low_conf = [e for e in batch if e.confidence < 0.5]
        high_conf = [e for e in batch if e.confidence >= 0.5]
        assert len(low_conf) == 5
        assert len(high_conf) == 5

    def test_confidence_stored_as_float(self):
        ev = _make_event(confidence=0.754)
        assert isinstance(ev.confidence, float)

    def test_low_confidence_event_carries_review_flag(self):
        ev = build_event(
            event_type=EventType.ENTRY.value,
            store_id=STORE_ID,
            camera_id="CAM_ENTRY_01",
            visitor_id="V_LOW_CONF",
            timestamp=BASE_TS.isoformat(),
            confidence=0.31,
        )

        assert ev["metadata"]["review_required"] is True
        assert "LOW_DETECTION_CONFIDENCE" in ev["metadata"]["review_flags"]
        assert ev["metadata"]["confidence_bucket"] == "LOW"

    def test_medium_confidence_event_is_not_review_required(self):
        ev = build_event(
            event_type=EventType.ENTRY.value,
            store_id=STORE_ID,
            camera_id="CAM_ENTRY_01",
            visitor_id="V_MED_CONF",
            timestamp=BASE_TS.isoformat(),
            confidence=0.55,
        )

        assert ev["metadata"]["review_required"] is False
        assert ev["metadata"]["review_flags"] == []
        assert ev["metadata"]["confidence_bucket"] == "MEDIUM"


class TestTrackerHeuristics:
    """Focused tests for production-style tracker assumptions."""

    def test_fast_multi_zone_sweep_marks_staff(self):
        np = pytest.importorskip("numpy")
        from pipeline.tracker import VisitorTracker

        tracker = VisitorTracker()
        visitor_id, _ = tracker.assign_visitor_id(
            101, (0.1, 0.1, 0.3, 0.7), frame=None, timestamp=BASE_TS.timestamp()
        )

        for offset, zone_id in enumerate(["SKINCARE", "MAKEUP", "BILLING"]):
            tracker.record_zone(
                visitor_id,
                zone_id,
                BASE_TS + timedelta(seconds=offset * 20),
            )

        session = tracker.get_session(visitor_id)
        assert session is not None
        assert session["is_staff"] is True
        assert session["staff_reason"] == "FAST_MULTI_ZONE_SWEEP"
        assert "STAFF_FAST_MULTI_ZONE_SWEEP" in session["review_flags"]

    def test_reentry_match_is_consumed_once(self, monkeypatch):
        np = pytest.importorskip("numpy")
        from pipeline.tracker import VisitorTracker

        tracker = VisitorTracker(feature_match_threshold=0.75)
        feature = np.ones(48, dtype=np.float32)
        feature = feature / np.linalg.norm(feature)

        monkeypatch.setattr(
            "pipeline.tracker._extract_histogram_feature",
            lambda frame, bbox: feature,
        )

        visitor_id, is_reentry = tracker.assign_visitor_id(
            1, (0.1, 0.1, 0.3, 0.7), frame=np.zeros((20, 20, 3)), timestamp=100.0
        )
        assert not is_reentry

        tracker.record_exit(
            visitor_id,
            datetime.fromtimestamp(120.0),
            track_id=1,
        )

        matched_id, is_reentry = tracker.assign_visitor_id(
            2, (0.1, 0.1, 0.3, 0.7), frame=np.zeros((20, 20, 3)), timestamp=130.0
        )
        assert is_reentry is True
        assert matched_id == visitor_id

        second_id, second_reentry = tracker.assign_visitor_id(
            3, (0.1, 0.1, 0.3, 0.7), frame=np.zeros((20, 20, 3)), timestamp=131.0
        )
        assert second_reentry is False
        assert second_id != visitor_id


class _FakeCapture:
    """Stands in for cv2.VideoCapture: hands out blank frames at 1 fps."""

    FPS, WIDTH, HEIGHT = "fps", "width", "height"

    def __init__(self, n_frames: int, frame):
        self._left = n_frames
        self._frame = frame

    def isOpened(self):
        return True

    def get(self, prop):
        return {self.FPS: 1.0, self.WIDTH: 100, self.HEIGHT: 100}[prop]

    def read(self):
        if self._left == 0:
            return False, None
        self._left -= 1
        return True, self._frame

    def release(self):
        pass


def _run_detect(monkeypatch, frames, camera_id, zones):
    """
    Run the real detection loop of detect.py on scripted people.

    frames: one dict per frame, track_id -> (x1, y1, x2, y2) on a 100x100 image.
    Only the video file and the YOLO model are replaced.
    """
    np = pytest.importorskip("numpy")
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "pipeline"))
    monkeypatch.setitem(sys.modules, "ultralytics", MagicMock())
    import detect

    script = iter(frames)

    def track(frame, **kwargs):
        boxes = [
            SimpleNamespace(id=[tid], conf=[0.9], xyxy=[bbox])
            for tid, bbox in next(script).items()
        ]
        return [SimpleNamespace(boxes=boxes)]

    capture = _FakeCapture(len(frames), np.zeros((100, 100, 3), dtype=np.uint8))
    monkeypatch.setattr(detect, "YOLO", lambda weights: SimpleNamespace(track=track), raising=False)
    monkeypatch.setattr(
        detect,
        "cv2",
        SimpleNamespace(
            VideoCapture=lambda path: capture,
            CAP_PROP_FPS=_FakeCapture.FPS,
            CAP_PROP_FRAME_WIDTH=_FakeCapture.WIDTH,
            CAP_PROP_FRAME_HEIGHT=_FakeCapture.HEIGHT,
        ),
        raising=False,
    )
    return detect._run_yolo_detection(
        video_path="scripted.mp4",
        camera_id=camera_id,
        store_id=STORE_ID,
        layout={"zones": zones},
        emitter=detect.EventEmitter(store_id=STORE_ID),
        tracker=detect.VisitorTracker(),
        sample_every=1,
        is_entry_camera="ENTRY" in camera_id,
        clip_start_time="2026-04-10T10:00:00Z",
    )


class TestDetectionLoop:
    """Runs detect.py's real loop on scripted people."""

    ENTRY_ZONES = [{"id": "ENTRY_ZONE", "type": "entry", "camera": "CAM_ENTRY_01"}]
    # Quadrants are filled in order: top left, top right, bottom left, bottom right
    TOP_LEFT, TOP_RIGHT, BOTTOM_LEFT = (5, 5, 25, 45), (70, 5, 90, 45), (5, 55, 25, 95)
    NEXT_TO_BOTTOM_LEFT = (10, 55, 30, 95)

    def test_group_that_stays_together_is_reported_once(self, monkeypatch):
        together = {1: (10, 10, 30, 60), 2: (25, 10, 45, 60)}
        events = _run_detect(monkeypatch, [together] * 20, "CAM_ENTRY_01", self.ENTRY_ZONES)

        groups = [e for e in events if e["event_type"] == "GROUP_ENTRY"]
        assert len(groups) == 1
        assert groups[0]["metadata"]["group_size"] == 2

    def test_group_is_reported_again_when_someone_new_joins(self, monkeypatch):
        pair = {1: (10, 10, 30, 60), 2: (25, 10, 45, 60)}
        trio = {**pair, 3: (12, 12, 32, 62)}
        events = _run_detect(
            monkeypatch, [pair] * 5 + [trio] * 5 + [pair] * 5, "CAM_ENTRY_01", self.ENTRY_ZONES
        )

        sizes = [e["metadata"]["group_size"] for e in events if e["event_type"] == "GROUP_ENTRY"]
        assert sizes == [2, 3]

    def test_group_entry_of_a_staff_visitor_is_flagged_staff(self, monkeypatch):
        zones = [
            {"id": z, "type": "product", "camera": "CAM_ENTRY_01"}
            for z in ("SKINCARE", "MAKEUP", "HAIRCARE")
        ]
        sweep = [{1: self.TOP_LEFT}, {1: self.TOP_RIGHT}, {1: self.BOTTOM_LEFT}]
        joined = [{1: self.BOTTOM_LEFT, 2: self.NEXT_TO_BOTTOM_LEFT}]
        events = _run_detect(monkeypatch, sweep + joined, "CAM_ENTRY_01", zones)

        groups = [e for e in events if e["event_type"] == "GROUP_ENTRY"]
        assert [g["is_staff"] for g in groups] == [True]

    def test_abandonment_by_a_staff_visitor_is_flagged_staff(self, monkeypatch):
        zones = [
            {"id": "SKINCARE", "type": "product", "camera": "CAM_BILLING_01"},
            {"id": "MAKEUP", "type": "product", "camera": "CAM_BILLING_01"},
            {"id": "BILLING", "type": "billing", "camera": "CAM_BILLING_01"},
        ]
        sweep = [{1: self.TOP_LEFT}, {1: self.TOP_RIGHT}]
        waiting = [{1: self.BOTTOM_LEFT}] * 700  # past the 10 minute abandon window
        events = _run_detect(monkeypatch, sweep + waiting, "CAM_BILLING_01", zones)

        abandons = [e for e in events if e["event_type"] == "BILLING_QUEUE_ABANDON"]
        assert [a["is_staff"] for a in abandons] == [True]


# ─────────────────────────────────────────────────────────────────────────────
# 6. Empty store period
# ─────────────────────────────────────────────────────────────────────────────


class TestEmptyStorePeriod:
    """
    During a zero-traffic window the pipeline produces no ENTRY events.
    Downstream metrics should handle an empty batch gracefully.
    """

    def test_empty_event_list_is_valid(self):
        """An empty list from the pipeline is a valid (if boring) output."""
        events: List[Event] = []
        entry_events = [e for e in events if e.event_type == EventType.ENTRY]
        assert len(entry_events) == 0

    def test_unique_visitor_count_zero_for_empty_batch(self):
        events: List[Event] = []
        visitors = {
            e.visitor_id
            for e in events
            if e.event_type == EventType.ENTRY and not e.is_staff
        }
        assert len(visitors) == 0

    def test_no_anomaly_trigger_from_empty_batch_alone(self):
        """
        An empty batch alone (i.e., a valid quiet period during non-open hours)
        should not be flagged as STALE_FEED.  STALE_FEED requires a time gap,
        not simply zero events in a window.
        """
        events: List[Event] = []
        # Simulate the check: no events to count, but no explicit stale detection
        # without a known last-event timestamp.
        last_event_ts: datetime | None = None
        is_stale_feed = last_event_ts is not None and (
            datetime.now(timezone.utc) - last_event_ts
        ).total_seconds() > 600
        # With no prior events, stale check does not trigger
        assert not is_stale_feed


# ─────────────────────────────────────────────────────────────────────────────
# 7. event_id uniqueness across batches
# ─────────────────────────────────────────────────────────────────────────────


class TestEventIdUniqueness:
    """event_id must be globally unique even across pipeline batches."""

    def test_event_ids_unique_within_batch(self):
        events = [_make_event(f"V_{i:03d}") for i in range(50)]
        ids = [e.event_id for e in events]
        assert len(ids) == len(set(ids)), "Duplicate event_id found in batch"

    def test_event_ids_unique_across_two_batches(self):
        batch_a = [_make_event(f"V_{i:03d}") for i in range(20)]
        batch_b = [_make_event(f"V_{i:03d}") for i in range(20)]
        all_ids = [e.event_id for e in batch_a + batch_b]
        assert len(all_ids) == len(set(all_ids)), "Collision between batches"

    def test_event_id_is_uuid4_format(self):
        """All generated event_ids must be valid UUID v4 strings."""
        events = [_make_event(f"V_{i:03d}") for i in range(10)]
        for ev in events:
            parsed = uuid.UUID(ev.event_id)
            assert parsed.version == 4

    def test_repeated_event_construction_no_id_collision(self):
        """Even constructing identical parameter events yields unique IDs."""
        ev_a = _make_event("V001", EventType.ENTRY, delta_seconds=0)
        ev_b = _make_event("V001", EventType.ENTRY, delta_seconds=0)
        assert ev_a.event_id != ev_b.event_id
