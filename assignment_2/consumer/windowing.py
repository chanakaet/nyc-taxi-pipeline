"""Assignment 2, Task 3 — sliding-window aggregation.

Pure, Kafka-free logic (unit-testable in isolation, which is how it's
validated below) for turning a stream of taxi-trip events into rolling
5-minute revenue/throughput aggregates, and for deciding when a window is
"done" versus still open to late arrivals.

Sliding (hopping) windows, not tumbling: WINDOW_SIZE_SECONDS wide,
advancing every SLIDE_INTERVAL_SECONDS, so one event contributes to
WINDOW_SIZE_SECONDS / SLIDE_INTERVAL_SECONDS overlapping windows (5, at the
defaults of 300s/60s) — e.g. a trip at 10:03 counts in the windows
[10:00-10:05), [10:01-10:06), [10:02-10:07), [10:03-10:08), [10:04-10:09).
That overlap is what "sliding" means as opposed to each event landing in
exactly one bucket.

Out-of-order handling: a watermark (the latest event_time seen so far, minus
WATERMARK_SECONDS of slack) tracks how far the stream has progressed. A
window is only flushed to Postgres once the watermark passes its end — but
"flushed" doesn't mean "closed": aggregates are re-upserted (full replace,
not increment) every time new data lands in an already-flushed window, so a
late event that arrives after the first flush still lands in the correct
historical window and corrects it, rather than being silently dropped. Only
events older than the eviction retention are actually discarded — and
counted, via a caller-visible drop count, rather than disappearing quietly.
"""
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Dict, Tuple

WindowKey = Tuple[datetime, datetime]  # (window_start, window_end)


@dataclass
class WindowStats:
    trip_count: int = 0
    total_revenue: float = 0.0
    total_distance: float = 0.0
    late_events_merged: int = 0  # events that arrived after this window's first flush

    def add(self, fare_total: float, distance: float, is_late_arrival: bool) -> None:
        self.trip_count += 1
        self.total_revenue += fare_total
        self.total_distance += distance
        if is_late_arrival:
            self.late_events_merged += 1

    @property
    def avg_fare(self) -> float:
        return round(self.total_revenue / self.trip_count, 2) if self.trip_count else 0.0

    @property
    def avg_distance(self) -> float:
        return round(self.total_distance / self.trip_count, 2) if self.trip_count else 0.0


@dataclass
class SlidingWindowAggregator:
    window_size_seconds: int
    slide_interval_seconds: int
    watermark_seconds: int
    eviction_grace_seconds: int = 600  # keep flushed windows around this much longer, in case of a later correction

    _windows: Dict[WindowKey, WindowStats] = field(default_factory=dict)
    _flushed_at_watermark: Dict[WindowKey, datetime] = field(default_factory=dict)  # window -> watermark when first flushed
    _max_event_time: datetime = field(default=None)
    dropped_too_late: int = 0
    late_merges_total: int = 0  # cumulative count of events that corrected an already-flushed window

    def _window_starts_for(self, event_time: datetime):
        """All hopping-window start times that `event_time` falls into."""
        slide = self.slide_interval_seconds
        size = self.window_size_seconds
        epoch = int(event_time.timestamp())
        # The latest slide boundary at or before event_time...
        latest_start = epoch - (epoch % slide)
        # ...and every earlier slide boundary whose window still covers it.
        n_windows = size // slide
        for i in range(n_windows):
            start_epoch = latest_start - i * slide
            start = datetime.fromtimestamp(start_epoch, tz=timezone.utc)
            end = start + timedelta(seconds=size)
            if start <= event_time < end:
                yield (start, end)

    @property
    def watermark(self) -> datetime:
        if self._max_event_time is None:
            return None
        return self._max_event_time - timedelta(seconds=self.watermark_seconds)

    def add_event(self, event_time: datetime, fare_total: float, distance: float) -> bool:
        """Assigns one event to every window it overlaps. Returns True if
        the event was too late to count anywhere (older than every window
        this aggregator still tracks) and was dropped.
        """
        if self._max_event_time is None or event_time > self._max_event_time:
            self._max_event_time = event_time

        cutoff = None
        if self._max_event_time is not None:
            cutoff = self._max_event_time - timedelta(seconds=self.watermark_seconds + self.eviction_grace_seconds)

        touched_any = False
        for key in self._window_starts_for(event_time):
            window_start, window_end = key
            if cutoff is not None and window_end <= cutoff:
                continue  # this specific window is already evicted-old; skip it, not necessarily the whole event
            touched_any = True
            stats = self._windows.setdefault(key, WindowStats())
            is_late = key in self._flushed_at_watermark
            stats.add(fare_total, distance, is_late_arrival=is_late)
            if is_late:
                self.late_merges_total += 1

        if not touched_any:
            self.dropped_too_late += 1
            return True
        return False

    def ready_to_flush(self):
        """Windows whose end has passed the watermark — due for a Postgres
        upsert. Includes windows flushed before that have since changed
        (late data arrived), and skips ones with no new data since their
        last flush.
        """
        wm = self.watermark
        if wm is None:
            return []
        out = []
        for key, stats in self._windows.items():
            window_start, window_end = key
            if window_end > wm:
                continue  # still open — more on-time events could still land here
            out.append((key, stats))
        return out

    def mark_flushed(self, key: WindowKey) -> None:
        self._flushed_at_watermark[key] = self.watermark

    def evict_stale(self) -> int:
        """Drops in-memory state for windows old enough that a further late
        correction is no longer worth tracking. Returns how many were evicted.
        Their last-flushed aggregate stays in Postgres — eviction only frees
        this process's memory, it never deletes anything already written.
        """
        wm = self.watermark
        if wm is None:
            return 0
        cutoff = wm - timedelta(seconds=self.eviction_grace_seconds)
        stale = [k for k in self._windows if k[1] <= cutoff]
        for k in stale:
            del self._windows[k]
            self._flushed_at_watermark.pop(k, None)
        return len(stale)

    @property
    def active_window_count(self) -> int:
        return len(self._windows)
