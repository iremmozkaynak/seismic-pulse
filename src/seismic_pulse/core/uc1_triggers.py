from dataclasses import dataclass, field
from typing import Any

from seismohelpers import (
    TRIGGER_OFF,
    TRIGGER_ON,
    SosState,
    StaLtaState,
    bandpass,
    bandpass_init,
    counts_to_velocity,
    recursive_stalta,
    stalta_init,
    triggers,
)


def triggers_with_thresholds(
    ratios,
    state: StaLtaState,
    first_sample_ms: int,
    fs: float = 100.0,
    trigger_on_ratio: float = TRIGGER_ON,
    trigger_off_ratio: float = TRIGGER_OFF,
):
    """Turn STA/LTA ratios into TRIGGER_ON/OFF events with configurable thresholds.

    For the reference thresholds (4.0 / 1.5) this delegates to the course
    helper ``seismohelpers.triggers`` so v1 behaviour is byte-for-byte the
    reference method.  v2 reprocessing (experiment 3) passes a different
    ``trigger_on_ratio`` (e.g. 3.5); the detection loop below is the same as
    the reference helper with the two constants replaced by arguments.
    """
    if trigger_on_ratio <= 0:
        raise ValueError("trigger_on_ratio must be positive")
    if trigger_off_ratio < 0 or trigger_off_ratio >= trigger_on_ratio:
        raise ValueError("trigger_off_ratio must be in [0, trigger_on_ratio)")
    if (
        float(trigger_on_ratio) == float(TRIGGER_ON)
        and float(trigger_off_ratio) == float(TRIGGER_OFF)
    ):
        return triggers(ratios, state, first_sample_ms, fs)

    events = []
    dt = 1000.0 / fs
    for i, r in enumerate(ratios):
        t = first_sample_ms + int(round(i * dt))
        if not state.on and r > trigger_on_ratio:
            state.on = True
            events.append(("TRIGGER_ON", t, r))
        elif state.on and r < trigger_off_ratio:
            state.on = False
            events.append(("TRIGGER_OFF", t, r))
    return events


@dataclass
class ChannelState:
    """Serializable processing state for one seismic station channel."""

    seed_id: str
    sensitivity: float

    # Persistent DSP states
    bandpass_state: SosState = field(default_factory=bandpass_init)
    stalta_state: StaLtaState = field(default_factory=stalta_init)

    # Event-time buffering and ordering
    pending_chunks: list[dict[str, Any]] = field(default_factory=list)
    seen_starts: set[int] = field(default_factory=set)
    max_event_time_ms: int | None = None
    watermark_ms: int | None = None
    last_sample_end_ms: float | None = None

    # Counters
    chunks_total: int = 0
    duplicates_total: int = 0
    too_late_total: int = 0
    resets_total: int = 0

    # Station health metrics
    gap_seconds_total: float = 0.0
    delay_sum_ms: int = 0
    delay_count: int = 0
    health_chunks: int = 0
    health_duplicates: int = 0
    health_too_late: int = 0
    health_gap_seconds: float = 0.0
    health_minute_ms: int | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convert the channel state into a checkpoint-friendly dictionary."""
        return {
            "seed_id": self.seed_id,
            "sensitivity": self.sensitivity,
            "bandpass_state": {"z": [list(pair) for pair in self.bandpass_state.z]},
            "stalta_state": {
                "sta": self.stalta_state.sta,
                "lta": self.stalta_state.lta,
                "n": self.stalta_state.n,
                "on": self.stalta_state.on,
            },
            "pending_chunks": self.pending_chunks,
            "seen_starts": sorted(self.seen_starts),
            "max_event_time_ms": self.max_event_time_ms,
            "watermark_ms": self.watermark_ms,
            "last_sample_end_ms": self.last_sample_end_ms,
            "chunks_total": self.chunks_total,
            "duplicates_total": self.duplicates_total,
            "too_late_total": self.too_late_total,
            "resets_total": self.resets_total,
            "gap_seconds_total": self.gap_seconds_total,
            "delay_sum_ms": self.delay_sum_ms,
            "delay_count": self.delay_count,
            "health_chunks": self.health_chunks,
            "health_duplicates": self.health_duplicates,
            "health_too_late": self.health_too_late,
            "health_gap_seconds": self.health_gap_seconds,
            "health_minute_ms": self.health_minute_ms,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ChannelState":
        """Restore a channel state from its serialized dictionary."""
        state = cls(
            seed_id=data["seed_id"],
            sensitivity=float(data["sensitivity"]),
        )

        state.bandpass_state = SosState(
            z=[list(pair) for pair in data["bandpass_state"]["z"]]
        )

        stalta = data["stalta_state"]
        state.stalta_state = StaLtaState(
            sta=float(stalta["sta"]),
            lta=float(stalta["lta"]),
            n=int(stalta["n"]),
            on=bool(stalta["on"]),
        )

        state.pending_chunks = list(data.get("pending_chunks", []))
        state.seen_starts = set(data.get("seen_starts", []))
        state.max_event_time_ms = data.get("max_event_time_ms")
        state.watermark_ms = data.get("watermark_ms")
        state.last_sample_end_ms = data.get("last_sample_end_ms")

        for name in (
            "chunks_total",
            "duplicates_total",
            "too_late_total",
            "resets_total",
            "delay_sum_ms",
            "delay_count",
            "health_chunks",
            "health_duplicates",
            "health_too_late",
        ):
            setattr(state, name, int(data.get(name, 0)))

        for name in ("gap_seconds_total", "health_gap_seconds"):
            setattr(state, name, float(data.get(name, 0.0)))

        state.health_minute_ms = data.get("health_minute_ms")

        return state


@dataclass
class Uc1Output:
    """Outputs produced while processing one or more waveform records."""

    triggers: list[dict[str, Any]] = field(default_factory=list)
    station_health: list[dict[str, Any]] = field(default_factory=list)
    late_chunks: list[dict[str, Any]] = field(default_factory=list)


class Uc1Processor:
    """Processes waveform chunks for UC1 station trigger detection."""

    def __init__(
        self,
        lateness_ms: int = 1000,
        trigger_on_ratio: float = TRIGGER_ON,
        trigger_off_ratio: float = TRIGGER_OFF,
    ):
        if lateness_ms < 0:
            raise ValueError("lateness_ms cannot be negative")
        if trigger_on_ratio <= 0:
            raise ValueError("trigger_on_ratio must be positive")
        if trigger_off_ratio < 0 or trigger_off_ratio >= trigger_on_ratio:
            raise ValueError("trigger_off_ratio must be in [0, trigger_on_ratio)")

        self.lateness_ms = lateness_ms
        self.trigger_on_ratio = float(trigger_on_ratio)
        self.trigger_off_ratio = float(trigger_off_ratio)

    @staticmethod
    def _chunk_end_ms(record: dict[str, Any]) -> float:
        """Return the exclusive event-time end of a waveform chunk."""
        sample_count = len(record["samples"])
        sampling_rate = float(record["sampling_rate"])

        if sampling_rate <= 0:
            raise ValueError("sampling_rate must be positive")

        return (
            float(record["start_event_ms"])
            + sample_count * 1000.0 / sampling_rate
        )

    @staticmethod
    def _reset_signal_state(state: ChannelState) -> None:
        """Reset persistent DSP state after a long signal gap."""
        state.bandpass_state = bandpass_init()
        state.stalta_state = stalta_init()
        state.resets_total += 1

    @staticmethod
    def _record_event_time_ms(record: dict[str, Any]) -> int:
        """Extract the event-time timestamp from a heartbeat or waveform."""
        if record.get("type") == "heartbeat":
            if "event_ms" not in record:
                raise ValueError("Heartbeat is missing event_ms")
            return int(record["event_ms"])

        if "start_event_ms" not in record:
            raise ValueError("Waveform chunk is missing start_event_ms")

        return int(record["start_event_ms"])

    def _advance_watermark(
        self,
        state: ChannelState,
        event_time_ms: int,
    ) -> None:
        """Advance the watermark using the maximum observed event time."""
        if state.max_event_time_ms is None:
            state.max_event_time_ms = event_time_ms
        else:
            state.max_event_time_ms = max(
                state.max_event_time_ms,
                event_time_ms,
            )

        if state.watermark_ms is None:
            state.watermark_ms = state.max_event_time_ms
        else:
            state.watermark_ms = max(
                state.watermark_ms,
                state.max_event_time_ms,
            )
    def _handle_heartbeat(
        self,
        state: ChannelState,
        record: dict[str, Any],
    ) -> Uc1Output:
        """Advance event time without treating heartbeat as signal data."""
        output = Uc1Output()

        event_time_ms = self._record_event_time_ms(record)
        self._advance_watermark(state, event_time_ms)

        return output

    def _is_duplicate(
        self,
        state: ChannelState,
        record: dict[str, Any],
    ) -> bool:
        """Detect duplicate waveform chunks by their start event time."""
        start_ms = int(record["start_event_ms"])

        if start_ms in state.seen_starts:
            state.duplicates_total += 1
            state.health_duplicates += 1
            return True

        state.seen_starts.add(start_ms)
        return False

    def _is_too_late(
        self,
        state: ChannelState,
        record: dict[str, Any],
    ) -> bool:
        """Check whether a chunk arrives behind already processed data."""
        if state.last_sample_end_ms is None:
            return False

        start_ms = int(record["start_event_ms"])

        if start_ms < state.last_sample_end_ms:
            state.too_late_total += 1
            state.health_too_late += 1
            return True

        return False

    def _handle_too_late(
        self,
        state: ChannelState,
        record: dict[str, Any],
        output: Uc1Output,
        run_id: str,
    ) -> None:
        """Send a too-late chunk to the side output."""
        output.late_chunks.append({
            "run_id": run_id,
            "seed_id": state.seed_id,
            "start_event_ms": int(record["start_event_ms"]),
            "end_event_ms": self._chunk_end_ms(record),
            "reason": "chunk ended before or at the watermark",
        })

    @staticmethod
    def _buffer_chunk(
        state: ChannelState,
        record: dict[str, Any],
    ) -> None:
        """Insert a waveform chunk into the pending event-time buffer."""
        state.pending_chunks.append(record)
        state.pending_chunks.sort(
            key=lambda chunk: (
                int(chunk["start_event_ms"]),
                int(chunk.get("arrival_seq", 0)),
            )
        )

    def _release_ready_chunks(
        self,
        state: ChannelState,
    ) -> list[dict[str, Any]]:
        """Release chunks after their allowed lateness period."""
        ready = []

        while state.pending_chunks:
            record = state.pending_chunks[0]
            chunk_end_ms = self._chunk_end_ms(record)

            if (
                state.watermark_ms is None
                or chunk_end_ms + self.lateness_ms > state.watermark_ms
            ):
                break

            ready.append(state.pending_chunks.pop(0))

        return ready

    def _process_chunk(
        self,
        state: ChannelState,
        record: dict[str, Any],
        run_id: str,
    ) -> Uc1Output:
        """Convert, filter and detect triggers in one ordered waveform chunk."""
        output = Uc1Output()

        start_ms = int(record["start_event_ms"])
        sampling_rate = float(record["sampling_rate"])
        samples = record["samples"]

        # Detect gaps between consecutive waveform chunks.
        if state.last_sample_end_ms is not None:
            gap_ms = start_ms - state.last_sample_end_ms

            if gap_ms > 1000:
                gap_seconds = gap_ms / 1000.0
                state.gap_seconds_total += gap_seconds
                state.health_gap_seconds += gap_seconds
                self._reset_signal_state(state)

        # Convert raw counts to ground velocity (m/s).
        velocity = counts_to_velocity(
            samples,
            state.sensitivity,
        )

        # Apply the persistent band-pass filter.
        filtered = bandpass(
            velocity,
            state.bandpass_state,
        )

        # Calculate recursive STA/LTA ratios.
        ratios = recursive_stalta(
            filtered,
            state.stalta_state,
            fs=sampling_rate,
        )

        # Convert threshold crossings into trigger events.
        detected = triggers_with_thresholds(
            ratios,
            state.stalta_state,
            first_sample_ms=start_ms,
            fs=sampling_rate,
            trigger_on_ratio=self.trigger_on_ratio,
            trigger_off_ratio=self.trigger_off_ratio,
        )

        for kind, time_ms, ratio in detected:
            output.triggers.append({
                "run_id": run_id,
                "seed_id": state.seed_id,
                "kind": kind,
                "time_ms": int(time_ms),
                "trigger_event_ms": int(time_ms),
                "peak_ratio": float(ratio),
            })

        # Update chunk and timing state.
        state.chunks_total += 1
        state.health_chunks += 1
        state.last_sample_end_ms = self._chunk_end_ms(record)

        return output

    def _emit_health_record(
        self,
        state: ChannelState,
        run_id: str,
    ) -> dict[str, Any]:
        """Create a station health record for the current minute."""
        return {
            "run_id": run_id,
            "seed_id": state.seed_id,
            "minute_event_ms": state.health_minute_ms,
            "chunks": state.health_chunks,
            "duplicates": state.health_duplicates,
            "chunks_too_late": state.health_too_late,
            "gap_seconds": state.health_gap_seconds,
            "mean_delay_ms": (
                state.delay_sum_ms // state.delay_count
                if state.delay_count > 0
                else 0
            ),
        }

    def _advance_health_minute(
        self,
        state: ChannelState,
        event_time_ms: int,
        run_id: str,
        output: Uc1Output,
    ) -> None:
        """Emit health records when event time moves into a new minute."""
        minute_ms = (event_time_ms // 60000) * 60000

        if state.health_minute_ms is None:
            state.health_minute_ms = minute_ms
            return

        if minute_ms <= state.health_minute_ms:
            return

        while state.health_minute_ms < minute_ms:
            output.station_health.append(
                self._emit_health_record(state, run_id)
            )

            state.health_chunks = 0
            state.health_duplicates = 0
            state.health_too_late = 0
            state.health_gap_seconds = 0.0
            state.delay_sum_ms = 0
            state.delay_count = 0

            state.health_minute_ms += 60000

    def process_record(
        self,
        state: ChannelState,
        record: dict[str, Any],
        run_id: str,
    ) -> Uc1Output:
        """Process one heartbeat or waveform record."""
        output = Uc1Output()

        event_time_ms = self._record_event_time_ms(record)
        self._advance_health_minute(
            state, event_time_ms, run_id, output
        )

        # Heartbeats advance event time but never enter signal processing.
        if record.get("type") == "heartbeat":
            self._handle_heartbeat(state, record)
        else:
            # Ignore duplicate chunks.
            if self._is_duplicate(state, record):
                return output

            # Drop chunks that arrived after their event-time deadline.
            if self._is_too_late(state, record):
                self._handle_too_late(
                    state, record, output, run_id
                )
                return output

            # Advance the watermark and buffer the waveform.
            self._advance_watermark(
            state,
            int(self._chunk_end_ms(record)),
        )
            self._buffer_chunk(state, record)

        # Process all chunks that are now ready.
        for chunk in self._release_ready_chunks(state):
            chunk_output = self._process_chunk(
                state, chunk, run_id
            )
            output.triggers.extend(chunk_output.triggers)
            output.station_health.extend(chunk_output.station_health)
            output.late_chunks.extend(chunk_output.late_chunks)

        return output


    def flush(
        self,
        state: ChannelState,
        run_id: str,
    ) -> Uc1Output:
        """Process remaining chunks and emit the final health record."""
        output = Uc1Output()

        # Process all remaining buffered chunks.
        for chunk in state.pending_chunks:
            chunk_output = self._process_chunk(
                state, chunk, run_id
            )
            output.triggers.extend(chunk_output.triggers)
            output.station_health.extend(
                chunk_output.station_health
            )
            output.late_chunks.extend(chunk_output.late_chunks)

        state.pending_chunks.clear()

        # Emit the final station health record.
        if state.health_minute_ms is not None:
            output.station_health.append(
                self._emit_health_record(state, run_id)
            )

            state.health_chunks = 0
            state.health_duplicates = 0
            state.health_too_late = 0
            state.health_gap_seconds = 0.0
            state.delay_sum_ms = 0
            state.delay_count = 0
            state.health_minute_ms = None

        return output
