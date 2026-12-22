"""Publish UC1 trigger records to the derived Kafka topic for UC2.

The UC1 job writes the ``triggers_avro`` contract table to HDFS and also
republishes every ``TRIGGER_ON`` record on ``seis.uc1.triggers`` (key
``seed_id``, Kafka timestamp ``trigger_event_ms``).  UC2 consumes that topic
together with ``seis.catalog.feed``.

Delivery is at-least-once (a failed/retried foreachBatch may publish the same
trigger twice); :class:`seismic_pulse.core.uc2_engine.Uc2Engine` deduplicates
by ``trigger_id`` so the logical state is idempotent.
"""
from __future__ import annotations

import json
from typing import Any, Iterable

DEFAULT_TRIGGER_TOPIC = "seis.uc1.triggers"
DEFAULT_TRIGGER_PARTITIONS = 3


def ensure_topic(
    bootstrap: str,
    topic: str,
    partitions: int = DEFAULT_TRIGGER_PARTITIONS,
    timeout: float = 15.0,
) -> bool:
    """Create ``topic`` if it does not exist; return True when created."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    metadata = admin.list_topics(topic, timeout=timeout)
    topic_meta = metadata.topics.get(topic)
    if topic_meta is not None and topic_meta.error is None:
        return False
    futures = admin.create_topics(
        [
            NewTopic(
                topic,
                num_partitions=int(partitions),
                replication_factor=1,
                config={"retention.ms": "-1", "max.message.bytes": "2097152"},
            )
        ]
    )
    for future in futures.values():
        try:
            future.result(timeout=timeout)
        except Exception as exc:  # topic already created by another process
            if "TOPIC_ALREADY_EXISTS" not in str(exc).upper():
                raise
    return True


def trigger_payload(row: dict[str, Any], rule_version: str) -> dict[str, Any]:
    """JSON payload written to ``seis.uc1.triggers`` for one trigger row."""
    return {
        "run_id": row.get("run_id"),
        "trigger_id": str(row["trigger_id"]),
        "seed_id": str(row["seed_id"]),
        "kind": str(row["kind"]),
        "trigger_event_ms": int(row["trigger_event_ms"]),
        "peak_ratio": (
            None if row.get("peak_ratio") is None else float(row["peak_ratio"])
        ),
        "rule_version": str(rule_version),
    }


class TriggerPublisher:
    """Small synchronous wrapper around a confluent-kafka Producer."""

    def __init__(
        self,
        bootstrap: str,
        topic: str = DEFAULT_TRIGGER_TOPIC,
        partitions: int = DEFAULT_TRIGGER_PARTITIONS,
        rule_version: str = "v1",
    ) -> None:
        ensure_topic(bootstrap, topic, partitions)
        from confluent_kafka import Producer

        self.topic = topic
        self.rule_version = rule_version
        self._errors: list[str] = []
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "linger.ms": 5,
                "compression.type": "lz4",
                "enable.idempotence": True,
                "acks": "all",
                "message.max.bytes": 2000000,
            }
        )

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self._errors.append(str(err))

    def publish(self, rows: Iterable[dict[str, Any]]) -> int:
        """Publish trigger rows and wait until they are acknowledged."""
        count = 0
        for row in rows:
            if row.get("kind") != "TRIGGER_ON":
                continue
            payload = trigger_payload(row, self.rule_version)
            value = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            key = str(row["seed_id"]).encode("utf-8")
            while True:
                try:
                    self._producer.produce(
                        self.topic,
                        key=key,
                        value=value,
                        timestamp=int(row["trigger_event_ms"]),
                        on_delivery=self._on_delivery,
                    )
                    break
                except BufferError:
                    self._producer.poll(0.5)
            count += 1
        remaining = self._producer.flush(60.0)
        if remaining:
            raise RuntimeError(
                f"{remaining} trigger messages still queued after flush"
            )
        if self._errors:
            errors = list(self._errors)
            self._errors.clear()
            raise RuntimeError(
                f"trigger publish failed for {len(errors)} message(s): {errors[0]}"
            )
        return count

    def close(self) -> None:
        try:
            self._producer.flush(10.0)
        finally:
            self._producer = None  # type: ignore[assignment]
