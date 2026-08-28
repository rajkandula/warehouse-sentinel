"""Cloud Pub/Sub queue for multi-instance deployments.

Redelivery is expected and safe: `Store.claim_task` refuses to hand back an
already-completed table, so at-least-once delivery cannot cause duplicate work
or duplicate findings.
"""
from __future__ import annotations

import json
from typing import Iterator

from ..config import settings
from ..telemetry import log
from .base import TaskQueue


class PubSubQueue(TaskQueue):
    def __init__(self, project: str | None = None, topic: str | None = None,
                 subscription: str | None = None) -> None:
        from google.cloud import pubsub_v1

        self.project = project or settings.project
        if not self.project:
            raise ValueError("GOOGLE_CLOUD_PROJECT is required for the Pub/Sub queue")
        self._pubsub = pubsub_v1
        self._publisher = pubsub_v1.PublisherClient()
        self._subscriber = pubsub_v1.SubscriberClient()
        self._topic_path = self._publisher.topic_path(self.project, topic or settings.pubsub_topic)
        self._sub_path = self._subscriber.subscription_path(
            self.project, subscription or settings.pubsub_subscription
        )

    def publish(self, job_id: str, table: str, priority: int = 50) -> None:
        payload = json.dumps({"job_id": job_id, "table": table, "priority": priority}).encode()
        self._publisher.publish(
            self._topic_path, payload, job_id=job_id, table=table, priority=str(priority)
        ).result(timeout=30)

    def consume(self, timeout: float = 30.0) -> Iterator[tuple[str, str]]:
        """Synchronous pull loop. Messages are acked only after the caller
        resumes the generator, so a crash mid-audit redelivers the table."""
        while True:
            resp = self._subscriber.pull(
                request={"subscription": self._sub_path, "max_messages": 10},
                timeout=timeout,
            )
            if not resp.received_messages:
                return
            for msg in resp.received_messages:
                try:
                    body = json.loads(msg.message.data.decode())
                    yield body["job_id"], body["table"]
                except Exception:  # noqa: BLE001
                    log().exception("malformed queue message; acking to avoid poison loop")
                finally:
                    self._subscriber.acknowledge(
                        request={"subscription": self._sub_path, "ack_ids": [msg.ack_id]}
                    )

    def close(self) -> None:
        self._subscriber.close()
