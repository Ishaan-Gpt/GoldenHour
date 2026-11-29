"""Create the Golden Hour topics (with TOPIC_PREFIX) on any Kafka you point KAFKA_* at.

On Condense you can also create them in the Kafka management portal; names are listed in the README.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from kafka.admin import KafkaAdminClient, NewTopic  # noqa: E402
from kafka.errors import TopicAlreadyExistsError  # noqa: E402

from common.kafka_io import base_config, topic  # noqa: E402

TOPICS = {"rider_telemetry": 3, "impact_candidates": 1, "incidents": 1, "ambulance_status": 1,
          "hospital_status": 1, "dispatch_orders": 1, "notifications": 1, "rider_responses": 1,
          "sim_truth": 1, "sim_commands": 1}

if __name__ == "__main__":
    admin = KafkaAdminClient(**base_config())
    existing = set(admin.list_topics())
    new = [NewTopic(topic(t), num_partitions=p, replication_factor=int(os.environ.get("REPLICATION", "1")))
           for t, p in TOPICS.items() if topic(t) not in existing]
    if new:
        try:
            admin.create_topics(new)
        except TopicAlreadyExistsError:
            pass
    print("topics:", sorted(topic(t) for t in TOPICS))
