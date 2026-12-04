import os
from pathlib import Path

import pytest

from commerce_intelligence.producer.topics import bootstrap_servers, ensure_topics, topic_specs

ROOT = Path(__file__).resolve().parents[2]
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.getenv("COMMERCE_TEST_KAFKA") != "1", reason="local Kafka opt-in"),
]


def test_real_topics_and_idempotent_provisioning():
    servers = bootstrap_servers(ROOT)
    for qa in (False, True):
        expected = topic_specs(ROOT, qa)
        assert ensure_topics(ROOT, servers, qa) == expected
        assert ensure_topics(ROOT, servers, qa) == expected
