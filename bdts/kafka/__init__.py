"""
Canonical Layer 3: Message Bus (Kafka).
"""

from bdts.kafka.key_builder import KafkaKeyBuilder
from bdts.kafka.producer import (
    ConfluentKafkaProducer,
    InMemoryProducer,
    MessageProducer,
    ProducerRecord,
    PublishError,
)
from bdts.kafka.publisher import PublishSummary, ValidatedMarketPublisher
from bdts.kafka.topic_mapper import KafkaTopicMapper

__all__ = [
    "MessageProducer",
    "ProducerRecord",
    "PublishError",
    "InMemoryProducer",
    "ConfluentKafkaProducer",
    "KafkaKeyBuilder",
    "KafkaTopicMapper",
    "ValidatedMarketPublisher",
    "PublishSummary",
]
