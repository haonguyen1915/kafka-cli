"""Message serializers."""

from kafka_cli.serializers.base import Serializer
from kafka_cli.serializers.json import JsonSerializer
from kafka_cli.serializers.string import StringSerializer

__all__ = ["Serializer", "StringSerializer", "JsonSerializer"]

# Conditional import: AvroSerializer is only available if fastavro is installed
try:
    from kafka_cli.serializers.avro import AvroSerializer

    __all__ = [*__all__, "AvroSerializer"]
except ImportError:
    pass
