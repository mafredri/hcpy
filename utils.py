import unicodedata
from datetime import datetime


def clean_international_text(text):
    # Normalize Unicode characters
    normalized = unicodedata.normalize("NFKD", text)
    # Remove non-ASCII characters
    ascii_text = normalized.encode("ASCII", "ignore").decode("ASCII")
    return ascii_text


# Availability levels that hc2mqtt publishes to availability_topic() for each feature.
UNAVAILABLE = "unavailable"
AVAILABLE = "available"
WRITABLE = "writable"


def availability_topic(mqtt_topic, feature_name):
    return f"{mqtt_topic}/availability/{feature_name.lower().replace('.', '_')}"


def now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")
