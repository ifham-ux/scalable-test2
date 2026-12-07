import os

# Unit tests validate instrumentation behavior without requiring a live collector.
os.environ["DISABLE_OTEL_EXPORT"] = "true"
os.environ["CONSUMER_OBSERVATIONS_FILE"] = ""
