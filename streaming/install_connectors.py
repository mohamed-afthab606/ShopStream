"""Install the Spark Kafka connector and dependencies from Maven Central."""
import hashlib
from pathlib import Path
from urllib.request import urlopen

ARTIFACTS = [
    ("org/apache/spark", "spark-sql-kafka-0-10_2.12", "3.5.5"),
    ("org/apache/spark", "spark-token-provider-kafka-0-10_2.12", "3.5.5"),
    ("org/apache/kafka", "kafka-clients", "3.4.1"),
    ("org/apache/commons", "commons-pool2", "2.11.1"),
]

for group, name, version in ARTIFACTS:
    filename = f"{name}-{version}.jar"
    url = f"https://repo.maven.apache.org/maven2/{group}/{name}/{version}/{filename}"
    with urlopen(url, timeout=60) as response:
        data = response.read()
    with urlopen(url + ".sha1", timeout=60) as response:
        expected = response.read().decode().strip().split()[0]
    if hashlib.sha1(data).hexdigest() != expected:
        raise RuntimeError(f"Checksum mismatch for {filename}")
    (Path("/opt/spark/jars") / filename).write_bytes(data)
