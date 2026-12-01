"""Запускает локальный брокер Kafka 3.7.2 в режиме KRaft на 127.0.0.1."""

import argparse
import os
import subprocess
from pathlib import Path


def main():
    runtime = Path(__file__).resolve().parents[1] / ".runtime"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-home", type=Path, default=runtime / "kafka_2.13-3.7.2")
    args = parser.parse_args()
    libraries = args.kafka_home.resolve() / "libs"
    if not (libraries / "kafka_2.13-3.7.2.jar").is_file():
        parser.error("Extract Kafka 3.7.2 under .runtime or pass --kafka-home.")

    java_home = os.environ.get("JAVA_HOME")
    java = str(Path(java_home) / "bin" / "java") if java_home else "java"
    classpath = str(libraries / "*")
    storage = runtime / "kafka-logs"
    config = runtime / "kafka-local.properties"
    runtime.mkdir(exist_ok=True)
    config.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs={storage.as_posix()}
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
""", encoding="utf-8")

    if not (storage / "meta.properties").exists():
        command = [java, "-cp", classpath, "kafka.tools.StorageTool"]
        cluster = subprocess.check_output([*command, "random-uuid"], text=True).strip()
        subprocess.run([*command, "format", "-t", cluster, "-c", str(config)], check=True)
    subprocess.run([java, "-Xms128m", "-Xmx384m", "-cp", classpath, "kafka.Kafka", str(config)],
                   check=True)


if __name__ == "__main__":
    main()
