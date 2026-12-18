"""Run the local stream, interrupt the decision service, and record measurements."""
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from pyiceberg.exceptions import NoSuchTableError

from .catalog import catalog
from .config import ANSWERS, ANSWER_TABLE, BOOTSTRAP, MODEL_GROUP, ROOT, VACANCIES
from .prepare import prepare
from .verify import verify

LOG = ROOT / "logs"


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def prepare_topics():
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, request_timeout_ms=30000)
    try:
        for topic in (VACANCIES, ANSWERS):
            try:
                admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()
    reader = KafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=None, request_timeout_ms=30000)
    try:
        partitions = [TopicPartition(topic, 0) for topic in (VACANCIES, ANSWERS)]
        ends = reader.end_offsets(partitions)
        if any(ends[p] for p in partitions):
            raise RuntimeError("Топики содержат сообщения. Для нового прогона нужен чистый Kafka volume.")
    finally:
        reader.close()
    try:
        table = catalog().load_table(ANSWER_TABLE)
    except NoSuchTableError:
        return
    if table.scan().to_arrow().num_rows:
        raise RuntimeError("Таблица ответов уже содержит данные. Сохраните предыдущий результат перед новым прогоном.")


def stop_tree(proc):
    if proc.poll() is None:
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
        else:
            proc.kill()
        proc.wait(timeout=30)


def launch(module, filename):
    with (LOG / filename).open("w", encoding="utf-8") as log:
        return subprocess.Popen([sys.executable, "-u", "-m", module], cwd=ROOT,
                                stdout=log, stderr=subprocess.STDOUT,
                                env={**os.environ, "PYTHONIOENCODING": "utf-8"})


def processed(filename):
    return sum(" offset " in line for line in (LOG / filename).read_text(encoding="utf-8").splitlines())


def wait_count(proc, filename, target, timeout=900):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        count = processed(filename)
        if count >= target:
            return count
        if proc.poll() is not None:
            raise RuntimeError(f"Процесс завершился раньше времени, см. {filename}")
        time.sleep(0.5)
    raise TimeoutError(filename)


def lag_sample(label, samples):
    result = subprocess.run(
        ["docker", "exec", "hw-streaming-kafka", "kafka-consumer-groups",
         "--bootstrap-server", "kafka:9092", "--describe", "--group", MODEL_GROUP],
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=45, check=True)
    samples.append(dict(label=label, at=timestamp(), output=result.stdout))
    (LOG / "lag.json").write_text(json.dumps(samples, ensure_ascii=False, indent=2), encoding="utf-8")


def committed_offset():
    reader = KafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=MODEL_GROUP,
                           enable_auto_commit=False, request_timeout_ms=30000)
    try:
        return reader.committed(TopicPartition(VACANCIES, 0)) or 0
    finally:
        reader.close()


def main():
    LOG.mkdir(exist_ok=True)
    prepare_topics()
    selected = prepare()
    total = len(selected)
    processes = []
    samples = []
    try:
        producer = launch("streaming.producer", "producer.log")
        processes.append(producer)
        if producer.wait(timeout=300):
            raise RuntimeError("Ошибка отправителя, см. producer.log")
        sink = launch("streaming.sink", "sink.log")
        processes.append(sink)
        start = time.monotonic()
        started_at = timestamp()
        service = launch("streaming.service", "service_before.log")
        processes.append(service)
        wait_count(service, "service_before.log", 5)
        lag_sample("во время обработки", samples)
        before_count = wait_count(service, "service_before.log", 75)
        stop_tree(service)
        stopped = time.monotonic()
        stopped_at = timestamp()
        before_count = committed_offset()
        if not 70 <= before_count <= 80:
            raise RuntimeError(f"Неожиданный offset при остановке: {before_count}")
        lag_sample("после остановки", samples)
        time.sleep(120)
        restart = time.monotonic()
        restarted_at = timestamp()
        service2 = launch("streaming.service", "service_after.log")
        processes.append(service2)
        wait_count(service2, "service_after.log", 5)
        lag_sample("после возобновления", samples)
        wait_count(service2, "service_after.log", total - before_count)
        finished = time.monotonic()
        finished_at = timestamp()
        stop_tree(service2)
        wait_count(sink, "sink.log", total, timeout=180)
        lag_sample("после обработки", samples)
        integrity = verify()
        active_seconds = (stopped - start) + (finished - restart)
        metrics = dict(started_at=started_at, stopped_at=stopped_at, restarted_at=restarted_at,
                       finished_at=finished_at, processed_before_stop=before_count,
                       processed_after_restart=processed("service_after.log"),
                       pause_per_vacancy_seconds=1.2, interruption_seconds=round(restart-stopped, 3),
                       active_seconds=round(active_seconds, 3), wall_seconds=round(finished-start, 3),
                       vacancies_per_minute=round(total * 60 / active_seconds, 2),
                       wall_vacancies_per_minute=round(total * 60 / (finished-start), 2),
                       integrity=integrity)
        (LOG / "metrics.json").write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps(metrics, ensure_ascii=False, indent=2), flush=True)
    finally:
        for proc in reversed(processes):
            stop_tree(proc)


if __name__ == "__main__":
    main()
