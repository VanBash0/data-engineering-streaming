import time

from .config import ANSWERS, MODEL_GROUP, MODEL_NAME, PAUSE_SECONDS, VACANCIES
from .decision import classify
from .messages import commit_offset, consumer, now, producer


def main():
    incoming = consumer(VACANCIES, MODEL_GROUP, 1)
    outgoing = producer()
    try:
        for record in incoming:
            row = record.value
            time.sleep(PAUSE_SECONDS)
            grade, work_format = classify(row["name"], row["description"])
            answer = dict(vacancy_id=row["vacancy_id"], grade=grade, work_format=work_format,
                          model=MODEL_NAME, answered_at=now())
            outgoing.send(ANSWERS, key=str(row["vacancy_id"]).encode(), value=answer).get(timeout=30)
            commit_offset(incoming, record.topic_partition if hasattr(record, "topic_partition") else
                          __import__("kafka").TopicPartition(record.topic, record.partition), record.offset)
            print(now(), "Обработана", row["vacancy_id"], "offset", record.offset, flush=True)
    finally:
        incoming.close()
        outgoing.close()


if __name__ == "__main__":
    main()
