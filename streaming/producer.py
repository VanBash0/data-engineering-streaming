from .config import ROOT, VACANCIES
from .messages import now, producer
import json


def main():
    client = producer()
    try:
        with (ROOT / "data" / "selected.jsonl").open(encoding="utf-8") as f:
            for line in f:
                row = json.loads(line)
                row["sent_at"] = now()
                client.send(VACANCIES, key=str(row["vacancy_id"]).encode(), value=row).get(timeout=30)
        print(now(), "Отправлено 150 вакансий", flush=True)
    finally:
        client.close()


if __name__ == "__main__":
    main()
