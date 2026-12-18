import csv
import json
from collections import Counter

from .catalog import catalog
from .config import ANSWER_TABLE, ROOT
from .sink import SCHEMA


def verify():
    selected = [json.loads(line) for line in (ROOT / "data" / "selected.jsonl").read_text(encoding="utf-8").splitlines()]
    table = catalog().load_table(ANSWER_TABLE)
    rows = table.scan().to_arrow().to_pylist()
    expected = {r["vacancy_id"] for r in selected}
    counts = Counter(r["vacancy_id"] for r in rows)
    missing = sorted(expected - counts.keys())
    extra = sorted(counts.keys() - expected)
    duplicates = {str(k): v for k, v in counts.items() if v > 1}
    fields = SCHEMA.names
    if any(set(row) != set(fields) for row in rows):
        raise ValueError("Схема ответа не совпадает с таблицей")
    rows.sort(key=lambda r: r["vacancy_id"])
    with (ROOT / "answers.csv").open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    result = dict(sent=len(selected), stored=len(rows), distinct=len(counts),
                  missing=missing, extra=extra, duplicates=duplicates,
                  grade_counts=dict(Counter(r["grade"] for r in rows)),
                  format_counts=dict(Counter(r["work_format"] for r in rows)))
    (ROOT / "logs" / "integrity.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    if missing or extra or duplicates or len(rows) != len(selected):
        raise RuntimeError("Проверка целостности обнаружила расхождения")
    return result


if __name__ == "__main__":
    print(json.dumps(verify(), ensure_ascii=False, indent=2))
