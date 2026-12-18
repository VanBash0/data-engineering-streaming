import json

from .catalog import catalog
from .config import ROOT, SOURCE_TABLE


def prepare():
    table = catalog().load_table(SOURCE_TABLE)
    rows = table.scan(selected_fields=("vacancy_id", "name", "description", "published_at")).to_arrow().to_pylist()
    rows.sort(key=lambda r: (r["published_at"], int(r["vacancy_id"])), reverse=True)
    seen = set()
    selected = []
    for row in rows:
        description = row["description"] or ""
        if description in seen:
            continue
        seen.add(description)
        selected.append({"vacancy_id": int(row["vacancy_id"]), "name": row["name"], "description": description})
        if len(selected) == 150:
            break
    if len(selected) != 150:
        raise ValueError("Недостаточно уникальных описаний")
    out = ROOT / "data" / "selected.jsonl"
    out.parent.mkdir(exist_ok=True)
    with out.open("w", encoding="utf-8") as f:
        for row in selected:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    return selected


if __name__ == "__main__":
    print("Отобрано", len(prepare()))
