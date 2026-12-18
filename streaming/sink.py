import pyarrow as pa
from kafka import TopicPartition
from pyiceberg.exceptions import NoSuchTableError

from .catalog import catalog
from .config import ANSWERS, ANSWER_TABLE, SINK_GROUP
from .messages import commit_offset, consumer, now

SCHEMA = pa.schema([
    pa.field("vacancy_id", pa.int64(), nullable=False),
    pa.field("grade", pa.string(), nullable=False),
    pa.field("work_format", pa.string(), nullable=False),
    pa.field("model", pa.string(), nullable=False),
    pa.field("answered_at", pa.string(), nullable=False),
])


def answer_table():
    c = catalog()
    try:
        return c.load_table(ANSWER_TABLE)
    except NoSuchTableError:
        return c.create_table(ANSWER_TABLE, schema=SCHEMA)


def main():
    table = answer_table()
    seen = set(table.scan(selected_fields=("vacancy_id",)).to_arrow().column("vacancy_id").to_pylist())
    client = consumer(ANSWERS, SINK_GROUP, 10)
    try:
        while True:
            batches = client.poll(timeout_ms=1000)
            for partition, records in batches.items():
                rows = []
                for record in records:
                    row = record.value
                    if row["vacancy_id"] not in seen:
                        rows.append(row)
                        seen.add(row["vacancy_id"])
                if rows:
                    table.append(pa.Table.from_pylist(rows, schema=SCHEMA))
                commit_offset(client, partition, records[-1].offset)
                for record in records:
                    print(now(), "Записано", record.value["vacancy_id"], "offset", record.offset, flush=True)
    finally:
        client.close()


if __name__ == "__main__":
    main()
