from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ICEBERG_PROJECT = ROOT.parent / "hw4_iceberg"
BOOTSTRAP = "127.0.0.1:19092"
VACANCIES = "vacancies"
ANSWERS = "answers"
MODEL_GROUP = "vacancy-decision"
SINK_GROUP = "iceberg-sink"
SOURCE_TABLE = "hw4.silver_python_vacancies"
ANSWER_TABLE = "hw4.streaming_answers"
MODEL_NAME = "regex-python-v1"
PAUSE_SECONDS = 1.2
