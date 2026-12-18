from pyiceberg.catalog import load_catalog

from .config import ICEBERG_PROJECT


def catalog():
    data = ICEBERG_PROJECT / "data"
    warehouse = (data / "warehouse").resolve()
    if not (data / "catalog.db").is_file():
        raise FileNotFoundError("Не найден каталог Iceberg предыдущего задания")
    return load_catalog(
        "default", type="sql",
        uri="sqlite:///" + (data / "catalog.db").as_posix(),
        warehouse="file://" + warehouse.as_posix(),
        **{"py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"},
    )
