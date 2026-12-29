"""Run every statement in a SQL file and print the last result.

    python src/run_sql.py sql/create_views.sql
"""
import sys
from pathlib import Path

from google.cloud import bigquery

from pipeline import LOCATION, PROJECT_ID


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("Usage: python src/run_sql.py path/to/file.sql")
    sql = Path(sys.argv[1]).read_text()
    rows = [dict(row) for row in bigquery.Client(project=PROJECT_ID).query(sql, location=LOCATION).result()]
    if not rows:
        print("Done")
        return
    text = [{key: "" if value is None else str(value) for key, value in row.items()} for row in rows]
    widths = {key: max(len(key), *(len(row[key]) for row in text)) for key in text[0]}
    print("  ".join(key.ljust(width) for key, width in widths.items()))
    for row in text:
        print("  ".join(row[key].ljust(width) for key, width in widths.items()))


if __name__ == "__main__":
    main()
