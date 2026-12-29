"""Run the data quality checks. Exit with an error if a serious one fails."""
from pathlib import Path

from google.cloud import bigquery

from pipeline import LOCATION, PROJECT_ID

CHECKS_FILE = Path(__file__).resolve().parent.parent / "sql" / "quality_checks.sql"


def label(severity: str, problems: int) -> str:
    if problems == 0:
        return "PASS"
    return "FAIL" if severity == "error" else "WARN"


def main() -> None:
    client = bigquery.Client(project=PROJECT_ID)
    checks = list(client.query(CHECKS_FILE.read_text(), location=LOCATION).result())
    results = [label(check["severity"], check["problems"]) for check in checks]
    for check, result in zip(checks, results):
        print(f"{result}  {check['check_name']:<45} problems: {check['problems']:,}")

    print(f"\n{results.count('PASS')} passed, {results.count('WARN')} warnings, "
          f"{results.count('FAIL')} failed")
    if not checks or "FAIL" in results:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
