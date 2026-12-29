"""Load station names, locations and sizes into the stations table.

Station details change rarely, so each run replaces the whole table.
"""
from datetime import datetime, timezone

from google.cloud import bigquery
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from collect import MAX_REJECTED_SHARE, fetch_feed
from pipeline import LOCATION, PROJECT_ID

BASE_URL = "https://gbfs.citibikenyc.com/gbfs/en"
STATIONS_TABLE = f"{PROJECT_ID}.citibike.stations"

SCHEMA = [
    bigquery.SchemaField("station_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("region", "STRING"),
    bigquery.SchemaField("latitude", "FLOAT64", mode="REQUIRED"),
    bigquery.SchemaField("longitude", "FLOAT64", mode="REQUIRED"),
    bigquery.SchemaField("capacity", "INT64"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]


class Station(BaseModel):
    """The latitude and longitude limits cover the New York area."""

    model_config = ConfigDict(extra="ignore")

    station_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    latitude: float = Field(alias="lat", ge=40, le=42)
    longitude: float = Field(alias="lon", ge=-75, le=-73)
    capacity: int | None = Field(None, ge=0)


def parse_stations(stations: list[dict], regions: dict[str, str]) -> tuple[list[dict], list[str]]:
    if not stations:
        raise ValueError("The feed contains no stations")
    updated_at = datetime.now(timezone.utc).isoformat()
    rows, errors = {}, []
    for raw in stations:
        try:
            station = Station.model_validate(raw)
        except ValidationError as error:
            first = error.errors()[0]
            errors.append(f"{raw.get('station_id', 'unknown')}: {first['loc'][0]}: {first['msg']}")
            continue
        row = station.model_dump()
        row["region"] = regions.get(str(raw.get("region_id")))
        row["updated_at"] = updated_at
        rows[station.station_id] = row
    if len(errors) / len(stations) > MAX_REJECTED_SHARE:
        raise ValueError(f"{len(errors)} of {len(stations)} rows failed. First: {errors[0]}")
    return list(rows.values()), errors


def main() -> None:
    stations = fetch_feed(f"{BASE_URL}/station_information.json")["data"]["stations"]
    region_feed = fetch_feed(f"{BASE_URL}/system_regions.json")
    regions = {str(r["region_id"]): r["name"] for r in region_feed["data"]["regions"]}
    rows, errors = parse_stations(stations, regions)

    client = bigquery.Client(project=PROJECT_ID)
    config = bigquery.LoadJobConfig(
        schema=SCHEMA, write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
    )
    job = client.load_table_from_json(
        rows, STATIONS_TABLE, location=LOCATION, job_config=config
    )
    job.result()

    print(f"Stations loaded:   {job.output_rows:,}")
    print(f"Rejected rows:     {len(errors):,}")
    for message in errors[:5]:
        print(f"  {message}")
    print(f"Without a region:  {sum(row['region'] is None for row in rows):,}")
    print(f"Regions:           {', '.join(sorted({r['region'] for r in rows if r['region']}))}")


if __name__ == "__main__":
    main()
