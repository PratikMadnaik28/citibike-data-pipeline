"""Download the live Citi Bike station feed and check every row.

Run on its own to preview the data without loading anything:
    python src/collect.py
"""
from datetime import datetime, timezone

import requests
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

FEED_URL = "https://gbfs.citibikenyc.com/gbfs/en/station_status.json"
MAX_REJECTED_SHARE = 0.05  # stop the run if more than 5% of rows are bad

# Citi Bike opened in 2013. Closed stations send placeholder times from 1970.
EARLIEST_REPORT = datetime(2013, 1, 1, tzinfo=timezone.utc)


class StationStatus(BaseModel):
    """The rules every station row must follow. Unknown fields are ignored."""

    model_config = ConfigDict(extra="ignore")

    station_id: str = Field(min_length=1)
    bikes_available: int = Field(alias="num_bikes_available", ge=0)
    ebikes_available: int = Field(alias="num_ebikes_available", ge=0)
    bikes_disabled: int = Field(alias="num_bikes_disabled", ge=0)
    docks_available: int = Field(alias="num_docks_available", ge=0)
    docks_disabled: int = Field(alias="num_docks_disabled", ge=0)
    scooters_available: int | None = Field(None, alias="num_scooters_available", ge=0)
    is_installed: bool
    is_renting: bool
    is_returning: bool
    last_reported_at: datetime | None = Field(None, alias="last_reported")

    @field_validator("last_reported_at")
    @classmethod
    def drop_placeholder_time(cls, value: datetime | None) -> datetime | None:
        return None if value is None or value < EARLIEST_REPORT else value


def fetch_feed(url: str = FEED_URL) -> dict:
    """Download the feed, retrying when the server is busy or unreachable."""
    retry = Retry(total=4, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])
    with requests.Session() as session:
        session.mount("https://", HTTPAdapter(max_retries=retry))
        session.mount("http://", HTTPAdapter(max_retries=retry))
        response = session.get(url, timeout=30)
        response.raise_for_status()
        return response.json()


def parse_feed(feed: dict, collected_at: datetime) -> tuple[datetime, list[dict], list[str]]:
    """Return the snapshot time, the valid rows and a message for each bad row."""
    feed_updated_at = datetime.fromtimestamp(feed["last_updated"], tz=timezone.utc)
    stations = feed["data"]["stations"]
    if not stations:
        raise ValueError("The feed contains no stations")

    rows, errors = [], []
    seen = set()
    for raw in stations:
        try:
            station = StationStatus.model_validate(raw)
        except ValidationError as error:
            first = error.errors()[0]
            field = ".".join(str(part) for part in first["loc"])
            errors.append(f"{raw.get('station_id', 'unknown')}: {field}: {first['msg']}")
            continue
        if station.station_id in seen:
            errors.append(f"{station.station_id}: duplicate station in one snapshot")
            continue
        seen.add(station.station_id)
        row = station.model_dump(mode="json")
        row["feed_updated_at"] = feed_updated_at.isoformat()
        row["collected_at"] = collected_at.isoformat()
        rows.append(row)

    if len(errors) / len(stations) > MAX_REJECTED_SHARE:
        raise ValueError(
            f"{len(errors)} of {len(stations)} rows failed the checks. First: {errors[0]}"
        )
    return feed_updated_at, rows, errors


def main() -> None:
    feed_updated_at, rows, errors = parse_feed(fetch_feed(), datetime.now(timezone.utc))
    active = [row for row in rows if row["is_installed"] and row["is_renting"]]
    print(f"Snapshot time (UTC):   {feed_updated_at:%Y-%m-%d %H:%M:%S}")
    print(f"Valid rows:            {len(rows):,}")
    print(f"Rejected rows:         {len(errors):,}")
    for message in errors[:5]:
        print(f"  {message}")
    print(f"Placeholder times:     {sum(row['last_reported_at'] is None for row in rows):,}")
    print(f"Stations renting now:  {len(active):,}")
    print(f"Bikes available:       {sum(row['bikes_available'] for row in active):,}")
    print(f"Stations with 0 bikes: {sum(row['bikes_available'] == 0 for row in active):,}")


if __name__ == "__main__":
    main()
