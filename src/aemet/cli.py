import argparse
import json
import os
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import httpx

BASE_URL = "https://opendata.aemet.es/opendata/api"
BATCH_SIZE_DAYS = 15


def get_client():
    """Check configuration and create a client for both request steps."""
    if not os.environ.get("AEMET_API_TOKEN"):
        print("Error: AEMET_API_TOKEN environment variable not set", file=sys.stderr)
        sys.exit(1)

    return httpx.Client(
        timeout=httpx.Timeout(60.0, connect=30.0),
        verify=True,
        follow_redirects=True,
    )


def _make_request_with_retry(client, url, *, api_key=None):
    """Make HTTP request with simple retry logic."""
    params = {"api_key": api_key} if api_key else None
    # Query strings can contain an API key or a temporary download signature.
    path = httpx.URL(url).path
    for attempt in range(1, 6):
        try:
            response = client.get(url, params=params)
            if response.status_code == 429:
                print(
                    f"Rate limited, waiting 60 seconds... (attempt {attempt}/5)",
                    file=sys.stderr,
                )
            elif response.status_code >= 400:
                print(
                    f"HTTP {response.status_code} error: {path}",
                    file=sys.stderr,
                )
                if response.status_code == 401 and api_key and attempt == 5:
                    raise httpx.HTTPStatusError(
                        "AEMET rejected the API key. Check or renew AEMET_API_TOKEN.",
                        request=response.request,
                        response=response,
                    )
                print(
                    f"Waiting 60 seconds before retrying... (attempt {attempt}/5)",
                    file=sys.stderr,
                )
            else:
                return response

            if attempt < 5:
                time.sleep(60)

        except httpx.RequestError as e:
            print(f"Connection error: {type(e).__name__}", file=sys.stderr)
            print(
                f"Waiting 60 seconds before retrying... (attempt {attempt}/5)",
                file=sys.stderr,
            )
            if attempt < 5:
                time.sleep(60)

    raise RuntimeError(f"Failed to fetch data after 5 attempts: {path}")


def fetch_data(client, url):
    """Fetch data from AEMET API with retry logic and two-step handling."""
    # Client-wide params would replace the signature in the returned datos URL.
    response = _make_request_with_retry(
        client, url, api_key=os.environ["AEMET_API_TOKEN"]
    )
    data = response.json()

    # Handle AEMET's two-step response
    if isinstance(data, dict) and "datos" in data:
        data_response = _make_request_with_retry(client, data["datos"])
        try:
            return data_response.json()
        except UnicodeDecodeError:
            return json.loads(data_response.content.decode("latin-1"))

    return data


def get_day_file_path(output_dir, date):
    """Get the file path for a given date."""
    return (
        output_dir
        / "valores-climatologicos"
        / f"{date.year:04d}"
        / f"{date.month:02d}"
        / f"{date.day:02d}.json"
    )


def save_json(path, data):
    """Save data as JSON if file doesn't exist."""
    if path.exists():
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    return True


def fetch_stations(client, output_dir):
    """Fetch and save station information."""
    stations_dir = output_dir / "estaciones"
    if stations_dir.exists() and any(stations_dir.glob("*.json")):
        print("Station data already exists, skipping", file=sys.stderr)
        return

    print("Fetching station information...", file=sys.stderr)
    stations = fetch_data(
        client,
        f"{BASE_URL}/valores/climatologicos/inventarioestaciones/todasestaciones",
    )

    saved = sum(
        save_json(stations_dir / f"{station['indicativo']}.json", station)
        for station in stations
    )
    print(f"Saved {saved} stations", file=sys.stderr)


def fetch_climate_data(client, output_dir, start_date, end_date):
    """Fetch and save climate data for date range."""
    current = start_date

    while current <= end_date:
        batch_end = min(current + timedelta(days=BATCH_SIZE_DAYS - 1), end_date)

        # Check if any dates in batch need fetching
        needs_fetch = any(
            not get_day_file_path(output_dir, current + timedelta(days=i)).exists()
            for i in range((batch_end - current).days + 1)
        )

        if needs_fetch:
            start_str = current.strftime("%Y-%m-%dT00:00:00UTC")
            end_str = batch_end.strftime("%Y-%m-%dT23:59:59UTC")
            url = f"{BASE_URL}/valores/climatologicos/diarios/datos/fechaini/{start_str}/fechafin/{end_str}/todasestaciones"

            print(f"Fetching {current.date()} to {batch_end.date()}", file=sys.stderr)

            try:
                batch_data = fetch_data(client, url)

                # Validate that we got valid data
                if not isinstance(batch_data, list):
                    print(
                        "Invalid data received (not a list), skipping batch",
                        file=sys.stderr,
                    )
                    current = batch_end + timedelta(days=1)
                    continue

                if not batch_data:
                    print("Empty data received, skipping batch", file=sys.stderr)
                    current = batch_end + timedelta(days=1)
                    continue

                # Group by date and save
                records_by_date = defaultdict(list)
                for record in batch_data:
                    if fecha := record.get("fecha"):
                        records_by_date[fecha].append(record)

                for fecha, records in records_by_date.items():
                    date = datetime.strptime(fecha, "%Y-%m-%d")
                    save_json(get_day_file_path(output_dir, date), records)

                print(
                    f"✓ Completed {current.date()} to {batch_end.date()}",
                    file=sys.stderr,
                )

            except (RuntimeError, ValueError, OSError) as e:
                # Only skip batch errors. A rejected API key affects every date.
                print(
                    f"Error fetching batch {current.date()} to {batch_end.date()}: {e}",
                    file=sys.stderr,
                )
                print("Skipping this batch and continuing...", file=sys.stderr)

        current = batch_end + timedelta(days=1)


def main():
    """AEMET climate data export tool."""
    parser = argparse.ArgumentParser(
        prog="aemet",
        description="Export AEMET climate data",
        epilog="Examples:\n  aemet estaciones -o data\n  aemet valores-climatologicos --start 2025-01-01 --end 2025-01-31 -o data",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    subparsers = parser.add_subparsers(dest="command", help="Available commands")

    # Estaciones
    estaciones = subparsers.add_parser("estaciones", help="Fetch station information")
    estaciones.add_argument("-o", "--output", default=".", help="Output directory")

    # Valores climatológicos
    valores = subparsers.add_parser("valores-climatologicos", help="Fetch climate data")
    valores.add_argument("--start", help="Start date (YYYY-MM-DD)")
    valores.add_argument("--end", help="End date (YYYY-MM-DD)")
    valores.add_argument("-o", "--output", default=".", help="Output directory")

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        sys.exit(1)

    output_dir = Path(args.output)

    with get_client() as client:
        if args.command == "estaciones":
            fetch_stations(client, output_dir)
        else:
            # Parse dates with defaults
            if args.start and args.end:
                start_date = datetime.strptime(args.start, "%Y-%m-%d")
                end_date = datetime.strptime(args.end, "%Y-%m-%d")
            else:
                end_date = datetime.now() - timedelta(days=1)
                start_date = end_date - timedelta(days=30)

            print(
                f"Date range: {start_date.date()} to {end_date.date()}", file=sys.stderr
            )
            fetch_climate_data(client, output_dir, start_date, end_date)
            print(
                f"\nData saved to {output_dir}/valores-climatologicos/", file=sys.stderr
            )


if __name__ == "__main__":
    main()
