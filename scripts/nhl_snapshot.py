"""Fixed export run by ask_nhl inside the dashboard container. No user input."""

import gzip
import json
import sys

from lib import catalog

TABLES = {
    "silver.games": (
        "game_id",
        "season",
        "game_type",
        "game_date",
        "game_state",
        "home_team_abbrev",
        "away_team_abbrev",
        "home_team_score",
        "away_team_score",
        "home_team_sog",
        "away_team_sog",
        "game_outcome_last_period_type",
    ),
    "gold.player_shots": (
        "game_id",
        "season",
        "game_type",
        "game_date",
        "event_id",
        "player_id",
        "player_name",
        "team_abbrev",
        "period_number",
        "period_type",
        "shot_type",
        "strength_state",
        "is_empty_net",
        "x_coord",
        "y_coord",
    ),
}
MAX_ROWS = 100_000


def export():
    client = catalog()
    result = {}
    for name, fields in TABLES.items():
        table = client.load_table(name)
        snap = table.current_snapshot()
        if not snap or int(snap.summary.get("total-records", 0)) > MAX_ROWS:
            raise ValueError("Missing or oversized snapshot")
        data = table.scan(
            snapshot_id=snap.snapshot_id, selected_fields=fields, limit=MAX_ROWS + 1
        ).to_arrow()
        if len(data) > MAX_ROWS:
            raise ValueError("Snapshot exceeds row limit")
        result[name] = {
            "id": snap.snapshot_id,
            "timestamp_ms": snap.timestamp_ms,
            "fields": fields,
            "rows": list(zip(*(data[field].to_pylist() for field in fields), strict=True)),
        }
    sys.stdout.buffer.write(
        gzip.compress(json.dumps(result, default=str).encode(), compresslevel=1)
    )


if __name__ == "__main__":
    try:
        export()
    except Exception:
        sys.exit("NHL snapshot unavailable or over the size limit. Check the dashboard reader.")
