import argparse
from datetime import date, timedelta


def date_range_args(description: str) -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--start", required=True, type=date.fromisoformat, help="first day, YYYY-MM-DD")
    p.add_argument("--end", type=date.fromisoformat, help="last day (inclusive); default = start")
    return p


def days(start: date, end: date | None):
    d, end = start, end or start
    while d <= end:
        yield d
        d += timedelta(days=1)
