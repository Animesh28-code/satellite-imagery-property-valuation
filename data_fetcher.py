"""Command-line replacement for the original image fetcher."""
import argparse
from pathlib import Path
from property_valuation.data import load_table
from property_valuation.mapbox import fetch_dataset

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--table", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--limit", type=int, default=100, help="Cap API calls. Use 0 for all eligible rows.")
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--zoom", type=int, default=18)
    args = parser.parse_args()
    if args.limit < 0:
        parser.error("--limit cannot be negative")
    df, info = load_table(args.table, training=False)
    if args.limit:
        df = df.head(args.limit)
    print("Candidates:", len(df), info)
    print(fetch_dataset(df, Path(args.output), args.workers, args.zoom))
