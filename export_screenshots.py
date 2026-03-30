"""
Export PNG screenshots from MongoDB GridFS to disk so you can open them in Preview / Finder.

Usage:
  python3 export_screenshots.py
  python3 export_screenshots.py --client "Breckie Hill"
  python3 export_screenshots.py --client "Breckie Hill" --out ./my_exports
"""
import argparse
import os
from pathlib import Path

from dotenv import load_dotenv
from gridfs import GridFSBucket
from pymongo import MongoClient

load_dotenv()

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = "websiteTrackers"
MONGO_COLLECTION = "scraper_table"
GRIDFS_BUCKET_NAME = "screenshots"


def main():
    parser = argparse.ArgumentParser(description="Export GridFS screenshots to PNG files")
    parser.add_argument(
        "--client",
        type=str,
        default=None,
        help='Only export rows for this client_name (e.g. "Breckie Hill")',
    )
    parser.add_argument(
        "--out",
        type=str,
        default="exported_screenshots",
        help="Output folder (default: exported_screenshots)",
    )
    args = parser.parse_args()

    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    coll = db[MONGO_COLLECTION]
    bucket = GridFSBucket(db, bucket_name=GRIDFS_BUCKET_NAME)

    query = {"screenshot_gridfs_id": {"$exists": True, "$ne": None}}
    if args.client:
        query["client_name"] = args.client

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    count = 0
    for doc in coll.find(query, {"screenshot_gridfs_id": 1, "screenshot_filename": 1, "client_name": 1}):
        fid = doc.get("screenshot_gridfs_id")
        if not fid:
            continue
        name = doc.get("screenshot_filename") or f"{fid}.png"
        safe_client = "".join(c if c.isalnum() or c in "-_" else "_" for c in (doc.get("client_name") or "unknown"))
        sub = out_dir / safe_client
        sub.mkdir(parents=True, exist_ok=True)
        path = sub / name
        with open(path, "wb") as f:
            bucket.download_to_stream(fid, f)
        print(path)
        count += 1

    print(f"\nExported {count} file(s) under {out_dir.resolve()}")
    print("Open that folder in Finder and double-click any .png to view.")


if __name__ == "__main__":
    main()
