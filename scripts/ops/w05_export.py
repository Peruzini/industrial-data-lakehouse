"""Export the exact regenerated certified Q04 release, never mutable latest."""
import argparse
import json
from pathlib import Path

from industrial_lakehouse.platforms.portable_snapshot import export_release
from industrial_lakehouse.spark import create_local_session


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("release", type=Path)
    parser.add_argument("target", type=Path)
    args = parser.parse_args()
    spark = create_local_session(str(args.target.parent / "export-warehouse"))
    try:
        result = export_release(spark, args.release, args.target)
        print("W05_EXPORT=" + json.dumps(result, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
