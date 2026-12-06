"""Build daily upload/download sessions and associated AS path observations."""
import argparse
import datetime
import json
import sys
from pathlib import Path


from processing.dataset_config import load_config
from processing.daily_exports import ensure_sources


ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--day',required=True,help='Archive partition date YYYY-MM-DD')
    parser.add_argument('--config',type=Path,help='TOML configuration or partial overrides')
    parser.add_argument('--data-dir',type=Path,default=ROOT/'data')
    parser.add_argument('--offline',action='store_true',help='Require local inputs; never contact BigQuery')
    parser.add_argument('--dry-run',action='store_true',help='Estimate missing cloud inputs only')
    parser.add_argument('--fetch-only',action='store_true',help='Prepare source files without local assembly')
    args=parser.parse_args()
    try:
        if datetime.date.fromisoformat(args.day).isoformat()!=args.day:raise ValueError('Invalid day format')
        config=load_config(args.config)
        inputs=ensure_sources(args.day,config,args.data_dir.resolve(),args.offline,args.dry_run)
        if args.dry_run or args.fetch_only:
            print(json.dumps(inputs,indent=2));return
        from processing.session_dataset import build_dataset
        report=build_dataset(args.day,config,args.data_dir.resolve(),inputs)
        print(json.dumps(report['counts'],indent=2))
        print('Dataset:',args.data_dir.resolve()/'datasets'/args.day/'current'/'sessions.parquet')
    except (ValueError,FileNotFoundError) as exc:
        parser.exit(2,f'Build stopped: {exc}\n')


if __name__=='__main__':main()
