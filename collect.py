"""Collect one approved HTML observation for the explicit Parquet adapter."""
import argparse
from pathlib import Path
from capture import capture_one,dump
from dataset import public_url


def collect(url,out,client=None):
    public_url(url)
    report=capture_one(url,out,['html'],client)
    row={k:report.get(k) for k in ['url','task_status','success','http_status','truncated']}
    row.update(html=report['files'].get('html',{}).get('path','missing.html'),observed_at=report['observed_at'])
    dump(Path(out)/'manifest.json',{'origin':'nstdata-collection','pages':[row]})
    return report


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--url',required=True);p.add_argument('--out',required=True);a=p.parse_args()
    result=collect(a.url,a.out);print(result['status']);return 0 if result['status']=='accepted-observation' else 2


if __name__=='__main__':raise SystemExit(main())
