"""Write an explicit web-record contract to Parquet and verify its round trip."""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
import importlib.metadata
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

from bs4 import BeautifulSoup
import pyarrow as pa
import pyarrow.parquet as pq

from capture import accepted_state, digest, dump, output_dir, read_bytes, read_json, safe_file, MAX_PAGES

FIELDS = {'item_id','name','unit_price','currency','stock_count','available_at'}
SCHEMA = pa.schema([
    pa.field('item_id',pa.string(),nullable=False),
    pa.field('name',pa.string(),nullable=False),
    pa.field('unit_price',pa.decimal128(12,2),nullable=False),
    pa.field('currency',pa.string(),nullable=False),
    pa.field('stock_count',pa.int32(),nullable=False),
    pa.field('available_at',pa.timestamp('us',tz='UTC'),nullable=True),
    pa.field('source_url',pa.string(),nullable=False),
    pa.field('observed_at',pa.timestamp('us',tz='UTC'),nullable=False),
    pa.field('source_sha256',pa.string(),nullable=False),
    pa.field('source_row',pa.int32(),nullable=False),
],metadata={b'project':b'web-data-to-parquet',b'contract_version':b'1'})


def utc_time(value):
    if not isinstance(value,str) or len(value)>40 or not re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})',value,flags=re.ASCII):
        raise ValueError('expected timestamp with timezone and at most microsecond precision')
    parsed=datetime.fromisoformat(value.replace('Z','+00:00'))
    if parsed.utcoffset() is None:raise ValueError('missing timezone')
    return parsed.astimezone(timezone.utc)


def public_url(value):
    if not isinstance(value,str):raise ValueError('missing source URL')
    url=urlsplit(value)
    if url.scheme!='https' or not url.hostname or url.username or url.password or url.query or url.fragment or any(c.isspace() for c in value):
        raise ValueError('use an authorized public HTTPS URL without query, fragment or credentials')
    return value


def parse_records(html):
    soup=BeautifulSoup(html,'html.parser');nodes=soup.select('article.record')
    if not 1<=len(nodes)<=100:raise ValueError('expected 1 to 100 article.record elements per page')
    records=[]
    for index,node in enumerate(nodes,1):
        raw={};issues=[]
        for field in node.select('[data-field]'):
            name=field.get('data-field');text=field.get_text(' ',strip=True)
            value=None if field.get('data-null')=='true' and text=='' else text
            if name in raw:issues.append('duplicate_field:'+name)
            else:raw[name]=value
            if field.has_attr('data-null') and (field.get('data-null')!='true' or text):issues.append('invalid_null_marker:'+name)
        if set(raw)!=FIELDS:issues.append('field_set_mismatch')
        records.append({'candidate':raw,'source_row':index,'parse_issues':issues})
    return records


def convert(raw):
    if not isinstance(raw,dict) or set(raw)!=FIELDS:raise ValueError('field_set_mismatch')
    item_id=raw['item_id'];name=raw['name'];price=raw['unit_price'];stock=raw['stock_count']
    if not isinstance(item_id,str) or not re.fullmatch(r'ITEM-\d{3}',item_id,flags=re.ASCII):raise ValueError('invalid_item_id')
    if not isinstance(name,str) or not 1<=len(name)<=120 or any(ord(c)<32 for c in name):raise ValueError('invalid_name')
    if not isinstance(price,str) or not re.fullmatch(r'(?:0|[1-9]\d{0,9})(?:\.\d{1,2})?',price,flags=re.ASCII):raise ValueError('invalid_unit_price')
    if raw['currency']!='USD':raise ValueError('unsupported_currency')
    if not isinstance(stock,str) or not re.fullmatch(r'(?:0|[1-9]\d{0,6})',stock,flags=re.ASCII) or int(stock)>1000000:raise ValueError('invalid_stock_count')
    available=raw['available_at']
    if available is not None:available=utc_time(available)
    return {'item_id':item_id,'name':name,'unit_price':Decimal(price).quantize(Decimal('0.01')),
            'currency':'USD','stock_count':int(stock),'available_at':available}


def json_row(row):
    return {k:(format(v,'f') if isinstance(v,Decimal) else v.isoformat() if isinstance(v,datetime) else v) for k,v in row.items()}


def validate_parquet(path,expected_rows=None):
    path=Path(path)
    if path.stat().st_size>8*1024*1024:raise ValueError('Parquet file exceeds local verification limit')
    table=pq.read_table(path)
    if not table.schema.equals(SCHEMA,check_metadata=True):raise ValueError('Parquet schema differs from the fixed contract')
    for field in SCHEMA:
        if not field.nullable and table[field.name].null_count:raise ValueError('null in required column')
    if expected_rows is not None and table.to_pylist()!=expected_rows:raise ValueError('Parquet values differ after round trip')
    return table


def build(manifest_path,out):
    manifest_path=Path(manifest_path);manifest=read_json(manifest_path)
    if not isinstance(manifest,dict) or not isinstance(manifest.get('pages'),list) or not 1<=len(manifest['pages'])<=MAX_PAGES:
        raise ValueError('manifest requires 1 to 10 pages')
    candidates=[];withheld=[]
    for page in manifest['pages']:
        if not isinstance(page,dict):raise ValueError('invalid observation object')
        if not accepted_state(page.get('task_status'),page.get('success'),page.get('http_status'),page.get('truncated')):
            withheld.append({'source_url':page.get('url'),'reason':'failed_unknown_or_truncated_observation'});continue
        try:
            source_url=public_url(page.get('url'));observed_at=utc_time(page.get('observed_at'))
            raw=read_bytes(safe_file(manifest_path.parent,page['html']))
            parsed=parse_records(raw.decode('utf-8',errors='strict'))
            for candidate in parsed:
                candidate.update(source_url=source_url,observed_at=observed_at,source_sha256=digest(raw))
            candidates.extend(parsed)
        except (ValueError,KeyError,OSError,OverflowError):
            withheld.append({'source_url':page.get('url'),'reason':'source_or_explicit_layout_rejected'})
    if len(candidates)>1000:raise ValueError('combined candidate limit exceeded')
    counts=Counter(x['candidate'].get('item_id') for x in candidates if isinstance(x['candidate'].get('item_id'),str))
    accepted=[];rejected=[]
    for candidate in candidates:
        issues=list(candidate['parse_issues']);raw=candidate['candidate']
        if isinstance(raw.get('item_id'),str) and counts[raw['item_id']]>1:issues.append('duplicate_item_id')
        try:typed=convert(raw)
        except (ValueError,OverflowError) as exc:issues.append(str(exc));typed=None
        if issues:
            rejected.append({'source_url':candidate['source_url'],'source_row':candidate['source_row'],'candidate':raw,'reasons':sorted(set(issues))})
        else:
            typed.update({k:candidate[k] for k in ['source_url','observed_at','source_sha256','source_row']});accepted.append(typed)
    table=pa.Table.from_pylist(accepted,schema=SCHEMA)
    out=output_dir(out)
    pq.write_table(table,out/'records.parquet',version='2.6',compression='NONE',row_group_size=2,store_schema=True)
    restored=validate_parquet(out/'records.parquet',accepted)
    metadata=pq.read_metadata(out/'records.parquet')
    dump(out/'accepted-preview.json',[json_row(r) for r in restored.to_pylist()])
    dump(out/'rejected.json',rejected)
    dump(out/'schema.json',{'contract_version':1,'fields':[{'name':f.name,'type':str(f.type),'nullable':f.nullable} for f in SCHEMA],
                          'arrow_metadata':{k.decode():v.decode() for k,v in SCHEMA.metadata.items()},'writer':{'version':'2.6','compression':'NONE','row_group_size':2,'store_schema':True}})
    report={'origin':manifest.get('origin','unspecified'),'status':'review' if rejected or withheld else 'pass',
            'summary':{'observations':len(manifest['pages']),'candidates':len(candidates),'accepted':len(accepted),
                       'rejected':len(rejected),'withheld_pages':len(withheld),'row_groups':metadata.num_row_groups},
            'complete_input':not withheld,'all_rows_accepted':not rejected and not withheld,'schema_round_trip':True,'value_round_trip':True,
            'pyarrow_version':importlib.metadata.version('pyarrow'),'withheld_pages':withheld,'output':'records.parquet'}
    dump(out/'report.json',report)
    (out/'report.md').write_text('# Typed Parquet export\n\nStatus: '+report['status']+'\n\n'+json.dumps(report['summary'],sort_keys=True)+'\n\nThe Parquet file contains accepted rows only. Review rejected records and withheld observations before treating the source batch as complete.\n',encoding='utf-8')
    return report


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__);commands=parser.add_subparsers(dest='command',required=True)
    for name in ['build','demo']:
        item=commands.add_parser(name);item.add_argument('--manifest',default='fixtures/manifest.json');item.add_argument('--out',required=True)
    item=commands.add_parser('verify');item.add_argument('--file',required=True)
    args=parser.parse_args(argv)
    try:
        if args.command=='verify':
            table=validate_parquet(args.file);print(json.dumps({'schema':'PASS','rows':table.num_rows},sort_keys=True));return 0
        result=build(args.manifest,args.out);print(json.dumps(result['summary'],sort_keys=True))
        return 0 if args.command=='demo' or result['status']=='pass' else 2
    except (ValueError,KeyError,OSError,pa.ArrowException) as exc:
        print(type(exc).__name__+': export or verification did not complete',file=__import__('sys').stderr);return 1


if __name__=='__main__':raise SystemExit(main())
