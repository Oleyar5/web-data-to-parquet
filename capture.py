"""Bounded capture helpers. No keys are written to disk."""
from __future__ import annotations
import hashlib, json, os
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from nstdata_ai_crawl import NstDataClient, ScrapeRequestDto

MAX_BYTES = 2 * 1024 * 1024
MAX_PAGES = 10

def read_bytes(path):
    path = Path(path)
    if path.stat().st_size > MAX_BYTES:
        raise ValueError('input exceeds 2 MiB limit')
    data = path.read_bytes()
    if len(data) > MAX_BYTES:
        raise ValueError('input grew beyond 2 MiB limit')
    return data

def read_json(path):
    return json.loads(read_bytes(path).decode('utf-8', errors='strict'))

def digest(data):
    return hashlib.sha256(data).hexdigest()

def output_dir(path):
    path = Path(path)
    path.mkdir(parents=True, exist_ok=False)
    return path

def dump(path, obj):
    with Path(path).open('x', encoding='utf-8') as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.write('\n')

def safe_file(root, relative):
    root = Path(root).resolve()
    target = (root / relative).resolve()
    if not target.is_relative_to(root):
        raise ValueError('input path escapes manifest directory')
    return target

def accepted_state(status, success, http_status, truncated):
    return (status == 'completed' and success is True
            and type(http_status) is int and 200 <= http_status < 300
            and truncated is False)

def capture_one(url, destination, formats, client=None):
    parts = urlsplit(url)
    if parts.scheme != 'https' or not parts.hostname or parts.username or parts.password:
        raise ValueError('use an authorized public HTTPS URL without credentials')
    out = output_dir(destination)
    settings = {'formats':formats, 'onlyMainContent':False, 'timeout':60000}
    report = {'url':url, 'observed_at':datetime.now(timezone.utc).isoformat(),
              'request':settings, 'origin':'nstdata-collection', 'status':'review',
              'representation':'not-returned', 'files':{}, 'errors':[]}
    owned = client is None
    try:
        if owned:
            token = os.environ.get('NSTDATA_API_KEY')
            if not token:
                raise ValueError('NSTDATA_API_KEY is required; no task was submitted')
            client = NstDataClient(token, max_response_bytes=MAX_BYTES)
        result = client.submit_scrape_task_sync(ScrapeRequestDto(url=url, **settings))
        data = result.data
        metadata = getattr(data, 'metadata', None)
        code = getattr(metadata, 'statusCode', None)
        truncated = getattr(data, 'truncated', None)
        report.update(task_id=result.id, task_status=result.status, success=result.success,
                      http_status=code, truncated=truncated)
        if not data or not accepted_state(result.status, result.success, code, truncated):
            report['errors'].append('failed, unknown, or truncated observation; no extraction accepted')
        else:
            for fmt in formats:
                if fmt == 'rawData':
                    was_inline = getattr(data, '_rawData', None) is not None
                    body = data.get_raw_data()
                    report['representation'] = ('sdk-inline-utf8' if was_inline
                                                else 'rawDataRef-returned-bytes')
                    payload = body
                    filename = 'page.bin'
                else:
                    body = getattr(data, 'get_'+fmt)()
                    payload = body.encode('utf-8') if isinstance(body,str) else None
                    filename = 'page.'+('md' if fmt == 'markdown' else 'html')
                if not payload or len(payload) > MAX_BYTES:
                    report['errors'].append(fmt+': missing, empty, or oversized body')
                    continue
                with (out/filename).open('xb') as f:
                    f.write(payload)
                report['files'][fmt] = {'path':filename,'bytes':len(payload),'sha256':digest(payload)}
            if len(report['files']) == len(formats) and not report['errors']:
                report['status'] = 'accepted-observation'
    except Exception as exc:
        # Keep error class only: SDK error messages can include request data.
        report['errors'].append(type(exc).__name__+': capture did not complete; inspect locally before any new submission')
    finally:
        if owned and client is not None:
            client.close()
    dump(out/'capture.json', report)
    return report
