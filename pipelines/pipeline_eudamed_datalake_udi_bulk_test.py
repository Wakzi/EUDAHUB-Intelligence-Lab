#!/usr/bin/env python3
"""EUDAHUB UDI bulk benchmark. No releases; no unpacked source file."""
import argparse
import collections
import contextlib
import csv
import datetime as dt
import gzip
import hashlib
import io
import json
import os
import pathlib
import platform
import re
import resource
import shutil
import sys
import threading
import time
import traceback

URL = 'https://api.datalake.sante.service.ec.europa.eu/eudamed-udi-full/'
EXPECTED_COLUMNS = 60
EXPECTED_ROWS_APPROX = 7_000_000

def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()

def dump(path, obj):
    path = pathlib.Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + '.tmp')
    tmp.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str) + '\n', encoding='utf-8')
    tmp.replace(path)

def ident(s):
    return '"' + s.replace('"', '""') + '"'

def literal(s):
    return "'" + str(s).replace("'", "''") + "'"

def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()

def size(path):
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return 0

class Monitor:
    def __init__(self, work, output, interval):
        import psutil
        self.ps = psutil
        self.proc = psutil.Process()
        self.work = work
        self.output = output
        self.interval = interval
        self.phase = 'startup'
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.start = time.monotonic()
        self.rows = []
        self.initial = self.sample()
        self.file = open(output / 'resource_samples.csv', 'w', newline='', encoding='utf-8')
        self.writer = csv.DictWriter(self.file, fieldnames=list(self.initial))
        self.writer.writeheader()
        self.record(self.initial)
        self.thread = threading.Thread(target=self.loop, daemon=True)
        self.thread.start()

    def sample(self):
        p = self.proc
        ps = self.ps
        disk = shutil.disk_usage(self.work)
        mem = ps.virtual_memory()
        cpu = p.cpu_times()
        ioc = p.io_counters() if hasattr(p, 'io_counters') else None
        swap = ps.swap_memory()
        # Do not follow symlinks or scan the runner filesystem.
        temp = sum(size(x) for x in (self.work / 'spill').rglob('*') if x.is_file())
        return dict(timestamp_utc=utc(), elapsed_s=round(time.monotonic()-self.start, 3), phase=self.phase,
                    rss_bytes=p.memory_info().rss, system_ram_available_bytes=mem.available,
                    system_ram_used_bytes=mem.used, swap_used_bytes=swap.used,
                    disk_total_bytes=disk.total, disk_free_bytes=disk.free,
                    disk_used_bytes=disk.used, process_cpu_user_s=cpu.user,
                    process_cpu_system_s=cpu.system, process_threads=p.num_threads(),
                    process_read_bytes=getattr(ioc, 'read_bytes', None),
                    process_write_bytes=getattr(ioc, 'write_bytes', None),
                    process_read_chars=getattr(ioc, 'read_chars', None),
                    process_write_chars=getattr(ioc, 'write_chars', None),
                    db_bytes=size(self.work / 'benchmark.duckdb'),
                    wal_bytes=size(self.work / 'benchmark.duckdb.wal'),
                    spill_bytes=temp, gzip_bytes=sum(size(x) for x in self.work.glob('*.gz*')))

    def record(self, row):
        self.rows.append(row)
        self.writer.writerow(row)
        self.file.flush()

    def tick(self):
        with self.lock:
            self.record(self.sample())

    def loop(self):
        while not self.stop.wait(self.interval):
            try:
                self.tick()
            except Exception as exc:
                print(f'Monitor warning: {exc}', flush=True)

    @contextlib.contextmanager
    def stage(self, name, stats):
        with self.lock:
            self.phase = name
            begin = self.sample()
            self.record(begin)
            start_index = len(self.rows)-1
        start = time.perf_counter()
        print(f'[{utc()}] {name}', flush=True)
        state = 'ok'
        try:
            yield
        except BaseException:
            state = 'failed'
            raise
        finally:
            with self.lock:
                end = self.sample()
                self.record(end)
                window = self.rows[start_index:]
                elapsed = time.perf_counter()-start
                cpu = sum(end[k]-begin[k] for k in ('process_cpu_user_s','process_cpu_system_s'))
                result = self.summarize(window, begin)
                result.update(status=state, wall_seconds=round(elapsed, 3), cpu_seconds=round(cpu, 3),
                              average_cpu_cores=round(cpu/max(elapsed, 0.000001), 3))
                for key in ('process_read_bytes','process_write_bytes','process_read_chars','process_write_chars'):
                    result[key+'_delta'] = end[key]-begin[key] if end[key] is not None and begin[key] is not None else None
                stats['phases'][name] = result
                dump(self.output/'stats.json',stats)
                self.phase = 'between_phases'
            print(f'  {state}: {elapsed:.2f} s', flush=True)

    @staticmethod
    def summarize(rows, base):
        return dict(samples=len(rows), peak_rss_bytes=max(x['rss_bytes'] for x in rows),
                    min_system_ram_available_bytes=min(x['system_ram_available_bytes'] for x in rows),
                    min_disk_free_bytes=min(x['disk_free_bytes'] for x in rows),
                    disk_free_start_bytes=base['disk_free_bytes'], disk_free_end_bytes=rows[-1]['disk_free_bytes'],
                    peak_disk_consumed_since_start_bytes=max(0,base['disk_free_bytes']-min(x['disk_free_bytes'] for x in rows)),
                    peak_swap_used_bytes=max(x['swap_used_bytes'] for x in rows),
                    peak_threads=max(x['process_threads'] for x in rows),
                    peak_db_bytes=max(x['db_bytes'] for x in rows), peak_wal_bytes=max(x['wal_bytes'] for x in rows),
                    peak_spill_bytes=max(x['spill_bytes'] for x in rows), peak_gzip_bytes=max(x['gzip_bytes'] for x in rows),
                    peak_tracked_files_bytes=max(sum(x[k] for k in ('db_bytes','wal_bytes','spill_bytes','gzip_bytes')) for x in rows))

    def close(self):
        self.stop.set()
        self.thread.join()
        self.tick()
        self.file.close()
        return self.summarize(self.rows, self.initial)


def download(fmt, dest, stats, attempts, retry_wait):
    import requests
    part = dest.with_suffix(dest.suffix + '.part')
    part.unlink(missing_ok=True)
    etag = total = None
    events = []
    stats['download'] = dict(url=URL, params={'format':fmt,'api-version':'v1.0'}, attempts=events)
    d = stats['download']
    with requests.Session() as session:
        for attempt in range(1, attempts+1):
            have = size(part)
            if have and not etag:
                part.unlink(); have = 0
            headers = {'Accept-Encoding':'identity'}
            if have:
                headers.update({'Range':f'bytes={have}-','If-Match':etag})
            ev = dict(attempt=attempt, started_utc=utc(), offset_bytes=have)
            events.append(ev)
            try:
                with session.get(URL, params=d['params'], headers=headers, stream=True, timeout=(30,300)) as r:
                    ev.update(http_status=r.status_code, headers=dict(r.headers), final_url=r.url)
                    if r.status_code == 412 and have:
                        part.unlink(missing_ok=True); etag = total = None
                        raise RuntimeError('Snapshot changed; restart from byte zero')
                    if r.status_code == 416 and have and total == have and r.headers.get('ETag') == etag:
                        break
                    r.raise_for_status()
                    if r.status_code == 200:
                        etag = r.headers.get('ETag')
                        total = int(r.headers['Content-Length']) if 'Content-Length' in r.headers else None
                        d.update(etag=etag, last_modified=r.headers.get('Last-Modified'), expected_bytes=total,
                                 content_type=r.headers.get('Content-Type'), content_encoding=r.headers.get('Content-Encoding'))
                        mode = 'wb'
                    elif r.status_code == 206 and have:
                        m = re.fullmatch(r'bytes (\d+)-(\d+)/(\d+)',r.headers.get('Content-Range',''))
                        if not m or int(m[1]) != have or int(m[2]) != int(m[3])-1 or (total is not None and int(m[3]) != total) or r.headers.get('ETag') != etag:
                            part.unlink(missing_ok=True); etag = total = None
                            raise RuntimeError('Invalid range/ETag; restart')
                        total = int(m[3]); mode = 'ab'
                    else:
                        raise RuntimeError(f'Unexpected HTTP {r.status_code}')
                    with open(part,mode) as f:
                        for chunk in r.raw.stream(8*1024*1024, decode_content=False):
                            f.write(chunk)
                    if total is not None and size(part) != total:
                        raise RuntimeError(f'Incomplete download: {size(part)} / {total}')
                    if size(part) == 0:
                        raise RuntimeError('Empty download')
                    break
            except Exception as exc:
                ev['error'] = str(exc)
                print(f'Download attempt {attempt}: {exc}',flush=True)
                if attempt == attempts:
                    raise
                time.sleep(retry_wait)
            finally:
                ev.update(ended_utc=utc(), file_bytes=size(part))
        else:
            raise RuntimeError('Download did not complete')
    with open(part,'rb') as f:
        if f.read(2) != b'\x1f\x8b':
            raise ValueError('Response does not start with GZIP magic bytes')
    part.replace(dest)
    d['compressed_bytes'] = size(dest)
    d['retry_count'] = len(events)-1


def source_audit(fmt, path):
    """Exhaustive source schema discovery + GZIP CRC validation on EOF."""
    columns = {}
    rows = 0
    max_record = 0
    blank = 0
    raw_bytes = 0
    if fmt == 'json':
        types = collections.defaultdict(collections.Counter)
        present = collections.Counter()
        with gzip.open(path,'rb') as f:
            for line in f:
                raw_bytes += len(line)
                if not line.strip():
                    blank += 1; continue
                obj = json.loads(line.decode('utf-8'))
                if not isinstance(obj,dict):
                    raise ValueError(f'Expected JSON object at record {rows+1}')
                rows += 1
                max_record = max(max_record,len(line))
                present.update(obj.keys())
                for key,val in obj.items():
                    types[key][type(val).__name__] += 1
                if rows % 1_000_000 == 0:
                    print(f'  audited {rows:,} source rows',flush=True)
        for key,count in present.items():
            columns[key] = dict(present_rows=count, missing_rows=rows-count, source_null_rows=types[key]['NoneType'],
                                source_json_types=dict(types[key]))
    else:
        csv.field_size_limit(128*1024*1024)
        with gzip.open(path,'rb') as gz:
            with io.TextIOWrapper(gz, encoding='utf-8', newline='') as f:
                reader = csv.reader(f, strict=True)
                header = next(reader)
                if not header or any(not x for x in header) or len(set(header)) != len(header):
                    raise ValueError('Empty/duplicate CSV column name')
                for row in reader:
                    if len(row) != len(header):
                        raise ValueError(f'CSV record {rows+1}: {len(row)} fields, expected {len(header)}')
                    rows += 1
                    if rows % 1_000_000 == 0:
                        print(f'  audited {rows:,} source rows',flush=True)
                raw_bytes = gz.tell()
        columns = {key:dict(present_rows=rows, missing_rows=0) for key in header}
    if not rows or not columns:
        raise ValueError('Empty dataset')
    if len({k.casefold() for k in columns}) != len(columns):
        raise ValueError('Source column names collide case-insensitively in DuckDB')
    return dict(format=fmt, records=rows, column_count=len(columns), unique_columns=list(columns),
                columns=columns, uncompressed_bytes=raw_bytes, gzip_crc_valid=True,
                blank_json_lines=blank if fmt=='json' else None,
                max_json_line_bytes=max_record if fmt=='json' else None,
                scope='all top-level JSON keys across every record, or original CSV header',
                note='JSON duplicate keys inside a single object are not detected by this audit.')


def profile(con, names, records, output, stats):
    result = {}
    # Batch aggregation to bound memory, with no row data written to artifacts.
    for i in range(0,len(names),8):
        batch = names[i:i+8]
        expr = []
        for name in batch:
            q = ident(name)
            expr.extend([f'count({q})', f'count(*) FILTER (WHERE {q}=\'\')',
                         f'count(*) FILTER (WHERE {q} IS NOT NULL AND trim({q})=\'\' AND {q}<>\'\')',
                         f'approx_count_distinct({q})', f'min(strlen({q}))',f'max(strlen({q}))',
                         f'avg(strlen({q}))',f'sum(strlen({q}))',
                         f'bit_xor(hash({q})) FILTER (WHERE {q} IS NOT NULL)',
                         f'sum(hash({q})::HUGEINT) FILTER (WHERE {q} IS NOT NULL)'])
        vals = con.execute('SELECT '+','.join(expr)+' FROM udi_raw').fetchone()
        for j,name in enumerate(batch):
            n,empty,white,distinct,lo,hi,avg,total,xor,hsum = vals[j*10:j*10+10]
            result[name] = dict(non_null_rows=n,null_rows=records-n,null_pct=round(100*(records-n)/records,6),
                                empty_string_rows=empty,whitespace_only_rows=white,approx_distinct_non_null=distinct,
                                min_utf8_bytes=lo,max_utf8_bytes=hi,avg_utf8_bytes=avg,total_utf8_bytes=total,
                                hash_xor=str(xor) if xor is not None else None,hash_sum=str(hsum) if hsum is not None else None)
        dump(output/'column_profile.json',result)
        print(f'  profiled {min(i+8,len(names))}/{len(names)} columns',flush=True)
    stats['profiled_columns']=len(result)
    return result


def benchmark(args):
    import duckdb
    import psutil
    output = pathlib.Path(args.output).resolve(); output.mkdir(parents=True,exist_ok=True)
    work = pathlib.Path(args.work).resolve(); work.mkdir(parents=True,exist_ok=True)
    if output == work or work in output.parents:
        raise ValueError('Output must be outside work directory')
    if any(work.iterdir()):
        raise ValueError(f'Work directory must be empty: {work}')
    (work/'spill').mkdir()
    stats = dict(status='running', format=args.format, started_utc=utc(), phases={}, warnings=[],
                 config=dict(threads=args.threads,memory_limit=args.memory_limit,sample_interval_seconds=args.sample_interval,
                             exact_key_checks=args.exact_keys, expected_columns=EXPECTED_COLUMNS, schema_mode='all VARCHAR'),
                 environment=dict(python=sys.version,duckdb=duckdb.__version__,platform=platform.platform(),
                                  cpu_logical=os.cpu_count(),cpu_physical=psutil.cpu_count(logical=False),
                                  ram_total_bytes=psutil.virtual_memory().total,
                                  runner_name=os.getenv('RUNNER_NAME'),runner_os=os.getenv('RUNNER_OS'),
                                  image_os=os.getenv('ImageOS'),image_version=os.getenv('ImageVersion'),
                                  github_run_id=os.getenv('GITHUB_RUN_ID'),github_repository=os.getenv('GITHUB_REPOSITORY'),
                                  github_sha=os.getenv('GITHUB_SHA')))
    dump(output/'stats.json',stats)
    mon=Monitor(work,output,args.sample_interval)
    con=None
    start=time.perf_counter()
    path=work/f'eudamed-udi-full.{args.format}.gz'
    try:
        with mon.stage('download_or_local_copy',stats):
            if args.local_file:
                shutil.copyfile(args.local_file,path)
                stats['download']=dict(local_file=str(args.local_file),compressed_bytes=size(path),retry_count=0)
            else:
                download(args.format,path,stats,args.attempts,args.retry_wait)
        seconds=stats['phases']['download_or_local_copy']['wall_seconds']
        stats['download']['average_mib_per_second']=round(size(path)/1048576/max(seconds,0.001),3)
        dump(output/'download_metadata.json',stats['download'])
        with mon.stage('compressed_sha256',stats):
            stats['download']['sha256']=sha256(path)
        dump(output/'download_metadata.json',stats['download'])
        with mon.stage('source_audit_and_gzip_validation',stats):
            audit=source_audit(args.format,path)
            audit['compressed_bytes']=size(path)
            audit['compression_ratio']=round(audit['uncompressed_bytes']/size(path),3)
            stats['source']= {k:v for k,v in audit.items() if k not in ('columns','unique_columns')}
            dump(output/'unique_columns.json',audit)
            if audit['column_count'] != EXPECTED_COLUMNS:
                stats['warnings'].append(f'Expected {EXPECTED_COLUMNS} source columns; got {audit["column_count"]}')
            if not (0.8*EXPECTED_ROWS_APPROX <= audit['records'] <= 1.2*EXPECTED_ROWS_APPROX):
                stats['warnings'].append('Source row count differs by more than 20% from guide estimate (7 million)')
        dump(output/'stats.json',stats)
        with mon.stage('duckdb_setup',stats):
            con=duckdb.connect(str(work/'benchmark.duckdb'))
            con.execute(f'SET threads={int(args.threads)}')
            con.execute(f'SET memory_limit={literal(args.memory_limit)}')
            con.execute(f'SET temp_directory={literal(work/"spill")}')
            con.execute('SET preserve_insertion_order=false')
            stats['duckdb_settings']={k:v for k,v in con.execute("SELECT name,value FROM duckdb_settings() WHERE name IN ('threads','memory_limit','temp_directory','max_temp_directory_size','preserve_insertion_order')").fetchall()}
        with mon.stage('duckdb_import',stats):
            names=audit['unique_columns']
            if args.format=='json':
                cols='{'+','.join(literal(k)+": 'VARCHAR'" for k in names)+'}'
                reader=f"read_json({literal(path)}, format='newline_delimited', compression='gzip', records=true, columns={cols}, ignore_errors=false, maximum_object_size={max(16777216, audit['max_json_line_bytes'] * 2)})"
            else:
                reader=f"read_csv({literal(path)}, compression='gzip', header=true, delim=',', quote='\"', escape='\"', all_varchar=true, nullstr='', allow_quoted_nulls=false, strict_mode=true, ignore_errors=false, max_line_size=16777216, buffer_size=67108864)"
            stats['import_sql']='CREATE TABLE udi_raw AS SELECT * FROM '+reader
            con.execute(stats['import_sql'])
        with mon.stage('duckdb_checkpoint',stats):
            con.execute('CHECKPOINT')
        stats['database_bytes_after_checkpoint']=size(work/'benchmark.duckdb')
        with mon.stage('duckdb_validation',stats):
            records=con.execute('SELECT count(*) FROM udi_raw').fetchone()[0]
            schema=[dict(name=x[0],duckdb_type=x[1],nullable=x[2]) for x in con.execute('DESCRIBE udi_raw').fetchall()]
            db_names=[x['name'] for x in schema]
            stats['database_records']=records
            stats['database_column_count']=len(schema)
            dump(output/'duckdb_schema.json',schema)
            if records != audit['records'] or db_names != names:
                raise ValueError('Imported row count or column names/order differ from audited source')
            if not all(x['duckdb_type']=='VARCHAR' for x in schema):
                raise ValueError('Expected all-VARCHAR schema for fair comparison')
        seconds=stats['phases']['duckdb_import']['wall_seconds']
        stats['import_rows_per_second']=round(records/max(seconds,0.001),2)
        stats['import_uncompressed_mib_per_second']=round(audit['uncompressed_bytes']/1048576/max(seconds,0.001),2)
        stats['database_to_uncompressed_ratio']=round(stats['database_bytes_after_checkpoint']/audit['uncompressed_bytes'],5)
        with mon.stage('column_profiling',stats):
            profiles=profile(con,names,records,output,stats)
            if args.format=='json':
                mismatches=[k for k in names if profiles[k]['null_rows'] != audit['columns'][k]['source_null_rows']+audit['columns'][k]['missing_rows']]
                stats['json_null_mismatch_columns']=mismatches
                if mismatches:
                    stats['warnings'].append('Source and imported null counts differ: '+', '.join(mismatches))
        with mon.stage('row_fingerprint',stats):
            args_sql=','.join(ident(k) for k in sorted(names))
            x,y=con.execute(f'SELECT bit_xor(h), sum(h::HUGEINT) FROM (SELECT hash({args_sql}) AS h FROM udi_raw)').fetchone()
            stats['row_fingerprint']=dict(column_order=sorted(names),hash_xor=str(x),hash_sum=str(y),algorithm='DuckDB hash; multiset screening only')
            dump(output/'row_fingerprint.json',stats['row_fingerprint'])
        if args.exact_keys:
            with mon.stage('exact_identifier_checks',stats):
                checks={}
                # Explicit candidate rule; UDI-DI alone is not necessarily a unique key.
                candidates=[k for k in names if re.sub(r'[^a-z0-9]','',k.lower()) in {'uuid','ulid','id','udiid','udiuuid','udidi','basicudidi','deviceid','deviceuuid','versionid'}]
                for k in candidates:
                    q=ident(k)
                    n,d=con.execute(f'SELECT count({q}), count(DISTINCT {q}) FROM udi_raw').fetchone()
                    checks[k]=dict(non_null=n,distinct=d,duplicate_excess=n-d,null_rows=records-n)
                    dump(output/'identifier_checks.json',checks)
                dump(output/'identifier_checks.json',checks)
        with mon.stage('database_close',stats):
            cur=con.execute('PRAGMA database_size')
            stats['duckdb_database_size']=[dict(zip([x[0] for x in cur.description],r)) for r in cur.fetchall()]
            con.close();con=None
        stats['database_final_bytes']=size(work/'benchmark.duckdb')
        stats['status']='success'
    except BaseException as exc:
        stats.update(status='failed',error=str(exc),traceback=traceback.format_exc())
        print(stats['traceback'],file=sys.stderr,flush=True)
    finally:
        if con is not None:
            try: con.close()
            except Exception: pass
        stats['resources']=mon.close()
        stats['process_lifetime_max_rss_bytes']=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
        stats['total_wall_seconds']=round(time.perf_counter()-start,3)
        stats['finished_utc']=utc()
        dump(output/'stats.json',stats)
        if not args.keep_work:
            for f in work.iterdir():
                if f.is_dir(): shutil.rmtree(f)
                else: f.unlink()
        summary=output/'summary.md'
        summary.write_text(f"# {args.format.upper()} UDI bulk benchmark\n\nStatus: **{stats['status']}**\n\n"+
                           '\n'.join(f'- {k}: {stats.get(k)}' for k in ('database_records','database_column_count','database_final_bytes','import_rows_per_second','total_wall_seconds'))+
                           '\n\n## Phase timings\n\n| Phase | Seconds | Peak RSS MiB | Min free disk MiB |\n|---|---:|---:|---:|\n'+
                           '\n'.join(f"| {k} | {v['wall_seconds']} | {v['peak_rss_bytes']/1048576:.1f} | {v['min_disk_free_bytes']/1048576:.1f} |" for k,v in stats['phases'].items())+'\n',encoding='utf-8')
        if os.getenv('GITHUB_STEP_SUMMARY'):
            with open(os.environ['GITHUB_STEP_SUMMARY'],'a',encoding='utf-8') as f: f.write(summary.read_text())
    return 0 if stats['status']=='success' else 1


def compare(root, output):
    root=pathlib.Path(root);output=pathlib.Path(output);output.mkdir(parents=True,exist_ok=True)
    runs={}; schemas={}; profiles={}
    for f in root.rglob('stats.json'):
        s=json.loads(f.read_text()); fmt=s['format']; runs[fmt]=s
        for filename,target in [('unique_columns.json',schemas),('column_profile.json',profiles)]:
            p=f.parent/filename
            if p.exists():target[fmt]=json.loads(p.read_text())
    cols={k:v['unique_columns'] for k,v in schemas.items()}
    a,b=set(cols.get('json',[])),set(cols.get('csv',[]))
    union=dict(by_format=cols,union=sorted(a|b),common=sorted(a&b),json_only=sorted(a-b),csv_only=sorted(b-a),
               both_schemas_available=set(cols)=={'json','csv'},column_counts={k:len(v) for k,v in cols.items()})
    dump(output/'unique_columns_both.json',union)
    result=dict(runs={k:{'status':v['status'],'download':v.get('download'),'source':v.get('source'),'phases':v.get('phases'),
                         'resources':v.get('resources'),'database_final_bytes':v.get('database_final_bytes'),
                         'database_records':v.get('database_records'),'import_rows_per_second':v.get('import_rows_per_second'),
                         'total_wall_seconds':v.get('total_wall_seconds'),'row_fingerprint':v.get('row_fingerprint'),'environment':v.get('environment'),'warnings':v.get('warnings')} for k,v in runs.items()},
                same_snapshot_confirmed=False,snapshot_note='ETags are format-specific. Last-Modified can differ by about 15 minutes; timestamps/row counts alone cannot prove snapshot identity.',
                comparison_note='Column and whole-row fingerprints are order-independent screening checks, not proof of row-level equality. Text formatting and null semantics may differ.')
    if set(runs)=={'json','csv'}:
        result['same_row_count']=runs['json'].get('database_records')==runs['csv'].get('database_records') if all('database_records' in v for v in runs.values()) else None
        result['same_column_set']=a==b if union['both_schemas_available'] else None
        jfp,cfp=(runs[k].get('row_fingerprint') for k in ('json','csv'))
        same_engine=runs['json'].get('environment',{}).get('duckdb')==runs['csv'].get('environment',{}).get('duckdb')
        result['row_fingerprints_match']=jfp==cfp if jfp and cfp and jfp['column_order']==cfp['column_order'] and same_engine else None
    diffs={}
    if set(profiles)=={'json','csv'}:
        for k in sorted(a&b&profiles['json'].keys()&profiles['csv'].keys()):
            x,y=profiles['json'][k],profiles['csv'][k]
            fields=['null_rows','empty_string_rows','approx_distinct_non_null','total_utf8_bytes','hash_xor','hash_sum']
            diffs[k]={f:{'json':x[f],'csv':y[f]} for f in fields if x[f]!=y[f]}
    result['column_profile_differences']={k:v for k,v in diffs.items() if v}
    result['compared_profile_columns']=len(diffs)
    dump(output/'comparison.json',result)
    lines=['# JSON vs CSV UDI benchmark','','| Metric | JSON | CSV |','|---|---:|---:|']
    def metric(s,k):
        for p in k.split('.'):
            s=s.get(p,{}) if isinstance(s,dict) else {}
        return 'n/a' if s=={} or s is None else s
    for label,key in [('Status','status'),('Download bytes','download.compressed_bytes'),('Uncompressed bytes','source.uncompressed_bytes'),('Source rows','source.records'),('Source columns','source.column_count'),('Download seconds','phases.download_or_local_copy.wall_seconds'),('Audit seconds','phases.source_audit_and_gzip_validation.wall_seconds'),('Import seconds','phases.duckdb_import.wall_seconds'),('Checkpoint seconds','phases.duckdb_checkpoint.wall_seconds'),('Import peak RSS bytes','phases.duckdb_import.peak_rss_bytes'),('Peak process RSS bytes','resources.peak_rss_bytes'),('Peak tracked files bytes','resources.peak_tracked_files_bytes'),('Minimum free disk bytes','resources.min_disk_free_bytes'),('Final DuckDB bytes','database_final_bytes'),('Rows per second','import_rows_per_second'),('Total seconds','total_wall_seconds')]:
        lines.append(f'| {label} | {metric(runs.get("json",{}),key)} | {metric(runs.get("csv",{}),key)} |')
    lines+=['',f'Whole-row fingerprints match: {result.get("row_fingerprints_match")}',f'Both source schemas available: {union["both_schemas_available"]}',f'JSON-only columns: {union["json_only"]}',f'CSV-only columns: {union["csv_only"]}',f'Compared column profiles: {len(diffs)}',f'Profiles with differences: {sum(bool(v) for v in diffs.values())}', '',result['snapshot_note'],result['comparison_note']]
    (output/'comparison.md').write_text('\n'.join(lines)+'\n')
    if os.getenv('GITHUB_STEP_SUMMARY'):
        with open(os.environ['GITHUB_STEP_SUMMARY'],'a',encoding='utf-8') as f:f.write('\n'.join(lines)+'\n')
    return 0


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--format',choices=['json','csv'])
    p.add_argument('--output',default='benchmark_artifacts')
    p.add_argument('--work',default='benchmark_work')
    p.add_argument('--local-file',type=pathlib.Path)
    p.add_argument('--threads',type=int,default=2)
    p.add_argument('--memory-limit',default='4GB')
    p.add_argument('--sample-interval',type=float,default=1.0)
    p.add_argument('--attempts',type=int,default=20)
    p.add_argument('--retry-wait',type=float,default=30)
    p.add_argument('--exact-keys',action='store_true')
    p.add_argument('--keep-work',action='store_true')
    p.add_argument('--compare',type=pathlib.Path,help='Compare downloaded benchmark artifact directories')
    a=p.parse_args()
    if a.compare:return compare(a.compare,a.output)
    if not a.format:p.error('--format is required unless --compare is used')
    if a.threads<1 or a.sample_interval<=0 or a.attempts<1 or a.retry_wait<0:p.error('Invalid numeric configuration')
    return benchmark(a)

if __name__=='__main__':
    raise SystemExit(main())
