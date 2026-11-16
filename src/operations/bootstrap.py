"""Compose startup jobs. Existing source data is never replaced or reseeded."""
import argparse
import json
import os
import time
from pathlib import Path

from operations.foundation import ROOT, connect, setup

RUNTIME = Path(os.environ.get('HOSPITAL_RUNTIME_DIR', ROOT / 'artifacts/runtime'))


def prepare_source():
    from data_sources.generator.historical import LOAD_ORDER
    from data_sources.generator.phase5 import GENERATOR_VERSION, Config, write_dataset
    from data_sources.loader import load_dataset
    from psycopg import sql

    directory = RUNTIME / f'dataset-v{GENERATOR_VERSION}'
    with connect('oltp', 'admin') as source:
        populated = any(source.execute(sql.SQL('SELECT EXISTS(SELECT 1 FROM public.{})').format(
            sql.Identifier(table))).fetchone()[0] for table in LOAD_ORDER)
        receipts = source.execute("SELECT to_regclass('_seed.datasets') IS NOT NULL").fetchone()[0]
        known = source.execute('SELECT dataset_sha256 FROM _seed.datasets').fetchall() if receipts else []
        manifest = None
        resume = False
        previous_directories = sorted(path for path in RUNTIME.glob('dataset-v*') if path != directory)
        for candidate in (directory, *previous_directories, RUNTIME / 'dataset'):
            manifest_path = candidate / 'manifest.json'
            if manifest_path.exists() and known:
                saved = json.loads(manifest_path.read_text(encoding='utf-8'))
                if not any(row[0] == saved['business_sha256'] for row in known):
                    continue
                loaded = source.execute('SELECT coalesce(sum(row_count),0) FROM _seed.chunks WHERE dataset_sha256=%s',
                                        (saved['business_sha256'],)).fetchone()[0]
                resume = loaded < saved['oltp_total_rows']
                manifest = saved
                directory = candidate
                break
        if resume:
            print('Resuming the dataset recorded by source receipts.', flush=True)
            load_dataset(source, directory, isolated_bench=True)
        elif not populated:
            config = Config(
                encounters_per_day=int(os.environ.get('BOOTSTRAP_ENCOUNTERS_PER_DAY', '6000')),
                horizon_days=int(os.environ.get('BOOTSTRAP_HORIZON_DAYS', '180')),
                as_of=os.environ.get('SYNTHETIC_AS_OF', Config.as_of),
                seed=int(os.environ.get('SYNTHETIC_RANDOM_SEED', str(Config.seed))))
            print('Preparing synthetic dataset on an empty source.', flush=True)
            manifest = write_dataset(directory, config)
            load_dataset(source, directory, isolated_bench=True)
        else:
            print('Existing source detected; skipping generation and loading.', flush=True)
            # Derive the reporting range from actual data, independent of an old snapshot path.
            start, end = source.execute("""SELECT min((created_at AT TIME ZONE 'Asia/Ho_Chi_Minh')::date),
                max((created_at AT TIME ZONE 'Asia/Ho_Chi_Minh')::date) FROM encounters""").fetchone()
            manifest = manifest or {'report_start_date': str(start) if start else '2026-05-06',
                                    'report_end_date': str(end) if end else '2026-11-01'}
            recorded = ROOT / 'artifacts/phase5/dataset_manifest.json'
            if recorded.exists():
                frozen = json.loads(recorded.read_text(encoding='utf-8'))
                if any(row[0] == frozen.get('business_sha256') for row in known):
                    manifest = frozen
    (RUNTIME / 'manifest.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')


def database():
    from batch_pipeline.jobs import batch, near_rt
    RUNTIME.mkdir(parents=True, exist_ok=True)
    # One bootstrap process per project; release automatically on process/connection failure.
    with connect('dwh', 'admin') as lock:
        lock.execute('SELECT pg_advisory_lock(12447000)')
        lock.commit()
        setup()
        prepare_source()
        batch.setup()
        near_rt.setup()
        with connect('dwh', 'etl') as warehouse:
            ready = warehouse.execute("SELECT EXISTS(SELECT 1 FROM ops.pipeline_runs WHERE pipeline_name='hospital_batch' AND status='SUCCEEDED')").fetchone()[0]
        if not ready:
            print('Running initial warehouse load; large datasets may take several minutes.', flush=True)
            batch.execute('initial')
        else:
            print('Warehouse already initialized; keeping existing facts.', flush=True)
        near_rt.refresh()
    print('Database initialization complete.', flush=True)


def dashboards():
    from analytics.provision import provision
    os.environ.setdefault('ANALYTICS_OUTPUT_DIR', str(RUNTIME))
    workload = None
    workload_path = RUNTIME/'outpatient-workload.json'
    if workload_path.exists():
        saved = json.loads(workload_path.read_text(encoding='utf-8'))
        with connect('dwh','reporter') as warehouse:
            arrivals = warehouse.execute('''SELECT coalesce(sum(arrival_count),0) FROM mart.outpatient_arrivals_daily
                WHERE report_date BETWEEN %s AND %s''', (saved['report_start_date'], saved['report_end_date'])).fetchone()[0]
        if arrivals >= saved['counts']['encounters']:
            workload = saved
    provision(5, Path(os.environ.get('SYNTHETIC_MANIFEST', str(RUNTIME / 'manifest.json'))), workload)
    print('Metabase dashboards ready.', flush=True)


def topics():
    from streaming.producer import topics as create_topics
    for attempt in range(12):
        try:
            print(json.dumps({'topics': create_topics()}), flush=True)
            return
        except Exception:
            if attempt == 11:
                raise
            print('Kafka metadata not ready; retrying topic initialization.', flush=True)
            time.sleep(5)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['database', 'dashboards', 'topics'])
    args = parser.parse_args()
    {'database': database, 'dashboards': dashboards, 'topics': topics}[args.command]()
