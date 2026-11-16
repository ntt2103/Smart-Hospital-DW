"""Append a dated outpatient scenario to a receipt-verified synthetic source."""
import argparse
import json
import os
import tempfile
from collections import defaultdict
from contextlib import closing
from datetime import date, datetime, time, timedelta
from pathlib import Path

from psycopg import sql
from psycopg.types.json import Jsonb

from data_sources.department_catalog import SPECIALTIES
from data_sources.generator.phase5 import Config, GENERATOR_VERSION, Workload, VN
from operations.foundation import ROOT, connect


def catalog_size(source, table, key, code_column, prefix, width):
    rows = source.execute(sql.SQL('SELECT {}, {} FROM public.{} WHERE is_active ORDER BY {}').format(
        sql.Identifier(key), sql.Identifier(code_column), sql.Identifier(table), sql.Identifier(key)
    )).fetchall()
    if rows != [(i, f'{prefix}{i:0{width}}') for i in range(1, len(rows)+1)]:
        raise ValueError(f'{table} does not match the synthetic code catalog')
    return len(rows)


def copy_rows(source, table, rows):
    first = next(rows, None)
    if first is None:
        return 0
    columns = list(first)
    statement = sql.SQL('COPY public.{} ({}) FROM STDIN').format(
        sql.Identifier(table), sql.SQL(',').join(map(sql.Identifier, columns)))
    count = 1
    with source.cursor().copy(statement) as copy:
        copy.write_row([first[column] for column in columns])
        for row in rows:
            copy.write_row([row[column] for column in columns])
            count += 1
    return count


def append(source, manifest, start, end, daily_visits, seed):
    base_end = date.fromisoformat(manifest['report_end_date'])
    if manifest.get('synthetic_only') is not True or start <= base_end or end <= start:
        raise ValueError('Choose at least two days after the verified synthetic history')
    digest = manifest['business_sha256']
    source.execute('SELECT pg_advisory_xact_lock(12447867)')
    if not source.execute('SELECT dataset_sha256 FROM _seed.datasets WHERE dataset_sha256=%s', (digest,)).fetchone():
        raise ValueError('No receipt matches the supplied synthetic dataset')
    source.execute('''CREATE TABLE IF NOT EXISTS _seed.outpatient_workloads (
      start_date DATE NOT NULL, end_date DATE NOT NULL, base_dataset TEXT NOT NULL REFERENCES _seed.datasets,
      seed BIGINT NOT NULL, daily_visits INTEGER NOT NULL, report JSONB NOT NULL,
      PRIMARY KEY (start_date, end_date))''')
    previous = source.execute('''SELECT start_date, end_date, base_dataset, seed, daily_visits, report
        FROM _seed.outpatient_workloads WHERE start_date<=%s AND end_date>=%s''', (end, start)).fetchall()
    if previous:
        if len(previous) == 1 and previous[0][:5] == (start, end, digest, seed, daily_visits):
            return previous[0][5]
        raise ValueError('This date range overlaps another outpatient workload')

    start_at = datetime.combine(start, time.min, VN)
    end_at = datetime.combine(end+timedelta(days=1), time.min, VN)
    now = source.execute('SELECT clock_timestamp()').fetchone()[0]
    if end_at > now:
        raise ValueError('The outpatient workload must end before the source clock')
    if source.execute('SELECT EXISTS(SELECT 1 FROM public.encounters WHERE checked_in_at>=%s AND checked_in_at<%s)',
                      (start_at, end_at)).fetchone()[0]:
        raise ValueError('The chosen date range already contains check-ins')

    if catalog_size(source, 'departments', 'department_id', 'department_code', 'DEP-', 2) != len(SPECIALTIES):
        raise ValueError('The workload requires the complete synthetic department catalog')
    config = Config(encounters_per_day=daily_visits, horizon_days=(end-start).days+1,
                    as_of=end_at.isoformat(), seed=seed, inpatient_fraction=0, appointments_per_encounter=0,
                    diagnoses=catalog_size(source, 'diagnoses', 'diagnosis_id', 'diagnosis_code', 'SYN-DX-', 3),
                    lab_test_types=catalog_size(source, 'lab_test_types', 'lab_test_type_id', 'test_code', 'TEST-', 3))
    patients = [row[0] for row in source.execute('''SELECT patient_id FROM public.patients
        WHERE is_active AND starts_with(patient_code,'SYN-') AND date_of_birth<%s ORDER BY patient_id LIMIT %s''',
        (start, config.counts()['patients']))]
    doctors = defaultdict(list)
    for dept, identifier in source.execute('''SELECT department_id,doctor_id FROM public.doctors
        WHERE is_active AND starts_with(doctor_code,'DOC-') ORDER BY doctor_id'''):
        doctors[dept].append(identifier)
    if not patients or any(not doctors[i] for i in range(1,len(SPECIALTIES)+1)):
        raise ValueError('The source needs active synthetic patients and doctors')
    targets = dict(source.execute('SELECT lab_test_type_id,default_tat_minutes FROM public.lab_test_types'))
    keys = [row[0] for row in source.execute('''SELECT nextval(pg_get_serial_sequence('public.encounters','encounter_id'))
        FROM generate_series(1,%s)''', (config.counts()['encounters'],))]

    with tempfile.TemporaryDirectory() as temp:
        load = Workload(config, Path(temp)/'workload.sqlite3')
        with closing(load.db):
            if any(targets.get(i) != load.target(i) for i in range(1,config.lab_test_types+1)):
                raise ValueError('The source lab targets differ from those used by the generator')
            assigned_doctors = {}

            def visits():
                for row in load.iter_table('encounters'):
                    local_id = row['encounter_id']
                    pool = doctors[row['department_id']]
                    assigned_doctors[local_id] = pool[(row['doctor_id']-1)%len(pool)]
                    yield dict(row, encounter_id=keys[local_id-1], doctor_id=assigned_doctors[local_id],
                               patient_id=patients[(row['patient_id']-1)%len(patients)], updated_at=now)

            def related_rows(table, primary_key):
                for row in load.iter_table(table):
                    local_id = row['encounter_id']
                    if table == 'encounter_doctors':
                        if row['role'] != 'PRIMARY' or not row['is_active']:
                            continue
                        row['doctor_id'] = assigned_doctors[local_id]
                    del row[primary_key]
                    yield dict(row, encounter_id=keys[local_id-1], updated_at=now)

            counts = {'encounters':copy_rows(source, 'encounters', visits())}
            for table, primary_key in [('encounter_doctors','association_id'),('encounter_diagnoses','association_id'),
                                       ('lab_orders','lab_order_id')]:
                counts[table] = copy_rows(source, table, related_rows(table, primary_key))

    report = {'report_start_date':start.isoformat(), 'report_end_date':end.isoformat(), 'synthetic_only':True,
              'seed':seed, 'encounters_per_day':daily_visits, 'generator_version':GENERATOR_VERSION, 'counts':counts}
    source.execute('INSERT INTO _seed.outpatient_workloads VALUES (%s,%s,%s,%s,%s,%s)',
                   (start, end, digest, seed, daily_visits, Jsonb(report)))
    return report


def main():
    runtime = Path(os.environ.get('HOSPITAL_RUNTIME_DIR', ROOT/'artifacts/runtime'))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start', type=date.fromisoformat, required=True)
    parser.add_argument('--end', type=date.fromisoformat, required=True)
    parser.add_argument('--encounters-per-day', type=int, default=600)
    parser.add_argument('--seed', type=int, default=20261116)
    args = parser.parse_args()
    manifest = json.loads((runtime/'manifest.json').read_text(encoding='utf-8'))
    with connect('oltp','admin') as source:
        report = append(source, manifest, args.start, args.end, args.encounters_per_day, args.seed)
    output = runtime/'outpatient-workload.json'
    temporary = output.with_suffix('.json.tmp')
    temporary.write_text(json.dumps(report, indent=2), encoding='utf-8')
    temporary.replace(output)
    print(json.dumps(report), flush=True)


if __name__ == '__main__':
    main()
