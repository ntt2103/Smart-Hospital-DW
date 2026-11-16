"""Publish simulated agreement counts for a receipt-verified v5 synthetic seed."""
import argparse
import json
from pathlib import Path

from data_sources.generator.case_mix import (
    COMMON_AGREEMENT, COMMON_DIAGNOSIS_COUNT, DIAGNOSIS_NAMES, OTHER_AGREEMENT, DiagnosisMix,
)
from operations.foundation import connect


def publish(manifest):
    if manifest.get('generator_version') != 5 or manifest.get('synthetic_only') is not True:
        raise ValueError('A version 5 synthetic dataset manifest is required')
    digest = manifest['business_sha256']
    expected = {table: definition['rows'] for table, definition in manifest['tables'].items()}
    outpatient_limit = manifest['derived_counts']['outpatient_encounters']
    catalog_size = expected['diagnoses']
    with connect('oltp', 'admin') as source:
        receipts = dict(source.execute('''SELECT source_table, sum(row_count) FROM _seed.chunks
            WHERE dataset_sha256=%s GROUP BY source_table''', (digest,)).fetchall())
        if receipts != expected:
            raise ValueError('Seed receipts do not cover the supplied synthetic manifest')

    with connect('dwh', 'admin') as warehouse:
        warehouse.execute('SELECT pg_advisory_xact_lock(12447866)')
        with warehouse.cursor() as cursor:
            cursor.executemany('''INSERT INTO dw.demo_diagnosis_names VALUES (%s,%s)
                ON CONFLICT (diagnosis_code) DO UPDATE SET diagnosis_name=EXCLUDED.diagnosis_name''',
                [(entry['diagnosis_code'], entry['diagnosis_name'])
                 for entry in DiagnosisMix(len(DIAGNOSIS_NAMES), manifest['seed']).catalog()])
        if warehouse.execute('SELECT EXISTS(SELECT 1 FROM dw.demo_diagnosis_comparison_daily WHERE dataset_sha256<>%s)',
                             (digest,)).fetchone()[0]:
            raise ValueError('This warehouse already contains a simulation for another seed')
        warehouse.execute('DELETE FROM dw.demo_diagnosis_comparison_daily WHERE dataset_sha256=%s', (digest,))
        result = warehouse.execute('''
            WITH visits AS MATERIALIZED (
              SELECT encounter_id, department_sk, consultation_started_at,
                     (consultation_completed_at AT TIME ZONE 'Asia/Ho_Chi_Minh')::date AS report_date
              FROM dw.fact_encounter
              WHERE encounter_type='OUTPATIENT' AND status='COMPLETED'
                AND preliminary_diagnosis_sk IS NULL AND encounter_id<=%(outpatient_limit)s
                AND consultation_completed_at >= %(start)s::date::timestamp AT TIME ZONE 'Asia/Ho_Chi_Minh'
                AND consultation_completed_at < (%(end)s::date+1)::timestamp AT TIME ZONE 'Asia/Ho_Chi_Minh'
            ), legacy_diagnoses AS MATERIALIZED (
              SELECT b.encounter_id, b.diagnosis_sk, b.diagnosis_id, b.recorded_at
              FROM dw.bridge_encounter_diagnosis b
              JOIN dw.dim_diagnosis d USING (diagnosis_sk)
              JOIN dw.demo_diagnosis_names n ON n.diagnosis_code=d.diagnosis_code
              WHERE b.is_active AND b.is_primary AND b.encounter_id<=%(outpatient_limit)s
                AND b.diagnosis_id=mod(b.encounter_id,%(catalog_size)s)+1
                AND d.diagnosis_name='Synthetic diagnosis '||substring(d.diagnosis_code FROM '^SYN-DX-([0-9]{3})$')
            )
            INSERT INTO dw.demo_diagnosis_comparison_daily
              (report_date, department_sk, diagnosis_sk, dataset_sha256, comparable_count, matching_count)
            SELECT v.report_date, v.department_sk, b.diagnosis_sk, %(digest)s, count(*),
                   count(*) FILTER (WHERE mod(('x'||substr(md5(%(digest)s||':'||v.encounter_id),1,8))::bit(32)::bigint,100)
                     < CASE WHEN b.diagnosis_id<=%(common_count)s THEN %(common_pct)s ELSE %(other_pct)s END)
            FROM visits v JOIN legacy_diagnoses b
              ON b.encounter_id=v.encounter_id AND b.recorded_at=v.consultation_started_at
            GROUP BY v.report_date, v.department_sk, b.diagnosis_sk
            ''', {'digest': digest, 'outpatient_limit': outpatient_limit, 'catalog_size': catalog_size,
                  'start': manifest['report_start_date'], 'end': manifest['report_end_date'],
                  'common_count': COMMON_DIAGNOSIS_COUNT, 'common_pct': round(100 * COMMON_AGREEMENT),
                  'other_pct': round(100 * OTHER_AGREEMENT)})
        if not result.rowcount:
            raise ValueError('No eligible v5 synthetic encounters were found in the warehouse')
        return result.rowcount


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('manifest', type=Path)
    args = parser.parse_args()
    print(json.dumps({'published_groups': publish(json.loads(args.manifest.read_text(encoding='utf-8')))}))
