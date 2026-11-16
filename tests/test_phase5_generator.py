import contextlib
import csv
import io
import tempfile
import unittest
from collections import Counter
from pathlib import Path

from data_sources.generator.historical import VN, moment
from data_sources.generator.phase5 import Config, Workload, write_dataset
from data_quality.source_checks import validate


def read_fixture(directory, manifest):
    tables={}
    for table,definition in manifest['tables'].items():
        rows=[]
        for chunk in definition['chunks']:
            with (directory/chunk['path']).open(newline='',encoding='utf-8') as source:
                for values in csv.reader(source):
                    row={}
                    for key,value in zip(definition['columns'],values):
                        row[key]=None if value=='\\N' else value=='True' if value in ('True','False') else int(value) if key.endswith('_id') or key in ('target_tat_minutes_at_order','default_tat_minutes') else value
                    rows.append(row)
        tables[table]=rows
    return {'manifest':manifest,'tables':tables}


class Phase5GeneratorTests(unittest.TestCase):
    def test_count_is_driven_by_daily_visits(self):
        counts=Config().counts()
        self.assertEqual(counts['encounters'],1080000)
        self.assertEqual(counts['inpatient_encounters']+counts['outpatient_encounters'],1080000)
        self.assertEqual(counts['lab_orders'],3024000)

    def test_clean_streamed_fixture_and_chunk_independence(self):
        config=Config(encounters_per_day=30,horizon_days=30)
        with tempfile.TemporaryDirectory() as a,tempfile.TemporaryDirectory() as b,contextlib.redirect_stdout(io.StringIO()):
            first=write_dataset(a,config,37)
            second=write_dataset(b,config,113)
            self.assertEqual(first['business_sha256'],second['business_sha256'])
            self.assertEqual(first['counts']['encounters'],900)
            fixture = read_fixture(Path(a), first)
            self.assertEqual(validate(fixture), [])
            self.assertEqual(len(first['tables']),13)
            self.assertNotEqual(first['core_source_rows'],5000000)
            tables = fixture['tables']
            catalog = {row['diagnosis_code']: row['diagnosis_name'] for row in tables['diagnoses']}
            self.assertEqual(len(catalog), 120)
            self.assertEqual(catalog['SYN-DX-001'], 'Tăng huyết áp nguyên phát')
            primary = {row['encounter_id']: row for row in tables['encounter_diagnoses']
                       if row['is_primary'] and row['is_active']}
            visits = [row for row in tables['encounters'] if row['encounter_type'] == 'OUTPATIENT']
            matching = 0
            for visit in visits:
                final = primary[visit['encounter_id']]
                self.assertEqual(final['recorded_at'], visit['consultation_completed_at'])
                matching += final['diagnosis_id'] == visit['preliminary_diagnosis_id']
            self.assertGreater(matching, .70 * len(visits))
            self.assertLess(matching, .90 * len(visits))
            by_date = Counter(moment(row['checked_in_at']).astimezone(VN).date() for row in visits)
            self.assertGreater(max(by_date.values()), 3 * min(by_date.values()))
            self.assertGreater(len({count for day, count in by_date.items() if day.weekday() == 0}), 1)
            labs = Counter((row['department_id'], row['lab_test_type_id']) for row in tables['lab_orders'])
            self.assertGreater(labs[3,18], 2 * labs[3,1])
            self.assertGreater(labs[4,1], 2 * labs[4,18])
            cases = Counter((visit['department_id'], primary[visit['encounter_id']]['diagnosis_id']) for visit in visits)
            self.assertGreater(cases[3,1], cases[3,3])
            self.assertGreater(cases[4,3], cases[4,1])

    def test_capacity_failure_never_trims(self):
        config=Config(encounters_per_day=40,horizon_days=30,target_bed_utilization=1)
        with self.assertRaises(ValueError): config.validate()

    def test_maintenance_does_not_close_an_entire_department(self):
        with tempfile.TemporaryDirectory() as directory:
            workload=Workload(Config(),Path(directory)/'contexts.sqlite3')
            try:
                for dept in range(1,11):
                    self.assertTrue(any(d==dept and bed not in workload.maintenance_beds for bed,d in workload.bed_depts.items()))
            finally:
                workload.db.close()


if __name__=='__main__': unittest.main()
