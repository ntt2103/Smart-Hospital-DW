"""Update generated TEST names at the source while retaining catalog keys."""
import re

from data_sources.generator.lab_catalog import lab_test_name
from operations.foundation import connect


def localize():
    with connect('oltp', 'admin') as source:
        candidates = source.execute('SELECT test_code, test_name FROM public.lab_test_types').fetchall()
        updates = []
        for code, current in candidates:
            match = re.fullmatch(r'TEST-([0-9]{2,})', code)
            if match and int(match[1]) > 0 and current == f'Synthetic Test {match[1]}':
                updates.append((lab_test_name(int(match[1])), code, current))
        with source.cursor() as cursor:
            cursor.executemany('''UPDATE public.lab_test_types SET test_name=%s
                WHERE test_code=%s AND test_name=%s''', updates)
            return cursor.rowcount if updates else 0


if __name__ == '__main__':
    print(f'Localized lab test types: {localize()}', flush=True)
