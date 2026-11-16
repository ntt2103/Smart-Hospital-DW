"""Translate the generated department names at the source."""

from data_sources.department_catalog import SPECIALTIES
from operations.foundation import connect


def localize():
    updates = [(name, department_id, f'DEP-{department_id:02}', f'Synthetic Department {department_id:02}')
               for department_id, name in enumerate(SPECIALTIES, 1)]
    with connect('oltp', 'admin') as source, source.cursor() as cursor:
        cursor.executemany('''UPDATE public.departments SET department_name=%s
            WHERE department_id=%s AND department_code=%s AND department_name=%s''', updates)
        return cursor.rowcount


if __name__ == '__main__':
    print(f'Localized departments: {localize()}', flush=True)
