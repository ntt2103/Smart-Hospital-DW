"""Operational outpatient and laboratory updates on registration-managed visits."""
from datetime import datetime, timezone

from psycopg import sql
from psycopg.rows import dict_row

from booking.errors import BookingError
from booking.reception import event
from operations.foundation import connect
from streaming.common import stamp


VISIT_ACTIONS = {
    'start': ('CHECKED_IN', 'IN_CONSULTATION', 'consultation_started_at'),
    'complete': ('IN_CONSULTATION', 'COMPLETED', 'consultation_completed_at'),
}
ORDER_ACTIONS = {
    'collect': (('ORDERED',), 'COLLECTED', 'collected_at', 'sample_collected'),
    'process': (('COLLECTED',), 'PROCESSING', 'processing_started_at', 'processing_started'),
    'complete': (('PROCESSING',), 'COMPLETED', 'result_completed_at', 'result_completed'),
    'cancel': (('ORDERED', 'COLLECTED', 'PROCESSING'), 'CANCELLED', 'status_changed_at', 'cancelled'),
}
LAB_EVENT_FIELDS = {
    'order_created': (),
    'sample_collected': ('collected_at',),
    'processing_started': ('collected_at', 'processing_started_at'),
    'result_completed': ('collected_at', 'processing_started_at', 'result_completed_at'),
    'cancelled': ('collected_at', 'processing_started_at', 'status_changed_at'),
}
LAB_FIELDS = (
    'lab_order_id', 'encounter_id', 'lab_test_type_id', 'test_name', 'status', 'ordered_at',
    'collected_at', 'processing_started_at', 'result_completed_at', 'status_changed_at',
)
LAB_COLUMNS = '''l.lab_order_id, l.encounter_id, l.lab_test_type_id, t.test_name, l.status,
    l.ordered_at, l.collected_at, l.processing_started_at, l.result_completed_at, l.status_changed_at'''


def _json_fields(row, fields):
    values = {key: row[key] for key in fields}
    for key, value in values.items():
        if isinstance(value, datetime):
            values[key] = stamp(value.astimezone(timezone.utc))
    return values


def _require_role(actor, *roles):
    if not actor or actor.get('role') not in roles:
        raise BookingError('Tài khoản không có quyền thực hiện thao tác này.', 403)


def _validate_id(identifier):
    if type(identifier) is not int or not 1 <= identifier <= 9007199254740991:
        raise BookingError('Mã phải là số nguyên dương hợp lệ.')


def queue(actor):
    """List actionable visits for the assigned doctor or orders for the lab team."""
    _require_role(actor, 'DOCTOR', 'LAB')
    result = {'visits': [], 'orders': [], 'test_types': []}
    with connect('oltp', 'reader') as connection, connection.cursor(row_factory=dict_row) as cursor:
        if actor['role'] == 'DOCTOR':
            visits = cursor.execute('''SELECT e.encounter_id, e.department_id, e.doctor_id,
                    p.patient_code, r.request->>'patient_name' AS patient_name, d.department_name,
                    e.status, e.checked_in_at, e.consultation_started_at, e.consultation_completed_at
                FROM public.booking_registrations r JOIN public.encounters e USING (encounter_id)
                JOIN public.patients p ON p.patient_id=e.patient_id
                JOIN public.departments d ON d.department_id=e.department_id
                WHERE e.encounter_type='OUTPATIENT' AND e.department_id=%s AND e.doctor_id=%s
                  AND e.status IN ('CHECKED_IN', 'IN_CONSULTATION')
                ORDER BY e.checked_in_at, e.encounter_id LIMIT 100''',
                (actor['department_id'], actor['doctor_id'])).fetchall()
            result['visits'] = [_json_fields(row, row) for row in visits]
            result['test_types'] = cursor.execute('''SELECT lab_test_type_id, test_name
                FROM public.lab_test_types WHERE is_active ORDER BY test_name, lab_test_type_id''').fetchall()
        else:
            orders = cursor.execute(f'''SELECT {LAB_COLUMNS}, p.patient_code, d.department_name,
                    r.request->>'patient_name' AS patient_name
                FROM public.lab_orders l JOIN public.lab_test_types t USING (lab_test_type_id)
                JOIN public.encounters e ON e.encounter_id=l.encounter_id
                JOIN public.booking_registrations r ON r.encounter_id=e.encounter_id
                JOIN public.patients p ON p.patient_id=e.patient_id
                JOIN public.departments d ON d.department_id=l.department_id
                WHERE e.encounter_type='OUTPATIENT' AND l.status IN ('ORDERED', 'COLLECTED', 'PROCESSING')
                ORDER BY l.ordered_at, l.lab_order_id LIMIT 100''').fetchall()
            result['orders'] = [_json_fields(row, row) for row in orders]
    return result


def progress(connection, encounter_id):
    """Read the milestones of a visit after the caller has checked ownership."""
    with connection.cursor(row_factory=dict_row) as cursor:
        visit = cursor.execute(f'''SELECT e.encounter_id, e.status, e.checked_in_at,
                e.consultation_started_at, e.consultation_completed_at,
                COALESCE((SELECT jsonb_agg(orders ORDER BY orders.ordered_at, orders.lab_order_id)
                    FROM (SELECT {LAB_COLUMNS}
                          FROM public.lab_orders l JOIN public.lab_test_types t USING (lab_test_type_id)
                          WHERE l.encounter_id=e.encounter_id) orders), '[]'::jsonb) AS orders
            FROM public.encounters e WHERE e.encounter_id=%s AND e.encounter_type='OUTPATIENT' ''',
            (encounter_id,)).fetchone()
    return _json_fields(visit, visit) if visit is not None else None


def _assigned_visit(cursor, actor, encounter_id):
    row = cursor.execute('''SELECT e.encounter_id, e.patient_id, e.department_id, e.doctor_id,
            e.encounter_type, e.appointment_id, e.parent_encounter_id, e.status, e.checked_in_at,
            e.consultation_started_at, e.consultation_completed_at, e.status_changed_at
        FROM public.encounters e JOIN public.booking_registrations r USING (encounter_id)
        WHERE e.encounter_id=%s AND e.encounter_type='OUTPATIENT'
          AND e.department_id=%s AND e.doctor_id=%s FOR UPDATE OF e''',
        (encounter_id, actor['department_id'], actor['doctor_id'])).fetchone()
    if row is None:
        raise BookingError('Không tìm thấy lượt khám được phân công.', 404)
    return row


def _record_history(cursor, actor, encounter_id, lab_order_id, previous, current, now):
    cursor.execute('''INSERT INTO care.status_history
        (actor_user_id, encounter_id, lab_order_id, previous_status, new_status, occurred_at)
        VALUES (%s, %s, %s, %s, %s, %s)''',
        (actor['user_id'], encounter_id, lab_order_id, previous, current, now))


def _write_time(cursor, earliest):
    now = cursor.execute('SELECT clock_timestamp() AS now').fetchone()['now']
    if now < earliest:
        raise BookingError('Đồng hồ cơ sở dữ liệu đang đồng bộ. Vui lòng thử lại sau.', 503)
    return now


def _set_status(cursor, table, key, identifier, row, status, milestone):
    now = _write_time(cursor, row['status_changed_at'])
    updates = {'status': status, 'status_changed_at': now, milestone: now}
    columns = sql.SQL(', ').join(sql.SQL('{} = %s').format(sql.Identifier(column)) for column in updates)
    cursor.execute(sql.SQL('UPDATE public.{} SET {} WHERE {} = %s').format(
        sql.Identifier(table), columns, sql.Identifier(key)), (*updates.values(), identifier))
    row.update(updates)
    return now


def update_visit(actor, encounter_id, action):
    _require_role(actor, 'DOCTOR')
    _validate_id(encounter_id)
    if not isinstance(action, str) or action not in VISIT_ACTIONS:
        raise BookingError('Thao tác lượt khám không hợp lệ.')
    previous, current, milestone = VISIT_ACTIONS[action]
    with connect('oltp', 'writer') as connection, connection.cursor(row_factory=dict_row) as cursor:
        visit = _assigned_visit(cursor, actor, encounter_id)
        if visit[milestone] is not None:
            return progress(connection, encounter_id)
        if visit['status'] != previous:
            raise BookingError('Lượt khám chưa ở trạng thái phù hợp cho thao tác này.', 409)
        now = _set_status(cursor, 'encounters', 'encounter_id', encounter_id, visit, current, milestone)
        _record_history(cursor, actor, encounter_id, None, previous, current, now)
        if action == 'start':
            fields = ('encounter_id', 'doctor_id', 'patient_id', 'department_id', 'encounter_type',
                      'appointment_id', 'parent_encounter_id', 'checked_in_at', 'consultation_started_at')
            event(connection, 'consultation_started', encounter_id, _json_fields(visit, fields), now)
        return progress(connection, encounter_id)


def _lab_event(connection, kind, order, now):
    fields = ('lab_order_id', 'encounter_id', 'patient_id', 'department_id', 'lab_test_type_id',
              'target_tat_minutes_at_order', 'ordered_at', 'status') + LAB_EVENT_FIELDS[kind]
    event(connection, kind, order['lab_order_id'], _json_fields(order, fields), now)


def create_order(actor, encounter_id, data):
    from booking.service import request_id

    _require_role(actor, 'DOCTOR')
    _validate_id(encounter_id)
    if not isinstance(data, dict) or set(data) != {'request_id', 'lab_test_type_id'}:
        raise BookingError('Cần mã yêu cầu và loại xét nghiệm.')
    command = request_id(data['request_id'])
    test_id = data['lab_test_type_id']
    _validate_id(test_id)
    with connect('oltp', 'writer') as connection, connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))', (command,))
        visit = _assigned_visit(cursor, actor, encounter_id)
        existing = cursor.execute(f'''SELECT {LAB_COLUMNS}
            FROM care.lab_order_requests r JOIN public.lab_orders l USING (lab_order_id)
            JOIN public.lab_test_types t USING (lab_test_type_id) WHERE r.request_id=%s''', (command,)).fetchone()
        if existing is not None:
            if existing['encounter_id'] != encounter_id or existing['lab_test_type_id'] != test_id:
                raise BookingError('Mã yêu cầu đã dùng cho chỉ định khác.', 409)
            return _json_fields(existing, LAB_FIELDS)
        if visit['status'] != 'IN_CONSULTATION':
            raise BookingError('Chỉ có thể tạo chỉ định trong khi đang khám.', 409)
        test = cursor.execute('''SELECT test_name, default_tat_minutes FROM public.lab_test_types
            WHERE lab_test_type_id=%s AND is_active''', (test_id,)).fetchone()
        if test is None:
            raise BookingError('Không tìm thấy loại xét nghiệm đang hoạt động.', 404)
        now = _write_time(cursor, visit['consultation_started_at'])
        order = cursor.execute('''INSERT INTO public.lab_orders
            (encounter_id, department_id, lab_test_type_id, status, ordered_at, status_changed_at,
             target_tat_minutes_at_order, created_at, updated_at)
            VALUES (%s, %s, %s, 'ORDERED', %s, %s, %s, %s, %s)
            RETURNING lab_order_id, encounter_id, department_id, lab_test_type_id, status, ordered_at,
                      collected_at, processing_started_at, result_completed_at, status_changed_at, target_tat_minutes_at_order''',
            (encounter_id, visit['department_id'], test_id, now, now, test['default_tat_minutes'], now, now)).fetchone()
        order.update(test_name=test['test_name'], patient_id=visit['patient_id'])
        order_id = order['lab_order_id']
        cursor.execute('INSERT INTO care.lab_order_requests(request_id, lab_order_id) VALUES (%s, %s)',
                       (command, order_id))
        _record_history(cursor, actor, encounter_id, order_id, None, 'ORDERED', now)
        _lab_event(connection, 'order_created', order, now)
        return _json_fields(order, LAB_FIELDS)


def update_order(actor, lab_order_id, action):
    _require_role(actor, 'LAB')
    _validate_id(lab_order_id)
    if not isinstance(action, str) or action not in ORDER_ACTIONS:
        raise BookingError('Thao tác xét nghiệm không hợp lệ.')
    previous_states, current, milestone, kind = ORDER_ACTIONS[action]
    with connect('oltp', 'writer') as connection, connection.cursor(row_factory=dict_row) as cursor:
        order = cursor.execute(f'''SELECT {LAB_COLUMNS}, e.patient_id, l.department_id, l.target_tat_minutes_at_order
            FROM public.lab_orders l JOIN public.lab_test_types t USING (lab_test_type_id)
            JOIN public.encounters e ON e.encounter_id=l.encounter_id
            JOIN public.booking_registrations r ON r.encounter_id=e.encounter_id
            WHERE l.lab_order_id=%s AND e.encounter_type='OUTPATIENT' FOR UPDATE OF l''', (lab_order_id,)).fetchone()
        if order is None:
            raise BookingError('Không tìm thấy chỉ định xét nghiệm.', 404)
        previous = order['status']
        already_applied = previous == current or (action != 'cancel' and order[milestone] is not None)
        if already_applied:
            return _json_fields(order, LAB_FIELDS)
        if previous not in previous_states:
            raise BookingError('Xét nghiệm chưa ở trạng thái phù hợp cho thao tác này.', 409)
        now = _set_status(cursor, 'lab_orders', 'lab_order_id', lab_order_id, order, current, milestone)
        _record_history(cursor, actor, order['encounter_id'], lab_order_id, previous, current, now)
        _lab_event(connection, kind, order, now)
        return _json_fields(order, LAB_FIELDS)
