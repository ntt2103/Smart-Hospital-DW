"""Exercise the local booking, care, and Kafka APIs with new synthetic records."""
import json
import os
import secrets
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from http.cookies import SimpleCookie
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from booking.auth import create_staff
from operations.foundation import connect


BASE = os.environ.get('BOOKING_URL', 'http://booking:8080')


def http(path, *, body=None, cookie=None, expected=200):
    headers = {'Host': f"localhost:{os.environ.get('BOOKING_HOST_PORT', '8080')}"}
    if cookie:
        headers['Cookie'] = cookie
    if body is not None:
        headers['Content-Type'] = 'application/json'
    request = Request(BASE + path, data=json.dumps(body).encode() if body is not None else None, headers=headers)
    deadline = time.monotonic() + 45
    while True:
        try:
            response = urlopen(request, timeout=30)
        except HTTPError as exc:
            response = exc
        with response:
            data = json.load(response)
            if response.code == expected:
                return data, response.headers.get('Set-Cookie')
            if response.code != 503 or not data.get('error', '').startswith('Đồng hồ cơ sở dữ liệu') or time.monotonic() >= deadline:
                raise AssertionError((path, response.code, expected, data))
        time.sleep(.5)


def authenticate(username, password, role, *, register=False):
    path = '/api/auth/register' if register else '/api/auth/login'
    data, response_cookie = http(path, body={'username': username, 'password': password},
                                 expected=201 if register else 200)
    assert data['user']['role'] == role, data
    session = SimpleCookie(response_cookie)['hospital_session']
    assert session['httponly'] and session['samesite'] == 'Strict'
    return session.OutputString(attrs=[]), data['user']['user_id']


def wait_for(label, check, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(.5)
    raise AssertionError(f'{label} was not observed within {timeout} seconds')


def verify_historical_arrivals():
    with connect('dwh', 'reporter') as connection:
        sample = connection.execute('''SELECT d.department_id, h.report_date
            FROM mart.outpatient_arrivals_hourly h JOIN mart.departments d USING (department_sk)
            WHERE h.arrival_count>0 AND h.report_date<(CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Ho_Chi_Minh')::date
            ORDER BY h.report_date DESC, d.department_id LIMIT 1''').fetchone()
    assert sample is not None, 'The warehouse needs historical outpatient arrivals for this test'
    department_id, observed = sample
    selected = observed + timedelta(days=7)
    query = urlencode({'department_id': department_id, 'day': selected.isoformat()})
    result, _ = http(f'/api/arrivals?{query}')
    assert result['start'] <= observed.isoformat() <= result['end'] < selected.isoformat(), result
    assert 1 <= result['matching_days'] <= 4 and result['hours'], result
    for row in result['hours']:
        assert 0 <= row['hour'] < 24 and row['average'] > 0
        assert 1 <= row['observed_days'] <= result['matching_days']


def verify_delivery(encounter_id, order_id, reception_id, doctor_id, lab_id):
    with connect('oltp', 'writer') as connection:
        history = connection.execute('''SELECT actor_user_id, lab_order_id, previous_status, new_status
            FROM care.status_history WHERE encounter_id=%s ORDER BY history_id''', (encounter_id,)).fetchall()
        outbox = connection.execute('''SELECT event_id, event_body->>'event_type'
            FROM public.booking_event_outbox WHERE event_body->'payload'->>'encounter_id'=%s''',
            (str(encounter_id),)).fetchall()
    assert history == [
        (reception_id, None, None, 'CHECKED_IN'),
        (doctor_id, None, 'CHECKED_IN', 'IN_CONSULTATION'),
        (doctor_id, order_id, None, 'ORDERED'),
        (doctor_id, None, 'IN_CONSULTATION', 'COMPLETED'),
        (lab_id, order_id, 'ORDERED', 'COLLECTED'),
        (lab_id, order_id, 'COLLECTED', 'PROCESSING'),
        (lab_id, order_id, 'PROCESSING', 'COMPLETED'),
    ], history
    event_types = ['checked_in', 'consultation_started', 'order_created', 'sample_collected',
                   'processing_started', 'result_completed']
    assert Counter(kind for _, kind in outbox) == Counter(event_types), outbox
    event_ids = [identifier for identifier, _ in outbox]

    def ingested():
        with connect('dwh', 'consumer') as connection:
            received = connection.execute('SELECT count(*) FROM raw.events WHERE event_id=ANY(%s)', (event_ids,))
            return received.fetchone()[0] == len(event_ids)

    wait_for('all care events in raw.events', ingested, timeout=90)


def run():
    verify_historical_arrivals()
    catalogs, _ = http('/api/catalogs')
    doctor = catalogs['doctors'][0]
    other_doctor = next(row for row in catalogs['doctors'] if row['id'] != doctor['id'])
    tag = uuid.uuid4().hex[:12]
    password = secrets.token_urlsafe(20)

    def staff(name, role, **scope):
        username = f'care-{tag}-{name}'
        create_staff(username, password, role, **scope)
        return authenticate(username, password, role)

    patient, _ = authenticate(f'care-{tag}-patient', password, 'PATIENT', register=True)
    other_patient, _ = authenticate(f'care-{tag}-other', password, 'PATIENT', register=True)
    reception, reception_id = staff('reception', 'RECEPTION', department_id=doctor['department_id'])
    assigned, doctor_id = staff('doctor', 'DOCTOR', doctor_id=doctor['id'])
    unassigned, _ = staff('unassigned', 'DOCTOR', doctor_id=other_doctor['id'])
    lab, lab_id = staff('lab', 'LAB')

    fresh_catalogs, _ = http('/api/catalogs')
    now = datetime.fromisoformat(fresh_catalogs['server_now'])
    appointment = {
        'request_id': str(uuid.uuid4()), 'patient_name': f'Bệnh nhân mô phỏng {tag}',
        'patient_type': 'FIRST', 'patient_code': '', 'purpose': 'GENERAL',
        'department_id': doctor['department_id'], 'doctor_id': doctor['id'],
        'scheduled_at': (now + timedelta(minutes=30, seconds=8)).isoformat(),
    }
    created, _ = http('/api/registrations', body=appointment, cookie=patient, expected=201)
    assert created['status'] == 'SCHEDULED' and created['progress'] is None, created
    registration = f"/api/registrations/{appointment['request_id']}"
    http(registration, cookie=other_patient, expected=404)
    http(registration + '/check-in', body={}, cookie=patient, expected=403)
    reception_path = '/api/staff/reception?' + urlencode({'request_id': appointment['request_id']})

    def checkin_open():
        result, _ = http(reception_path, cookie=reception)
        rows = result['registrations']
        assert len(rows) == 1 and rows[0]['request_id'] == appointment['request_id'], result
        return rows[0]['can_check_in']

    wait_for('registration available for check-in', checkin_open, timeout=15)
    received, _ = http(registration + '/check-in', body={}, cookie=reception)
    encounter_id = received['encounter_id']
    assert encounter_id and received['status'] == 'CHECKED_IN', received
    visit_path = f'/api/staff/visits/{encounter_id}'
    http(visit_path + '/start', body={}, cookie=unassigned, expected=404)
    http(visit_path + '/complete', body={}, cookie=assigned, expected=409)
    doctor_queue, _ = http('/api/staff/queue', cookie=assigned)
    assert any(row['encounter_id'] == encounter_id for row in doctor_queue['visits']), doctor_queue
    started, _ = http(visit_path + '/start', body={}, cookie=assigned)
    assert started['status'] == 'IN_CONSULTATION' and started['consultation_started_at'], started

    order_request = {'request_id': str(uuid.uuid4()), 'lab_test_type_id': doctor_queue['test_types'][0]['lab_test_type_id']}

    def submit_same_order(_):
        return http(visit_path + '/orders', body=order_request, cookie=assigned, expected=201)[0]

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.map(submit_same_order, range(2))
    order_id = first['lab_order_id']
    assert first == second and first['status'] == 'ORDERED', (first, second)
    finished, _ = http(visit_path + '/complete', body={}, cookie=assigned)
    assert finished['status'] == 'COMPLETED' and finished['orders'][0]['status'] == 'ORDERED', finished

    order_path = f'/api/staff/orders/{order_id}'
    lab_queue, _ = http('/api/staff/queue', cookie=lab)
    assert any(row['lab_order_id'] == order_id for row in lab_queue['orders']), lab_queue
    http(order_path + '/process', body={}, cookie=lab, expected=409)
    for action, status in [('collect', 'COLLECTED'), ('process', 'PROCESSING'), ('complete', 'COMPLETED')]:
        order, _ = http(order_path + '/' + action, body={}, cookie=lab)
        assert order['status'] == status, order
    replay, _ = http(order_path + '/complete', body={}, cookie=lab)
    assert replay == order, replay

    final, _ = http(registration, cookie=patient)
    assert final['progress']['status'] == 'COMPLETED' and len(final['progress']['orders']) == 1, final
    progress = final['progress']['orders'][0]
    assert progress['lab_order_id'] == order_id and progress['status'] == 'COMPLETED', progress
    assert all(progress[column] for column in ('ordered_at', 'collected_at', 'processing_started_at', 'result_completed_at'))
    http(registration, cookie=other_patient, expected=404)
    verify_delivery(encounter_id, order_id, reception_id, doctor_id, lab_id)
    print('Historical arrivals, patient isolation, scoped care, idempotent orders, audit and Kafka verified.')


if __name__ == '__main__':
    run()
