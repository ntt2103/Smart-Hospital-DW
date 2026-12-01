"""Transactional reception workflow and source-side durable Kafka outbox."""
import json
import uuid
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from psycopg.types.json import Jsonb
from psycopg.rows import dict_row
from booking.errors import BookingError
from operations.foundation import connect
from streaming.common import VALIDATOR, TOPICS, stamp

PURPOSES = {'GENERAL': 'Khám sức khỏe tổng quát', 'FOLLOW_UP': 'Tái khám theo lịch hẹn',
            'SYMPTOMS': 'Khám vì có triệu chứng', 'PERIODIC': 'Khám sức khỏe định kỳ'}


def normalized(data):
    from booking.service import normalize, BookingError
    if not isinstance(data, dict) or set(data) != {
        'request_id', 'patient_type', 'patient_name', 'patient_code', 'purpose',
        'department_id', 'doctor_id', 'scheduled_at'
    }:
        raise BookingError('Vui lòng điền đủ thông tin đăng ký.')
    if data['patient_type'] not in ('FIRST', 'RETURNING'):
        raise BookingError('Chọn khám lần đầu hoặc đã có mã bệnh nhân.')
    name = data['patient_name']
    if not isinstance(name, str) or not 2 <= len(name.strip()) <= 120 or any(ord(c) < 32 for c in name):
        raise BookingError('Họ tên phải có từ 2 đến 120 ký tự.')
    if not isinstance(data['purpose'], str) or data['purpose'] not in PURPOSES:
        raise BookingError('Chọn mục đích khám hợp lệ.')
    if data['patient_type'] == 'FIRST' and (data['patient_code'] or data['purpose'] == 'FOLLOW_UP'):
        raise BookingError('Khám lần đầu không dùng mã bệnh nhân hoặc mục đích tái khám.')
    command, request = normalize({key: data[key] for key in
        ('request_id', 'department_id', 'doctor_id', 'scheduled_at')} |
        {'patient_code': data['patient_code'] if data['patient_type'] == 'RETURNING' else 'NEW'})
    request.update(patient_type=data['patient_type'], patient_name=name.strip(),
                   purpose=data['purpose'], patient_code=request['patient_code'] if data['patient_type'] == 'RETURNING' else '')
    return command, request


def validate_slot(now, scheduled):
    from booking.service import BookingError
    if not now + timedelta(minutes=30) <= scheduled <= now + timedelta(days=365):
        raise BookingError('Phải đặt trước giờ hẹn ít nhất 30 phút và không quá 365 ngày.')


def validate_checkin(now, scheduled):
    from booking.errors import BookingError
    opens = scheduled - timedelta(minutes=30)
    closes = scheduled + timedelta(minutes=30)
    zone = ZoneInfo('Asia/Ho_Chi_Minh')
    if now < opens:
        raise BookingError('Chưa đến giờ check-in. Có thể tiếp nhận từ '
                           + opens.astimezone(zone).strftime('%H:%M ngày %d/%m/%Y')
                           + ' (30 phút trước giờ hẹn).')
    if now > closes:
        raise BookingError('Đã quá thời gian check-in: '
                           + closes.astimezone(zone).strftime('%H:%M ngày %d/%m/%Y')
                           + ' (30 phút sau giờ hẹn). Vui lòng liên hệ quầy lễ tân.')


def event(connection, kind, entity, payload, now):
    value = dict(event_id=str(uuid.uuid4()), event_type=kind, entity_id=entity,
                 schema_version='1.0.0', event_time=stamp(now), published_at=stamp(now),
                 source_system='hospital_simulator', payload=payload)
    VALIDATOR.validate(value)
    connection.execute('INSERT INTO booking_event_outbox(event_id,event_body) VALUES (%s,%s)',
                       (value['event_id'], Jsonb(value)))


def appointment(connection, request, patient, now):
    row = connection.execute('''INSERT INTO appointments
        (patient_id,department_id,doctor_id,scheduled_at,status,status_changed_at,created_at,updated_at)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING to_jsonb(appointments)''',
        (patient, request['department_id'], request['doctor_id'], request['scheduled_at'],
         'SCHEDULED', now, now, now)).fetchone()[0]
    payload = {key: value for key, value in row.items() if key not in ('created_at', 'updated_at')}
    for key in ('scheduled_at', 'status_changed_at'):
        payload[key] = stamp(datetime.fromisoformat(payload[key]))
    event(connection, 'created', row['appointment_id'], payload, now)
    return row['appointment_id']


def provisional_patient(connection, now):
    patient = connection.execute("SELECT nextval(pg_get_serial_sequence('patients','patient_id'))").fetchone()[0]
    connection.execute("""INSERT INTO patients(patient_id,patient_code,date_of_birth,gender,created_at,updated_at)
        VALUES (%s,%s,NULL,'UNKNOWN',%s,%s)""", (patient, f'TMP-{patient:08d}', now, now))
    return patient


def status_event(connection, aid, previous, now):
    row = connection.execute('SELECT to_jsonb(a) FROM appointments a WHERE appointment_id=%s', (aid,)).fetchone()[0]
    payload = {key: value for key,value in row.items() if key not in ('created_at','updated_at')}
    for key in ('scheduled_at','status_changed_at'):
        payload[key] = stamp(datetime.fromisoformat(payload[key]))
    event(connection,'status_changed',aid,payload | dict(previous_status=previous),now)


def patient_account(connection, user_id):
    row = connection.execute('''SELECT patient_id FROM care.app_users
        WHERE user_id=%s AND role='PATIENT' FOR UPDATE''', (user_id,)).fetchone()
    if not row:
        raise BookingError('Không tìm thấy tài khoản người bệnh.', 403)
    return row[0]


def submit(data, actor=None):
    command, request = normalized(data)
    user_id = actor['user_id'] if actor else None
    with connect('oltp', 'writer') as c:
        c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,0))', (command,))
        existing = c.execute('SELECT request,user_id FROM booking_registrations WHERE request_id=%s', (command,)).fetchone()
        if existing:
            if existing[1] != user_id:
                raise BookingError('Không tìm thấy mã đăng ký.', 404)
            if existing[0] != request:
                raise BookingError('Mã yêu cầu đã dùng cho nội dung khác.', 409)
        else:
            linked_patient = patient_account(c, user_id) if user_id is not None else None
            if user_id is not None and bool(linked_patient) != (request['patient_type'] == 'RETURNING'):
                raise BookingError('Thông tin tài khoản đã thay đổi hoặc hồ sơ tái khám chưa được xác minh.', 409)
            now = c.execute('SELECT clock_timestamp()').fetchone()[0]
            validate_slot(now, datetime.fromisoformat(request['scheduled_at'].replace('Z', '+00:00')))
            if not c.execute('''SELECT 1 FROM doctors d JOIN departments p USING(department_id)
                WHERE d.doctor_id=%s AND d.department_id=%s AND d.is_active AND p.is_active''',
                (request['doctor_id'], request['department_id'])).fetchone():
                raise BookingError('Bác sĩ không thuộc chuyên khoa đã chọn hoặc đã ngừng hoạt động.')
            patient = aid = None
            if request['patient_type'] == 'RETURNING':
                row = c.execute('SELECT patient_id FROM patients WHERE patient_code=%s AND is_active',
                                (request['patient_code'],)).fetchone()
                if not row:
                    raise BookingError('Không tìm thấy mã bệnh nhân đang hoạt động. Vui lòng kiểm tra lại.')
                patient = row[0]
                if user_id is not None and patient != linked_patient:
                    raise BookingError('Mã bệnh nhân không thuộc tài khoản này.', 403)
            else:
                prior = c.execute('''SELECT patient_id FROM booking_registrations
                    WHERE user_id=%s AND patient_id IS NOT NULL ORDER BY created_at DESC LIMIT 1''',
                    (user_id,)).fetchone() if user_id is not None else None
                patient = prior[0] if prior else provisional_patient(c, now)
            aid = appointment(c, request, patient, now)
            c.execute('''INSERT INTO booking_registrations(request_id,request,patient_id,appointment_id,user_id)
                VALUES (%s,%s,%s,%s,%s)''', (command, Jsonb(request), patient, aid, user_id))
    return status(command, actor)


def status(command, actor=None):
    from booking.service import request_id, BookingError
    command = request_id(command)
    with connect('oltp', 'reader') as c:
        row = c.execute('''SELECT r.request,r.patient_id,r.appointment_id,r.encounter_id,p.patient_code,a.status,r.user_id
            FROM booking_registrations r LEFT JOIN patients p USING(patient_id)
            LEFT JOIN appointments a USING(appointment_id) WHERE request_id=%s''', (command,)).fetchone()
        if not row or actor and row[6] != actor['user_id']:
            raise BookingError('Không tìm thấy mã đăng ký.', 404)
        request, patient, aid, encounter, code, appointment_status, _ = row
        extra = {}
        if actor:
            from booking.care import progress
            extra['progress'] = progress(c, encounter) if encounter else None
    awaiting_code = request['patient_type'] == 'FIRST' and not encounter
    return dict(request | dict(patient_code='' if awaiting_code else (code or request['patient_code'])), request_id=command, registration_saved=True, patient_id=None if awaiting_code else patient,
                appointment_id=aid, encounter_id=encounter,
                status='CHECKED_IN' if encounter else (appointment_status or 'REGISTERED'),
                awaiting_patient_code=awaiting_code, **extra)


def checkin(command, actor=None):
    from booking.service import request_id, BookingError
    command = request_id(command)
    with connect('oltp', 'writer') as c:
        row = c.execute('''SELECT request,patient_id,appointment_id,encounter_id,user_id
            FROM booking_registrations WHERE request_id=%s FOR UPDATE''', (command,)).fetchone()
        if not row:
            raise BookingError('Không tìm thấy mã đăng ký.', 404)
        request, patient, aid, encounter, owner = row
        if actor and actor['department_id'] not in (None, request['department_id']):
            raise BookingError('Không tìm thấy đăng ký trong phạm vi tiếp nhận.', 404)
        if not encounter:
            now = c.execute('SELECT clock_timestamp()').fetchone()[0]
            scheduled = datetime.fromisoformat(request['scheduled_at'].replace('Z', '+00:00'))
            validate_checkin(now, scheduled)
            if aid:
                current = c.execute('SELECT status FROM appointments WHERE appointment_id=%s FOR UPDATE', (aid,)).fetchone()[0]
                if current != 'SCHEDULED':
                    raise BookingError('Lịch hẹn không còn ở trạng thái chờ tiếp nhận: '+current, 409)
            linked_patient = patient_account(c, owner) if owner else None
            if linked_patient is not None and linked_patient != patient:
                raise BookingError('Phiếu đăng ký không khớp hồ sơ đã xác minh.', 409)
            if patient is None:
                patient = c.execute("SELECT nextval(pg_get_serial_sequence('patients','patient_id'))").fetchone()[0]
                c.execute('''INSERT INTO patients(patient_id,patient_code,date_of_birth,gender,created_at,updated_at)
                    VALUES (%s,%s,NULL,'UNKNOWN',%s,%s)''', (patient, f'BN-{patient:08d}', now, now))
            if request['patient_type'] == 'FIRST':
                c.execute('UPDATE patients SET patient_code=%s WHERE patient_id=%s AND patient_code LIKE %s',
                          (f'BN-{patient:08d}', patient, 'TMP-%'))
            if owner and linked_patient is None:
                c.execute('UPDATE care.app_users SET patient_id=%s WHERE user_id=%s', (patient, owner))
            if aid is None:
                aid = appointment(c, request, patient, now)
            c.execute("UPDATE appointments SET status='ATTENDED',status_changed_at=%s,updated_at=%s WHERE appointment_id=%s", (now, now, aid))
            status_event(c, aid, 'SCHEDULED', now)
            encounter = c.execute('''INSERT INTO encounters(patient_id,department_id,doctor_id,appointment_id,
                encounter_type,status,status_changed_at,checked_in_at,created_at,updated_at)
                VALUES (%s,%s,%s,%s,'OUTPATIENT','CHECKED_IN',%s,%s,%s,%s) RETURNING encounter_id''',
                (patient,request['department_id'],request['doctor_id'],aid,now,now,now,now)).fetchone()[0]
            event(c, 'checked_in', encounter, dict(encounter_id=encounter,patient_id=patient,
                department_id=request['department_id'],doctor_id=request['doctor_id'],appointment_id=aid,
                parent_encounter_id=None,encounter_type='OUTPATIENT',checked_in_at=stamp(now)), now)
            c.execute('UPDATE booking_registrations SET patient_id=%s,appointment_id=%s,encounter_id=%s WHERE request_id=%s',
                      (patient,aid,encounter,command))
            if actor:
                c.execute('''INSERT INTO care.status_history
                    (actor_user_id,encounter_id,new_status,occurred_at) VALUES (%s,%s,'CHECKED_IN',%s)''',
                    (actor['user_id'], encounter, now))
    return status(command)


def patient_code(actor):
    if actor['patient_id'] is None:
        return None
    with connect('oltp', 'reader') as c:
        row = c.execute('SELECT patient_code FROM patients WHERE patient_id=%s AND is_active',
                        (actor['patient_id'],)).fetchone()
    return row[0] if row else None


def registration_list(actor, command=None):
    from booking.service import request_id
    staff = actor['role'] == 'RECEPTION'
    if command is not None:
        command = request_id(command)
    with connect('oltp', 'reader') as c, c.cursor(row_factory=dict_row) as cur:
        result = cur.execute('''SELECT r.request_id::text AS request_id,
            r.request->>'patient_name' AS patient_name, a.scheduled_at,
            CASE WHEN p.patient_code NOT LIKE 'TMP-%%' THEN p.patient_code END AS patient_code,
            COALESCE(a.department_id, (r.request->>'department_id')::bigint) AS department_id,
            r.encounter_id, COALESCE(e.status, a.status, 'REGISTERED') AS status,
            COALESCE(a.status='SCHEDULED' AND r.encounter_id IS NULL AND clock_timestamp()
                BETWEEN a.scheduled_at - interval '30 minutes' AND a.scheduled_at + interval '30 minutes',
                false) AS can_check_in
            FROM booking_registrations r
            LEFT JOIN appointments a USING (appointment_id)
            LEFT JOIN patients p ON p.patient_id=r.patient_id
            LEFT JOIN encounters e ON e.encounter_id=r.encounter_id
            WHERE ((%s AND (%s::bigint IS NULL OR (r.request->>'department_id')::bigint=%s))
                OR (NOT %s AND r.user_id=%s))
              AND (%s::uuid IS NULL OR r.request_id=%s::uuid)
            ORDER BY r.created_at DESC LIMIT 100''',
            (staff, actor['department_id'], actor['department_id'], staff, actor['user_id'],
             command, command)).fetchall()
    for row in result:
        if row['scheduled_at'] is not None:
            row['scheduled_at'] = stamp(row['scheduled_at'])
    return result


def link_patient(data):
    if not isinstance(data, dict) or set(data) != {'username', 'patient_code'}:
        raise BookingError('Nhập tài khoản và mã hồ sơ bệnh nhân đã xác minh.')
    username, code = data['username'], data['patient_code']
    if not isinstance(username, str) or not isinstance(code, str):
        raise BookingError('Tài khoản hoặc mã hồ sơ không hợp lệ.')
    with connect('oltp', 'writer') as c:
        account = c.execute('''SELECT user_id,patient_id FROM care.app_users
            WHERE username=%s AND role='PATIENT' FOR UPDATE''', (username.strip().lower(),)).fetchone()
        patient = c.execute('''SELECT patient_id FROM patients WHERE patient_code=%s
            AND patient_code NOT LIKE 'TMP-%%' AND is_active FOR UPDATE''', (code.strip(),)).fetchone()
        if not account or not patient:
            raise BookingError('Không tìm thấy tài khoản hoặc hồ sơ bệnh nhân.', 404)
        user_id, linked = account
        if linked != patient[0]:
            claimed = c.execute('SELECT 1 FROM care.app_users WHERE patient_id=%s', patient).fetchone()
            active_booking = c.execute('''SELECT 1 FROM booking_registrations r JOIN appointments a USING (appointment_id)
                WHERE r.user_id=%s AND r.patient_id<>%s AND a.status IN ('SCHEDULED','ATTENDED') LIMIT 1''',
                (user_id, patient[0])).fetchone()
            if linked is not None or claimed or active_booking:
                raise BookingError('Tài khoản hoặc hồ sơ đã có liên kết khác hoặc có phiếu đang xử lý.', 409)
            c.execute('UPDATE care.app_users SET patient_id=%s WHERE user_id=%s', (patient[0], user_id))
        c.execute('UPDATE booking_registrations SET user_id=%s WHERE patient_id=%s AND user_id IS NULL',
                  (user_id, patient[0]))
    return {'linked': True}


def expire_bookings():
    """Migrate pending registrations and expire only form-managed appointments.

    Registration row locks serialize this with check-in; updates/events commit
    together. Seed appointments are not automatically reclassified.
    """
    changed = 0
    with connect('oltp', 'writer') as c:
        pending = c.execute('''SELECT request_id,request,patient_id,created_at FROM booking_registrations
            WHERE appointment_id IS NULL ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED''').fetchall()
        for command, request, patient, created in pending:
            patient = patient or provisional_patient(c,created)
            aid = appointment(c,request,patient,created)
            c.execute('UPDATE booking_registrations SET patient_id=%s,appointment_id=%s WHERE request_id=%s', (patient,aid,command))
        rows = c.execute('''SELECT r.request_id,r.appointment_id FROM booking_registrations r
            JOIN appointments a USING(appointment_id)
            WHERE r.encounter_id IS NULL AND a.status='SCHEDULED'
              AND a.scheduled_at+interval '30 minutes'<clock_timestamp()
            ORDER BY a.scheduled_at LIMIT 100 FOR UPDATE OF r SKIP LOCKED''').fetchall()
        for command, aid in rows:
            current = c.execute('SELECT status,scheduled_at FROM appointments WHERE appointment_id=%s FOR UPDATE', (aid,)).fetchone()
            now = c.execute('SELECT clock_timestamp()').fetchone()[0]
            if current[0] != 'SCHEDULED' or now <= current[1]+timedelta(minutes=30):
                continue
            if c.execute('SELECT 1 FROM encounters WHERE appointment_id=%s', (aid,)).fetchone():
                continue
            c.execute("UPDATE appointments SET status='NO_SHOW',status_changed_at=%s WHERE appointment_id=%s", (now,aid))
            status_event(c,aid,'SCHEDULED',now)
            changed += 1
    return changed


def publish():
    from confluent_kafka import Producer
    with connect('oltp', 'writer') as c:
        rows = c.execute('''SELECT event_id,event_body FROM booking_event_outbox
            WHERE NOT published AND (event_body->>'event_time')::timestamptz <= clock_timestamp()
            ORDER BY event_id LIMIT 100 FOR UPDATE SKIP LOCKED''').fetchall()
        if not rows:
            return
        producer = Producer({'bootstrap.servers':'kafka:9092','enable.idempotence':True,'acks':'all','delivery.timeout.ms':10000})
        delivered = {}
        for identifier, value in rows:
            producer.produce(TOPICS[value['event_type']], key=str(value['entity_id']),
                value=json.dumps(value).encode(), on_delivery=lambda error,msg,key=identifier: delivered.__setitem__(key,error))
        producer.flush(12)
        for identifier, error in delivered.items():
            if error is None:
                c.execute('UPDATE booking_event_outbox SET published=TRUE WHERE event_id=%s', (identifier,))
