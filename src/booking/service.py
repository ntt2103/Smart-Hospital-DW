"""Local HTTP service for appointments, reception and outpatient progress."""
import json
import os
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.cookies import CookieError, SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo

from operations.foundation import connect
from streaming.common import VALIDATOR, stamp
from streaming.producer import Journal
from booking.errors import BookingError
from booking import auth, reception

LOCK = threading.Lock()
PAGE = Path(__file__).with_name('index.html')
STAFF_PAGE = Path(__file__).with_name('staff.html')
SESSION_COOKIE = 'hospital_session'
ZONE = ZoneInfo('Asia/Ho_Chi_Minh')


def request_id(value):
    try:
        return str(uuid.UUID(value))
    except (ValueError, TypeError, AttributeError):
        raise BookingError('Mã yêu cầu phải là UUID hợp lệ.')


def normalize(data):
    if not isinstance(data, dict) or set(data) != {'request_id', 'patient_code', 'department_id', 'doctor_id', 'scheduled_at'}:
        raise BookingError('Cần đủ mã yêu cầu, mã bệnh nhân, khoa, bác sĩ và giờ khám.')
    command = request_id(data['request_id'])
    code = data['patient_code']
    if not isinstance(code, str) or not 1 <= len(code.strip()) <= 32:
        raise BookingError('Mã bệnh nhân không hợp lệ.')
    for field in ('department_id', 'doctor_id'):
        if type(data[field]) is not int or data[field] <= 0:
            raise BookingError('Khoa và bác sĩ phải là mã hợp lệ.')
    try:
        scheduled = datetime.fromisoformat(data['scheduled_at'].replace('Z', '+00:00'))
        if scheduled.tzinfo is None or scheduled.utcoffset() is None:
            raise ValueError('offset required')
    except (ValueError, TypeError, AttributeError, OverflowError):
        raise BookingError('Giờ khám phải có múi giờ, ví dụ +07:00.')
    return command, {'patient_code': code.strip(), 'department_id': data['department_id'],
                     'doctor_id': data['doctor_id'], 'scheduled_at': stamp(scheduled.astimezone(timezone.utc))}


@contextmanager
def journal():
    # Each SQLite connection is opened and closed in the calling thread.
    with LOCK:
        j = Journal(os.environ.get('BOOKING_JOURNAL_PATH', '/var/lib/hospital-booking/journal.sqlite3'))
        try:
            yield j
        finally:
            j.db.close()
            j.lock.close()


def prepare(j, command, request):
    existing = j.db.execute('SELECT intent FROM commands WHERE id=?', (command,)).fetchone()
    if existing:
        intent = json.loads(existing[0])
        if intent.get('booking_request') != request:
            raise BookingError('Mã yêu cầu đã dùng cho nội dung khác. Hãy tạo lịch hẹn mới.', 409)
        return intent
    with connect('oltp', 'writer') as c:
        patient = c.execute('SELECT patient_id FROM patients WHERE patient_code=%s AND is_active', (request['patient_code'],)).fetchone()
        if not patient:
            raise BookingError('Không tìm thấy bệnh nhân đang hoạt động.')
        doctor = c.execute('SELECT d.doctor_id FROM doctors d JOIN departments p USING(department_id) WHERE d.doctor_id=%s AND d.department_id=%s AND d.is_active AND p.is_active',
                           (request['doctor_id'], request['department_id'])).fetchone()
        if not doctor:
            raise BookingError('Bác sĩ không thuộc khoa đã chọn hoặc danh mục đã ngừng hoạt động.')
        now = c.execute('SELECT clock_timestamp()').fetchone()[0]
        scheduled = datetime.fromisoformat(request['scheduled_at'].replace('Z', '+00:00'))
        from booking.reception import validate_slot
        validate_slot(now, scheduled)
        aid = c.execute("SELECT nextval(pg_get_serial_sequence('public.appointments','appointment_id'))").fetchone()[0]
    created = stamp(now)
    row = {'appointment_id': aid, 'patient_id': patient[0], 'department_id': request['department_id'],
           'doctor_id': doctor[0], 'scheduled_at': request['scheduled_at'], 'status': 'SCHEDULED',
           'status_changed_at': created, 'rescheduled_from_appointment_id': None,
           'created_at': created, 'updated_at': created}
    payload = {key: value for key, value in row.items() if key not in ('created_at', 'updated_at')}
    event = {'event_id': str(uuid.uuid4()), 'event_type': 'created', 'entity_id': aid,
             'schema_version': '1.0.0', 'event_time': created, 'published_at': created,
             'source_system': 'hospital_simulator', 'payload': payload}
    VALIDATOR.validate(event)
    intent = {'booking_request': request, 'rows': {'appointments': [row]}, 'events': [event]}
    with j.db:
        j.db.execute('INSERT INTO commands VALUES (?,?,?)', (command, 'PREPARED', json.dumps(intent)))
    return intent


def submit(data):
    command, request = normalize(data)
    with journal() as j:
        prepare(j, command, request)
        j.apply(command)
    return status(command)


def status(command):
    command = request_id(command)
    with journal() as j:
        result = j.db.execute('SELECT state,intent FROM commands WHERE id=?', (command,)).fetchone()
    if not result:
        raise BookingError('Không tìm thấy yêu cầu đặt lịch.', 404)
    state, raw = result
    intent = json.loads(raw)
    row = intent['rows']['appointments'][0]
    event_id = intent['events'][0]['event_id']
    with connect('oltp', 'reader') as c:
        source = c.execute('SELECT status FROM appointments WHERE appointment_id=%s', (row['appointment_id'],)).fetchone()
    answer = {'request_id': command, 'appointment_id': row['appointment_id'], 'event_id': event_id,
              'scheduled_at': row['scheduled_at'], 'status': source[0] if source else 'PENDING',
              'source_saved': bool(source), 'broker_acknowledged': state == 'PUBLISHED',
              'raw_received': None, 'warehouse_received': None,
              'rt_applicable': False, 'rt_processing_status': 'NOT_APPLICABLE',
              'rt_reason': 'Sự kiện tạo lịch hẹn không áp dụng cho KPI RT check-in/xét nghiệm.'}
    # DWH unavailability must not turn an already committed booking into a failure.
    try:
        with connect('dwh', 'consumer') as c:
            answer['raw_received'] = c.execute('SELECT EXISTS(SELECT 1 FROM raw.events WHERE event_id=%s)', (event_id,)).fetchone()[0]
    except Exception as exc:
        answer['analytics_check_error'] = type(exc).__name__
    # Staging is a batch concern; use ETL role, never grant raw/stg to reporter.
    try:
        with connect('dwh', 'etl') as c:
            answer['warehouse_received'] = c.execute('SELECT EXISTS(SELECT 1 FROM dw.fact_appointment WHERE appointment_id=%s)', (row['appointment_id'],)).fetchone()[0]
    except Exception as exc:
        answer['warehouse_check_error'] = type(exc).__name__
    return answer


def catalogs():
    from booking.directory import specialty, doctor_name
    from booking.reception import PURPOSES
    with connect('oltp', 'reader') as c:
        catalog = c.execute('SELECT department_id,department_name FROM departments WHERE is_active ORDER BY department_id')
        departments = [
            {'id': identifier, 'name': specialty(identifier) if name == f'Synthetic Department {identifier:02}' else name}
            for identifier, name in catalog
        ]
        doctors = [{'id': r[0], 'code': r[1], 'department_id': r[2], 'name': doctor_name(r[0])} for r in c.execute('SELECT doctor_id,doctor_code,department_id FROM doctors WHERE is_active ORDER BY doctor_id')]
        now = c.execute('SELECT clock_timestamp()').fetchone()[0]
    return {'departments': departments, 'doctors': doctors,
            'default_slot_local': (now.astimezone(ZONE) + timedelta(days=1)).replace(second=0, microsecond=0).strftime('%Y-%m-%dT%H:%M'),
            'timezone': 'Asia/Ho_Chi_Minh', 'server_now': stamp(now), 'purposes': PURPOSES}


def recover_bookings(j):
    for (command,) in j.db.execute("SELECT id FROM commands WHERE state='PREPARED'").fetchall():
        try:
            j.apply(command)
        except Exception as exc:
            # A source conflict stays durable for manual reconciliation;
            # it must not block publication for unrelated appointments.
            print(json.dumps({'booking_recovery_error': type(exc).__name__}), flush=True)
    j.recover(ack_timeout=3, prepare_pending=False)


def publish_pending(stop):
    while not stop.is_set():
        try:
            from booking.reception import publish, expire_bookings
            expire_bookings()
            publish()
            with journal() as j:
                if j.db.execute("SELECT count(*) FROM commands WHERE state!='PUBLISHED'").fetchone()[0]:
                    recover_bookings(j)
        except Exception as exc:
            print(json.dumps({'booking_worker_error': type(exc).__name__, 'retry': True}), flush=True)
        stop.wait(3)


class Handler(BaseHTTPRequestHandler):
    server_version = 'HospitalBooking/1.1'

    def log_message(self, *args):
        pass  # Request bodies, patient codes and capability IDs stay out of logs.

    def send(self, code, data, content_type='application/json; charset=utf-8', session_cookie=None):
        content = data if isinstance(data, bytes) else json.dumps(data, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(content)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.send_header('Referrer-Policy', 'no-referrer')
        self.send_header('Content-Security-Policy', "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
        if session_cookie is not None:
            lifetime = auth.SESSION_SECONDS if session_cookie else 0
            self.send_header('Set-Cookie', f'{SESSION_COOKIE}={session_cookie}; Max-Age={lifetime}; Path=/; HttpOnly; SameSite=Strict')
        self.end_headers()
        self.wfile.write(content)

    def allowed_host(self):
        host = self.headers.get('Host', '').lower()
        # Prevent browser DNS rebinding. The host port is configurable in Compose.
        return host in {f'localhost:{os.environ.get("BOOKING_HOST_PORT", "18081")}',
                        f'127.0.0.1:{os.environ.get("BOOKING_HOST_PORT", "18081")}', 'localhost:8080', '127.0.0.1:8080'}

    def token(self):
        try:
            cookies = SimpleCookie(self.headers.get('Cookie', ''))
            return cookies[SESSION_COOKIE].value if SESSION_COOKIE in cookies else None
        except CookieError:
            return None

    def require_role(self, role, all_departments=False):
        actor = auth.session(self.token())
        if not actor:
            raise BookingError('Vui lòng đăng nhập.', 401)
        if actor['role'] != role or (all_departments and actor['department_id'] is not None):
            raise BookingError('Tài khoản không có quyền thực hiện thao tác này.', 403)
        return actor

    def user_view(self, actor):
        if not actor:
            return None
        return {**actor, 'patient_code': reception.patient_code(actor) if actor['role'] == 'PATIENT' else None}

    def do_GET(self):
        if not self.allowed_host():
            return self.send(403, {'error': 'Host không được phép.'})
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            if path == '/':
                return self.send(200, PAGE.read_bytes(), 'text/html; charset=utf-8')
            if path == '/patient.js':
                return self.send(200, PAGE.with_name('patient.js').read_bytes(), 'text/javascript; charset=utf-8')
            if path == '/staff':
                return self.send(200, STAFF_PAGE.read_bytes(), 'text/html; charset=utf-8')
            if path == '/health':
                return self.send(200, {'status': 'running'})
            if path == '/api/catalogs':
                return self.send(200, catalogs())
            if path == '/api/arrivals':
                from booking.arrivals import historical_hours
                query = parse_qs(parsed.query)
                try:
                    department = int(query.get('department_id', [''])[0])
                except ValueError:
                    raise BookingError('Khoa không hợp lệ.') from None
                return self.send(200, historical_hours(department, query.get('day', [''])[0]))
            if path == '/api/auth/session':
                return self.send(200, {'user': self.user_view(auth.session(self.token()))})
            if path == '/api/registrations':
                actor = self.require_role('PATIENT')
                return self.send(200, {'registrations': reception.registration_list(actor)})
            if path.startswith('/api/registrations/'):
                actor = self.require_role('PATIENT')
                return self.send(200, reception.status(path.removeprefix('/api/registrations/'), actor))
            if path == '/api/staff/reception':
                actor = self.require_role('RECEPTION')
                command = parse_qs(parsed.query).get('request_id', [None])[0]
                return self.send(200, {'registrations': reception.registration_list(actor, command)})
            if path == '/api/staff/queue':
                from booking.care import queue
                actor = auth.session(self.token())
                if actor is None:
                    raise BookingError('Vui lòng đăng nhập.', 401)
                return self.send(200, queue(actor))
            if path.startswith('/api/bookings/'):
                self.require_role('RECEPTION', all_departments=True)
                return self.send(200, status(path.removeprefix('/api/bookings/')))
            return self.send(404, {'error': 'Không tìm thấy.'})
        except BookingError as exc:
            self.send(exc.status, {'error': str(exc)})
        except Exception as exc:
            self.send(503, {'error': 'Dịch vụ tạm gián đoạn. Giữ mã yêu cầu và thử lại.', 'error_type': type(exc).__name__})

    def do_POST(self):
        origin = self.headers.get('Origin')
        if not self.allowed_host() or (origin is not None and origin != 'http://' + self.headers.get('Host', '')):
            return self.send(403, {'error': 'Chỉ nhận yêu cầu từ form local.'})
        if self.headers.get('Content-Type', '').split(';')[0].strip() != 'application/json':
            return self.send(415, {'error': 'Yêu cầu phải là JSON.'})
        try:
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 < length <= 8192:
                return self.send(413, {'error': 'Nội dung không hợp lệ hoặc quá lớn.'})
            data = json.loads(self.rfile.read(length))
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
            return self.send(400, {'error': 'JSON không hợp lệ.'})
        try:
            return self.post(data)
        except BookingError as exc:
            self.send(exc.status, {'error': str(exc)})
        except Exception as exc:
            self.send(503, {'error': 'Chưa xác nhận được. Thử lại cùng mã yêu cầu để tránh tạo trùng.', 'error_type': type(exc).__name__})

    def post(self, data):
        path = urlparse(self.path).path
        if path in ('/api/auth/login', '/api/auth/register'):
            authenticate = auth.login if path.endswith('/login') else auth.sign_up
            actor, token = authenticate(data)
            auth.logout(self.token())
            return self.send(200 if path.endswith('/login') else 201,
                             {'user': self.user_view(actor)}, session_cookie=token)
        if path == '/api/auth/logout':
            auth.logout(self.token())
            return self.send(200, {'user': None}, session_cookie='')
        if path == '/api/registrations':
            return self.send(201, reception.submit(data, self.require_role('PATIENT')))
        if path == '/api/bookings':
            self.require_role('RECEPTION', all_departments=True)
            return self.send(201, submit(data))
        if path == '/api/staff/patients/link':
            self.require_role('RECEPTION', all_departments=True)
            return self.send(200, reception.link_patient(data))
        parts = path.split('/')
        if len(parts) == 5 and parts[1:3] == ['api', 'registrations'] and parts[4] == 'check-in':
            actor = self.require_role('RECEPTION')
            return self.send(200, reception.checkin(parts[3], actor))
        if len(parts) == 6 and parts[1:3] == ['api', 'staff']:
            return self.staff_action(parts[3], parts[4], parts[5], data)
        return self.send(404, {'error': 'Không tìm thấy.'})

    def staff_action(self, resource, identifier, action, data):
        from booking.care import create_order, update_order, update_visit
        if not identifier.isascii() or not identifier.isdecimal() or len(identifier) > 19:
            raise BookingError('Mã lượt khám hoặc xét nghiệm không hợp lệ.')
        identifier = int(identifier)
        if resource == 'visits':
            actor = self.require_role('DOCTOR')
            if action == 'orders':
                return self.send(201, create_order(actor, identifier, data))
            return self.send(200, update_visit(actor, identifier, action))
        if resource == 'orders':
            return self.send(200, update_order(self.require_role('LAB'), identifier, action))
        return self.send(404, {'error': 'Không tìm thấy.'})


def main():
    stop = threading.Event()
    worker = threading.Thread(target=publish_pending, args=(stop,), daemon=True)
    worker.start()
    server = ThreadingHTTPServer(('0.0.0.0', 8080), Handler)
    print('Booking and outpatient workflow ready on container port 8080.', flush=True)
    try:
        server.serve_forever()
    finally:
        stop.set()
        server.server_close()


if __name__ == '__main__':
    main()
