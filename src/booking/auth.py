"""Accounts and server-side sessions for patient and staff views."""

import argparse
import getpass
import hashlib
import hmac
import re
import secrets
import sys
from datetime import timedelta
from threading import BoundedSemaphore

from booking.errors import BookingError
from operations.foundation import connect


SESSION_SECONDS = 12 * 60 * 60
STAFF_ROLES = ('RECEPTION', 'DOCTOR', 'LAB')
ACTOR_FIELDS = ('user_id', 'username', 'role', 'patient_id', 'department_id', 'doctor_id')
ACTOR_COLUMNS = ', '.join(ACTOR_FIELDS)
PASSWORD_ITERATIONS = 600_000
DUMMY_PASSWORD_HASH = f'pbkdf2_sha256${PASSWORD_ITERATIONS}${"0" * 32}${"0" * 64}'
PASSWORD_WORKERS = BoundedSemaphore(4)


def _username(value):
    username = value.strip().lower() if isinstance(value, str) else ''
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]{2,63}', username):
        raise BookingError('Tên đăng nhập cần từ 3 đến 64 ký tự, gồm chữ không dấu, số, dấu chấm, gạch dưới hoặc gạch ngang.')
    return username


def _password(value):
    if not isinstance(value, str) or not 12 <= len(value) <= 128 or any(char in value for char in '\r\n\x00'):
        raise BookingError('Mật khẩu cần từ 12 đến 128 ký tự và nằm trên một dòng.')
    try:
        return value.encode('utf-8')
    except UnicodeEncodeError as exc:
        raise BookingError('Mật khẩu chứa ký tự không hợp lệ.') from exc


def _credentials(data):
    if not isinstance(data, dict) or set(data) != {'username', 'password'}:
        raise BookingError('Vui lòng nhập tên đăng nhập và mật khẩu.')
    return _username(data['username']), _password(data['password'])


def _derive(password, salt, iterations):
    if not PASSWORD_WORKERS.acquire(blocking=False):
        raise BookingError('Có nhiều yêu cầu đăng nhập. Vui lòng thử lại sau.', 429)
    try:
        return hashlib.pbkdf2_hmac('sha256', password, salt, iterations)
    finally:
        PASSWORD_WORKERS.release()


def _password_hash(password):
    salt = secrets.token_bytes(16)
    digest = _derive(password, salt, PASSWORD_ITERATIONS)
    return f'pbkdf2_sha256${PASSWORD_ITERATIONS}${salt.hex()}${digest.hex()}'


def _matches(password, stored):
    algorithm, iterations, salt, digest = stored.split('$')
    if algorithm != 'pbkdf2_sha256':
        return False
    computed = _derive(password, bytes.fromhex(salt), int(iterations))
    return hmac.compare_digest(computed, bytes.fromhex(digest))


def _token_hash(token):
    if isinstance(token, str) and re.fullmatch(r'[A-Za-z0-9_-]{43}', token):
        return hashlib.sha256(token.encode('ascii')).digest()
    return None


def _open_session(connection, user_id):
    token = secrets.token_urlsafe(32)
    connection.execute('DELETE FROM care.app_sessions WHERE user_id=%s AND expires_at<=clock_timestamp()',
                       (user_id,))
    connection.execute('''INSERT INTO care.app_sessions (user_id, token_hash, expires_at)
                          VALUES (%s,%s,clock_timestamp()+%s)''',
                       (user_id, _token_hash(token), timedelta(seconds=SESSION_SECONDS)))
    return token


def _create_account(connection, username, password_hash, role, department_id=None, doctor_id=None):
    row = connection.execute(f'''INSERT INTO care.app_users (username,password_hash,role,department_id,doctor_id)
        VALUES (%s,%s,%s,%s,%s) ON CONFLICT (username) DO NOTHING RETURNING {ACTOR_COLUMNS}''',
        (username, password_hash, role, department_id, doctor_id)).fetchone()
    if row is None:
        raise BookingError('Tên đăng nhập đã được sử dụng.', 409)
    return dict(zip(ACTOR_FIELDS, row))


def sign_up(data):
    username, password = _credentials(data)
    digest = _password_hash(password)
    with connect('oltp', 'writer') as connection:
        actor = _create_account(connection, username, digest, 'PATIENT')
        token = _open_session(connection, actor['user_id'])
    return actor, token


def login(data):
    username, password = _credentials(data)
    with connect('oltp', 'writer') as connection:
        row = connection.execute(f'''SELECT {ACTOR_COLUMNS}, password_hash FROM care.app_users
            WHERE username=%s FOR SHARE''', (username,)).fetchone()
        matches = _matches(password, row[-1] if row else DUMMY_PASSWORD_HASH)
        if not row or not matches:
            raise BookingError('Tên đăng nhập hoặc mật khẩu không đúng.', 401)
        actor = dict(zip(ACTOR_FIELDS, row[:-1]))
        token = _open_session(connection, actor['user_id'])
    return actor, token


def session(token):
    digest = _token_hash(token)
    if digest is None:
        return None
    columns = ', '.join(f'u.{column}' for column in ACTOR_FIELDS)
    with connect('oltp', 'writer') as connection:
        row = connection.execute(f'''SELECT {columns} FROM care.app_sessions s
            JOIN care.app_users u USING (user_id)
            WHERE s.token_hash=%s AND s.expires_at>clock_timestamp()''', (digest,)).fetchone()
    return dict(zip(ACTOR_FIELDS, row)) if row else None


def logout(token):
    digest = _token_hash(token)
    if digest is not None:
        with connect('oltp', 'writer') as connection:
            connection.execute('DELETE FROM care.app_sessions WHERE token_hash=%s', (digest,))


def create_staff(username, password, role, department_id=None, doctor_id=None):
    username = _username(username)
    digest = _password_hash(_password(password))
    with connect('oltp', 'writer') as connection:
        if role == 'DOCTOR':
            row = connection.execute('''SELECT d.department_id FROM doctors d JOIN departments p USING (department_id)
                WHERE d.doctor_id=%s AND d.is_active AND p.is_active''', (doctor_id,)).fetchone()
            if row is None or department_id not in (None, row[0]):
                raise BookingError('Tài khoản bác sĩ cần mã bác sĩ đang hoạt động và đúng khoa.')
            department_id = row[0]
        elif role == 'RECEPTION' and doctor_id is None:
            if department_id is not None and connection.execute(
                'SELECT 1 FROM departments WHERE department_id=%s AND is_active', (department_id,)
            ).fetchone() is None:
                raise BookingError('Không tìm thấy khoa đang hoạt động.')
        elif role != 'LAB' or department_id is not None or doctor_id is not None:
            raise BookingError('Vai trò và phạm vi nhân viên không hợp lệ.')
        return _create_account(connection, username, digest, role, department_id, doctor_id)


def reset_password(username, password):
    username = _username(username)
    digest = _password_hash(_password(password))
    with connect('oltp', 'writer') as connection:
        row = connection.execute('UPDATE care.app_users SET password_hash=%s WHERE username=%s RETURNING user_id',
                                 (digest, username)).fetchone()
        if not row:
            raise BookingError('Không tìm thấy tài khoản.', 404)
        connection.execute('DELETE FROM care.app_sessions WHERE user_id=%s', (row[0],))


def _read_password():
    if not sys.stdin.isatty():
        return sys.stdin.readline(1025).rstrip('\r\n')
    password = getpass.getpass('Mật khẩu: ')
    if password != getpass.getpass('Nhập lại mật khẩu: '):
        raise BookingError('Hai mật khẩu chưa khớp.')
    return password


def main():
    parser = argparse.ArgumentParser(description='Quản lý tài khoản ứng dụng bệnh viện')
    commands = parser.add_subparsers(dest='command', required=True)
    staff = commands.add_parser('create-staff')
    staff.add_argument('username')
    staff.add_argument('role', choices=STAFF_ROLES)
    staff.add_argument('--department-id', type=int)
    staff.add_argument('--doctor-id', type=int)
    reset = commands.add_parser('reset-password')
    reset.add_argument('username')
    arguments = parser.parse_args()
    try:
        password = _read_password()
        if arguments.command == 'create-staff':
            create_staff(arguments.username, password, arguments.role, arguments.department_id, arguments.doctor_id)
            print('Đã tạo tài khoản nhân viên.')
        else:
            reset_password(arguments.username, password)
            print('Đã đổi mật khẩu và thu hồi phiên cũ.')
    except BookingError as exc:
        parser.exit(2, f'{exc}\n')


if __name__ == '__main__':
    main()
