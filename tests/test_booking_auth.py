import unittest
from unittest.mock import patch

from booking import auth
from booking.errors import BookingError


class BookingAuthTests(unittest.TestCase):
    def test_password_hashes_use_unique_salts_and_verify(self):
        password = 'đủ dài để đăng nhập'.encode('utf-8')
        first = auth._password_hash(password)
        second = auth._password_hash(password)
        self.assertNotEqual(first, second)
        self.assertTrue(auth._matches(password, first))
        self.assertFalse(auth._matches(b'a different password', first))

    def test_public_registration_cannot_supply_staff_role(self):
        with patch.object(auth, 'connect') as connect:
            with self.assertRaises(BookingError):
                auth.sign_up({'username': 'staff', 'password': 'some long password', 'role': 'LAB'})
            connect.assert_not_called()

    def test_malformed_tokens_never_query_postgres(self):
        with patch.object(auth, 'connect') as connect:
            self.assertIsNone(auth.session('invalid'))
            self.assertIsNone(auth.logout('invalid'))
            connect.assert_not_called()
