"""Vietnamese specialty names for the generated hospital departments."""

SPECIALTIES = (
    'Nội tổng quát', 'Ngoại tổng quát', 'Tim mạch', 'Nhi khoa', 'Sản phụ khoa',
    'Tai Mũi Họng', 'Mắt', 'Da liễu', 'Cơ Xương Khớp', 'Tiêu hóa',
)


def specialty(identifier):
    return SPECIALTIES[(identifier - 1) % len(SPECIALTIES)]
