"""Internal demo codes and scenario weights for synthetic hospital data."""
from bisect import bisect_right
from itertools import accumulate
from random import Random


DIAGNOSIS_NAMES = (
    'Tăng huyết áp nguyên phát', 'Đái tháo đường típ 2', 'Viêm họng cấp',
    'Viêm mũi dị ứng', 'Viêm phế quản cấp', 'Trào ngược dạ dày thực quản',
    'Viêm dạ dày', 'Đau thắt lưng', 'Thoái hóa khớp gối', 'Rối loạn lipid máu',
    'Nhiễm khuẩn đường tiết niệu', 'Đau nửa đầu', 'Viêm xoang cấp',
    'Viêm da cơ địa', 'Hen phế quản', 'Thiếu máu thiếu sắt', 'Viêm kết mạc',
    'Tiêu chảy cấp', 'Viêm tai giữa cấp', 'Cảm lạnh thông thường',
    'Bệnh gút', 'Mất ngủ', 'Viêm da tiếp xúc', 'Viêm phổi',
    'Cúm mùa', 'Sốt xuất huyết Dengue', 'Bệnh tay chân miệng', 'Thủy đậu',
    'Zona thần kinh', 'Viêm gan B mạn tính', 'Viêm gan C mạn tính', 'Lao phổi',
    'Bệnh phổi tắc nghẽn mạn tính', 'Giãn phế quản', 'Viêm thanh quản cấp',
    'Viêm amidan cấp', 'Viêm mũi xoang mạn tính', 'Viêm tai ngoài', 'Nút ráy tai',
    'Suy tim', 'Rung nhĩ', 'Đau thắt ngực ổn định', 'Hạ huyết áp tư thế',
    'Suy tĩnh mạch chi dưới', 'Huyết khối tĩnh mạch sâu', 'Hẹp van hai lá',
    'Thiếu máu do thiếu vitamin B12', 'Thiếu máu do thiếu folat',
    'Đái tháo đường típ 1', 'Suy giáp', 'Cường giáp', 'Bướu giáp nhân',
    'Béo phì', 'Hội chứng buồng trứng đa nang', 'Loãng xương',
    'Viêm khớp dạng thấp', 'Viêm cột sống dính khớp', 'Thoái hóa cột sống cổ',
    'Thoát vị đĩa đệm thắt lưng', 'Đau thần kinh tọa', 'Viêm cân gan chân',
    'Viêm gân Achilles', 'Bong gân cổ chân', 'Viêm bao hoạt dịch khớp vai',
    'Hội chứng ống cổ tay', 'Viêm mỏm trên lồi cầu ngoài', 'Vẹo cột sống',
    'Táo bón', 'Hội chứng ruột kích thích', 'Loét dạ dày', 'Loét tá tràng',
    'Gan nhiễm mỡ', 'Xơ gan', 'Sỏi túi mật', 'Viêm túi mật cấp',
    'Trĩ', 'Nứt hậu môn', 'Bệnh Crohn', 'Viêm loét đại tràng',
    'Nhiễm giun đũa', 'Thoát vị bẹn', 'Viêm ruột thừa cấp',
    'Sỏi thận', 'Sỏi niệu quản', 'Viêm bàng quang cấp', 'Viêm thận bể thận cấp',
    'Bệnh thận mạn', 'Hội chứng thận hư', 'Tăng sản lành tính tuyến tiền liệt',
    'Viêm tuyến tiền liệt', 'Tiểu không tự chủ', 'Viêm âm đạo do nấm',
    'U xơ tử cung', 'Lạc nội mạc tử cung', 'Nang buồng trứng', 'Đau bụng kinh',
    'Mụn trứng cá', 'Mày đay', 'Vảy nến', 'Viêm da tiết bã', 'Nấm da thân',
    'Nấm móng', 'Chốc lở', 'Ghẻ', 'Bạch biến',
    'Khô mắt', 'Viêm bờ mi', 'Lẹo mắt', 'Chắp mi', 'Đục thủy tinh thể',
    'Tăng nhãn áp', 'Cận thị', 'Loạn thị', 'Viêm giác mạc',
    'Đau đầu căng thẳng', 'Chóng mặt tư thế kịch phát lành tính',
    'Động kinh', 'Liệt dây thần kinh mặt ngoại biên', 'Bệnh Parkinson',
    'Bệnh thần kinh ngoại biên do đái tháo đường',
)

OUTPATIENT_WEEKDAY_WEIGHTS = (1.42, 1.20, 1.05, 1.12, 1.28, .64, .39)
COMMON_DIAGNOSIS_COUNT = 24
COMMON_AGREEMENT = .84
OTHER_AGREEMENT = .72

# Scenario preferences keyed by the department IDs in the synthetic catalog.
DIAGNOSIS_PREFERENCES = {
    1: ('Tăng huyết áp nguyên phát', 'Đái tháo đường típ 2', 'Rối loạn lipid máu', 'Thiếu máu thiếu sắt'),
    2: ('Thoát vị bẹn', 'Viêm ruột thừa cấp', 'Sỏi túi mật', 'Trĩ'),
    3: ('Tăng huyết áp nguyên phát', 'Đau thắt ngực ổn định', 'Rung nhĩ', 'Suy tim'),
    4: ('Viêm họng cấp', 'Viêm phế quản cấp', 'Tiêu chảy cấp', 'Viêm tai giữa cấp'),
    5: ('U xơ tử cung', 'Đau bụng kinh', 'Nang buồng trứng', 'Viêm âm đạo do nấm'),
    6: ('Viêm mũi dị ứng', 'Viêm xoang cấp', 'Viêm amidan cấp', 'Viêm tai ngoài'),
    7: ('Viêm kết mạc', 'Khô mắt', 'Cận thị', 'Đục thủy tinh thể'),
    8: ('Viêm da cơ địa', 'Mụn trứng cá', 'Viêm da tiếp xúc', 'Mày đay'),
    9: ('Đau thắt lưng', 'Thoái hóa khớp gối', 'Bệnh gút', 'Thoái hóa cột sống cổ'),
    10: ('Viêm dạ dày', 'Trào ngược dạ dày thực quản', 'Gan nhiễm mỡ', 'Hội chứng ruột kích thích'),
}

LAB_TEST_PREFERENCES = {
    1: (1, 2, 4, 11, 8),
    2: (13, 1, 14, 8, 12),
    3: (18, 8, 9, 4, 10),
    4: (1, 12, 3, 2, 8),
    5: (3, 1, 2, 17, 19),
    6: (12, 1, 3, 14, 13),
    7: (2, 11, 1, 4, 8),
    8: (1, 12, 6, 7, 2),
    9: (12, 1, 17, 4, 8),
    10: (6, 7, 15, 1, 12),
}


def outpatient_day_weights(start, days, seed):
    rng = Random(seed)
    return [OUTPATIENT_WEEKDAY_WEIGHTS[(start.weekday()+offset) % 7] * rng.uniform(.60, 1.40)
            for offset in range(days)]


class DiagnosisMix:
    def __init__(self, size, seed):
        self.names = DIAGNOSIS_NAMES[:size]
        rng = Random(seed)
        weights = [rng.randint(5, 12) if index < COMMON_DIAGNOSIS_COUNT else rng.randint(1, 4)
                   for index in range(size)]
        self.default = self.profile(weights)
        self.by_department = {}
        for department_id, preferences in DIAGNOSIS_PREFERENCES.items():
            local_weights = weights.copy()
            for name, boost in zip(preferences, (100, 65, 40, 25)):
                index = DIAGNOSIS_NAMES.index(name)
                if index < size:
                    local_weights[index] += boost
            self.by_department[department_id] = self.profile(local_weights)

    @staticmethod
    def profile(weights):
        return weights, [0, *accumulate(weights)]

    def catalog(self):
        for diagnosis_id, name in enumerate(self.names, 1):
            yield {'diagnosis_id': diagnosis_id, 'diagnosis_code': f'SYN-DX-{diagnosis_id:03}',
                   'diagnosis_name': name, 'is_active': True}

    def choose(self, roll, excluded=(), *, department_id=None):
        """Draw a weighted code, skipping the intervals of any excluded codes."""
        weights, cumulative = self.by_department.get(department_id, self.default)
        if not excluded:
            return bisect_right(cumulative, int(roll * cumulative[-1]))
        remaining = cumulative[-1] - sum(weights[code-1] for code in excluded)
        point = int(roll * remaining)
        for code in sorted(excluded):
            if point >= cumulative[code-1]:
                point += weights[code-1]
        return bisect_right(cumulative, point)

    def preliminary(self, final_id, agreement_roll, alternative_roll, *, department_id=None):
        agreement = COMMON_AGREEMENT if final_id <= COMMON_DIAGNOSIS_COUNT else OTHER_AGREEMENT
        if agreement_roll < agreement:
            return final_id
        return self.choose(alternative_roll, (final_id,), department_id=department_id)


class LabMix:
    def __init__(self, size):
        self.by_department = {}
        for department_id, preferences in LAB_TEST_PREFERENCES.items():
            weights = [2] * size
            for test_id, boost in zip(preferences, (38, 21, 12, 8, 5)):
                if test_id <= size:
                    weights[test_id-1] += boost
            self.by_department[department_id] = [0, *accumulate(weights)]

    def choose(self, department_id, roll):
        cumulative = self.by_department[department_id]
        return bisect_right(cumulative, int(roll * cumulative[-1]))
