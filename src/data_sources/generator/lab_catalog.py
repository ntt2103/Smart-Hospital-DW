"""Vietnamese names for the synthetic TEST catalog, keyed by code number."""

LAB_TEST_NAMES = (
    'Công thức máu toàn bộ', 'Đường huyết', 'Tổng phân tích nước tiểu',
    'Creatinin máu', 'Urê máu', 'Xét nghiệm men gan AST', 'Xét nghiệm men gan ALT',
    'Điện giải đồ', 'Cholesterol toàn phần', 'Triglycerid máu',
    'Hemoglobin A1c (HbA1c)', 'Protein phản ứng C (CRP)',
    'Thời gian prothrombin (PT/INR)', 'Thời gian thromboplastin từng phần (APTT)',
    'Bilirubin toàn phần', 'Hormon kích thích tuyến giáp (TSH)',
    'Định lượng ferritin', 'Nồng độ troponin tim', 'Cấy nước tiểu', 'Cấy máu',
)


def lab_test_name(number):
    if number <= len(LAB_TEST_NAMES):
        return LAB_TEST_NAMES[number - 1]
    return f'Xét nghiệm chuyên sâu {number:03}'
