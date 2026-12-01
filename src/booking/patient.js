'use strict';

const $ = id => document.getElementById(id);
const zone = 'Asia/Ho_Chi_Minh';
const dateTime = new Intl.DateTimeFormat('vi-VN', {dateStyle: 'medium', timeStyle: 'short', timeZone: zone});
const dateOnly = new Intl.DateTimeFormat('vi-VN', {dateStyle: 'short', timeZone: zone});
const quantity = new Intl.NumberFormat('vi-VN', {maximumFractionDigits: 1});
const labels = {
    REGISTERED: 'Đã đăng ký', SCHEDULED: 'Đã đặt lịch', NO_SHOW: 'Vắng hẹn',
    RESCHEDULED: 'Đã đổi lịch', CHECKED_IN: 'Đã tiếp nhận', IN_CONSULTATION: 'Đang khám',
    COMPLETED: 'Đã hoàn tất khám', CANCELLED: 'Đã hủy',
    ORDERED: 'Đã chỉ định', COLLECTED: 'Đã lấy mẫu', PROCESSING: 'Đang xử lý',
};

let user = null;
let catalog;
let pending = null;
let saved = null;
let busy = false;
let refreshing = null;
let serverOffset = 0;
let arrivalsSequence = 0;

async function api(path, body) {
    const options = {signal: AbortSignal.timeout(20000)};
    if (body !== undefined) {
        options.method = 'POST';
        options.headers = {'Content-Type': 'application/json'};
        options.body = JSON.stringify(body);
    }
    const response = await fetch(path, options);
    const data = await response.json();
    if (!response.ok) {
        const error = new Error(data.error || 'Dịch vụ chưa sẵn sàng.');
        error.status = response.status;
        throw error;
    }
    return data;
}

function feedback(id, text) {
    $(id).textContent = text || '';
    $(id).hidden = !text;
}

function option(select, value, label) {
    const element = document.createElement('option');
    element.value = value;
    element.textContent = label;
    select.append(element);
    return element;
}

function localSlot(milliseconds) {
    return new Date(milliseconds + 7 * 3600000).toISOString().slice(0, 16);
}

function slotValue(value) {
    return Date.parse(value + ':00+07:00');
}

function validateTime(report = false) {
    const input = $('scheduled-at');
    const now = Date.now() + serverOffset;
    const earliest = now + 30 * 60000;
    const latest = now + 365 * 86400000;
    input.min = localSlot(Math.ceil(earliest / 60000) * 60000);
    input.max = localSlot(latest);
    $('slot-hint').textContent = 'Giờ Việt Nam (UTC+7). Giờ hẹn sớm nhất ' + dateTime.format(slotValue(input.min)) + '.';
    const slot = slotValue(input.value);
    let error = '';
    if (input.value && (!Number.isFinite(slot) || slot < earliest)) {
        error = 'Phải đặt trước giờ hẹn ít nhất 30 phút. Vui lòng chọn từ ' + dateTime.format(slotValue(input.min)) + '.';
    } else if (slot > latest) {
        error = 'Chỉ có thể đặt lịch trong vòng 365 ngày.';
    }
    input.setCustomValidity(error);
    input.setAttribute('aria-invalid', String(Boolean(error)));
    feedback('slot-error', error);
    if (error && report) input.reportValidity();
    return !error;
}

function setPatientCode(code) {
    user.patient_code = code;
    $('patient-code-field').hidden = !code;
    $('patient-code').value = code || '';
    if (!code && $('purpose').value === 'FOLLOW_UP') $('purpose').value = '';
    for (const entry of $('purpose').options) {
        if (entry.value === 'FOLLOW_UP') entry.disabled = !code;
    }
}

function setDoctors() {
    const select = $('doctor');
    select.replaceChildren();
    option(select, '', 'Chọn bác sĩ');
    for (const doctor of catalog.doctors) {
        if (String(doctor.department_id) === $('department').value) option(select, doctor.id, doctor.name);
    }
    select.disabled = select.options.length === 1;
}

function hourLabel(hour) {
    return String(hour).padStart(2, '0') + ':00';
}

function addHour(target, item, day, selectable) {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'secondary';
    button.textContent = hourLabel(item.hour) + ' · ' + quantity.format(item.average) + ' lượt';
    const value = day + 'T' + hourLabel(item.hour);
    button.disabled = !selectable || value < $('scheduled-at').min || value > $('scheduled-at').max;
    button.addEventListener('click', () => {
        $('scheduled-at').value = value;
        validateTime();
    });
    target.append(button);
}

async function updateArrivals() {
    const sequence = ++arrivalsSequence;
    const department = $('department').value;
    const day = $('scheduled-at').value.slice(0, 10);
    const panel = $('arrivals-panel');
    panel.hidden = !department || !day;
    $('suggested-hours').replaceChildren();
    $('all-hour-values').replaceChildren();
    $('all-hours').hidden = true;
    if (panel.hidden) return;
    $('arrivals-note').textContent = 'Đang tải số liệu lượt đến.';
    try {
        const data = await api('/api/arrivals?department_id=' + encodeURIComponent(department) + '&day=' + encodeURIComponent(day));
        if (sequence !== arrivalsSequence) return;
        if (!data.hours.length) {
            $('arrivals-note').textContent = 'Chưa có số liệu lượt đến theo ngày trong tuần đã chọn cho khoa này.';
            return;
        }
        $('arrivals-note').textContent = 'Lượt check-in trung bình theo giờ, dựa trên ' + data.matching_days +
            ' ngày cùng thứ trong giai đoạn ' + dateOnly.format(slotValue(data.start + 'T12:00')) + ' – ' +
            dateOnly.format(slotValue(data.end + 'T12:00')) + '.';
        const possible = data.hours.filter(item => {
            const value = day + 'T' + hourLabel(item.hour);
            return value >= $('scheduled-at').min && value <= $('scheduled-at').max;
        });
        const suggestions = [...(possible.length ? possible : data.hours)]
            .sort((a, b) => a.average - b.average || a.hour - b.hour).slice(0, 3);
        suggestions.forEach(item => addHour($('suggested-hours'), item, day, true));
        data.hours.forEach(item => addHour($('all-hour-values'), item, day, true));
        $('all-hours').hidden = false;
    } catch {
        if (sequence === arrivalsSequence) $('arrivals-note').textContent = 'Tạm thời chưa tải được số liệu. Bạn vẫn có thể chọn giờ khám.';
    }
}

function details(target, registration, extra = []) {
    const department = catalog.departments.find(item => item.id === registration.department_id);
    const doctor = catalog.doctors.find(item => item.id === registration.doctor_id);
    const fields = [
        ['Họ và tên', registration.patient_name], ['Mục đích', catalog.purposes[registration.purpose]],
        ['Mã bệnh nhân', registration.patient_code], ['Chuyên khoa', department?.name],
        ['Bác sĩ', doctor?.name], ['Giờ hẹn', dateTime.format(new Date(registration.scheduled_at))], ...extra,
    ];
    target.replaceChildren();
    for (const [title, value] of fields) {
        if (!value) continue;
        const term = document.createElement('dt');
        const description = document.createElement('dd');
        term.textContent = title;
        description.textContent = value;
        target.append(term, description);
    }
}

function timeline(target, entries) {
    target.replaceChildren();
    for (const [title, time] of entries) {
        if (!time) continue;
        const row = document.createElement('li');
        row.className = 'stage done';
        const icon = document.createElement('span');
        icon.className = 'stage-icon';
        icon.setAttribute('aria-hidden', 'true');
        icon.textContent = '✓';
        const description = document.createElement('div');
        const heading = document.createElement('strong');
        heading.textContent = title;
        const stamp = document.createElement('p');
        stamp.textContent = dateTime.format(new Date(time));
        description.append(heading, stamp);
        row.append(icon, description);
        target.append(row);
    }
}

function renderProgress(progress) {
    $('progress').hidden = !progress;
    if (!progress) return;
    timeline($('visit-timeline'), [
        ['Đã tiếp nhận', progress.checked_in_at], ['Đã bắt đầu khám', progress.consultation_started_at],
        ['Đã hoàn tất khám', progress.consultation_completed_at],
    ]);
    const labs = $('lab-progress');
    labs.replaceChildren();
    if (!progress.orders.length) {
        const empty = document.createElement('p');
        empty.className = 'hint';
        empty.textContent = 'Lượt khám này chưa có chỉ định xét nghiệm.';
        labs.append(empty);
    }
    for (const order of progress.orders) {
        const item = document.createElement('details');
        item.className = 'lab-order';
        const summary = document.createElement('summary');
        summary.textContent = order.test_name + ' · ' + (order.status === 'COMPLETED' ? 'Hoàn tất xét nghiệm' : labels[order.status]);
        const events = document.createElement('ol');
        events.className = 'timeline';
        timeline(events, [
            ['Đã chỉ định', order.ordered_at], ['Đã lấy mẫu', order.collected_at],
            ['Bắt đầu xử lý', order.processing_started_at], ['Hoàn tất xét nghiệm', order.result_completed_at],
            ['Đã hủy', order.status === 'CANCELLED' ? order.status_changed_at : null],
        ]);
        item.append(summary, events);
        labs.append(item);
    }
}

function renderReceipt(data) {
    saved = data;
    $('receipt').hidden = false;
    $('receipt-title').textContent = labels[data.progress?.status || data.status] || 'Thông tin lượt khám';
    details($('receipt-details'), data, [['Mã đăng ký', data.request_id], ['Mã lịch hẹn', data.appointment_id]]);
    $('receipt-note').textContent = data.progress ? 'Tiến trình được cập nhật khi nhân viên ghi nhận từng bước.' :
        data.status === 'NO_SHOW' ? 'Lịch đã qua thời hạn check-in và được ghi nhận là vắng hẹn.' :
        'Đến quầy tiếp nhận trong khoảng 30 phút trước đến 30 phút sau giờ hẹn.';
    $('receipt-description').textContent = 'Xem thông tin và tiến trình của lịch đã chọn.';
    if (data.encounter_id && data.patient_code) setPatientCode(data.patient_code);
    renderProgress(data.progress);
}

function rememberRequest(value) {
    const key = 'hospital-request-' + user.user_id;
    try {
        if (value === null) sessionStorage.removeItem(key);
        else if (value) sessionStorage.setItem(key, value);
        else return sessionStorage.getItem(key);
    } catch {
        return null;
    }
    return null;
}

async function refreshReceipt() {
    const selected = $('my-bookings').value;
    if (!selected || refreshing?.selected === selected) return;
    const request = {selected, owner: user};
    refreshing = request;
    try {
        const data = await api('/api/registrations/' + encodeURIComponent(selected));
        if (refreshing === request && user === request.owner && $('my-bookings').value === selected) {
            feedback('receipt-error', '');
            renderReceipt(data);
        }
    } catch (error) {
        if (refreshing === request && user === request.owner && $('my-bookings').value === selected) feedback('receipt-error', error.message);
    } finally {
        if (refreshing === request) refreshing = null;
    }
}

async function loadRegistrations(preferred) {
    const owner = user;
    const {registrations} = await api('/api/registrations');
    if (owner !== user) return;
    const select = $('my-bookings');
    const request = rememberRequest();
    const wanted = preferred || request || select.value;
    select.replaceChildren();
    $('receipt-picker').hidden = !registrations.length;
    $('receipt').hidden = true;
    for (const row of registrations) {
        const date = row.scheduled_at ? dateTime.format(new Date(row.scheduled_at)) : 'Giờ hẹn đang cập nhật';
        option(select, row.request_id, date + ' · ' + (labels[row.status] || row.status));
    }
    if (registrations.some(row => row.request_id === wanted)) select.value = wanted;
    if (request && registrations.some(row => row.request_id === request)) rememberRequest(null);
    if (registrations.length) await refreshReceipt();
    else $('receipt-description').textContent = 'Bạn chưa có lịch khám.';
}

function resetBooking() {
    pending = null;
    $('booking-form').reset();
    setPatientCode(user.patient_code);
    $('scheduled-at').value = catalog.default_slot_local;
    $('booking-fields').disabled = false;
    $('submit').disabled = false;
    feedback('error', '');
    setDoctors();
    validateTime();
    updateArrivals();
}

async function setUser(actor) {
    user = actor?.role === 'PATIENT' ? actor : null;
    $('active-user').hidden = !actor;
    $('active-user').textContent = actor?.username || '';
    $('logout').hidden = !actor;
    $('account').hidden = Boolean(actor);
    $('workspace').hidden = !user;
    $('my-bookings').replaceChildren();
    $('receipt').hidden = true;
    $('receipt-picker').hidden = true;
    $('receipt-description').textContent = 'Bạn chưa có lịch khám.';
    $('receipt-details').replaceChildren();
    $('visit-timeline').replaceChildren();
    $('lab-progress').replaceChildren();
    saved = null;
    pending = null;
    refreshing = null;
    if (!user) {
        $('booking-form').reset();
        feedback('page-error', actor ? 'Tài khoản nhân viên có thể tiếp tục tại Khu vực nhân viên.' : '');
        return;
    }
    feedback('page-error', '');
    resetBooking();
    await loadRegistrations();
}

async function authenticate(path) {
    if (busy || !$('auth-form').reportValidity()) return;
    busy = true;
    feedback('auth-error', '');
    try {
        const data = await api(path, {username: $('username').value, password: $('password').value});
        $('auth-form').reset();
        await setUser(data.user);
    } catch (error) {
        feedback(user ? 'page-error' : 'auth-error', error.message);
    } finally {
        busy = false;
    }
}

$('auth-form').addEventListener('submit', event => {
    event.preventDefault();
    authenticate('/api/auth/login');
});
$('sign-up').addEventListener('click', () => authenticate('/api/auth/register'));
$('logout').addEventListener('click', async () => {
    if (busy) return;
    busy = true;
    try {
        await api('/api/auth/logout', {});
        await setUser(null);
    } catch (error) {
        feedback('page-error', error.message);
    } finally {
        busy = false;
    }
});
$('department').addEventListener('change', () => {
    setDoctors();
    updateArrivals();
});
for (const type of ['input', 'change', 'focus', 'invalid']) {
    $('scheduled-at').addEventListener(type, () => validateTime());
}
$('scheduled-at').addEventListener('change', updateArrivals);
$('booking-form').addEventListener('submit', event => {
    event.preventDefault();
    if (busy || !user) return;
    feedback('error', '');
    if (!pending) {
        if (!validateTime(true) || !$('booking-form').reportValidity()) return;
        pending = {
            request_id: rememberRequest() || crypto.randomUUID(),
            patient_name: $('patient-name').value.trim(), patient_type: user.patient_code ? 'RETURNING' : 'FIRST',
            purpose: $('purpose').value, patient_code: user.patient_code || '',
            doctor_id: Number($('doctor').value), department_id: Number($('department').value),
            scheduled_at: $('scheduled-at').value + ':00+07:00',
        };
    }
    details($('confirmation-details'), pending);
    feedback('confirmation-error', '');
    $('confirmation').showModal();
});
$('edit').addEventListener('click', () => {
    if (busy || $('booking-fields').disabled) return;
    $('confirmation').close();
    pending = null;
});
$('confirmation').addEventListener('cancel', event => {
    if (busy || $('booking-fields').disabled) event.preventDefault();
    else pending = null;
});
$('confirm').addEventListener('click', async () => {
    if (busy || !pending) return;
    busy = true;
    $('confirm').disabled = true;
    $('edit').disabled = true;
    rememberRequest(pending.request_id);
    try {
        const data = await api('/api/registrations', pending);
        rememberRequest(null);
        pending = null;
        $('confirmation').close();
        $('booking-fields').disabled = true;
        $('submit').disabled = true;
        renderReceipt(data);
        await loadRegistrations(data.request_id);
    } catch (error) {
        if (!pending) {
            feedback('receipt-error', error.message);
        } else {
            const uncertain = !error.status || error.status >= 500;
            if (!uncertain) rememberRequest(null);
            $('booking-fields').disabled = uncertain;
            feedback('confirmation-error', error.message + (uncertain ? ' Thử lại cùng yêu cầu này để tránh trùng.' : ''));
        }
    } finally {
        busy = false;
        $('confirm').disabled = false;
        $('edit').disabled = Boolean(pending && $('booking-fields').disabled);
    }
});
$('new').addEventListener('click', resetBooking);
$('refresh').addEventListener('click', refreshReceipt);
$('my-bookings').addEventListener('change', refreshReceipt);
setInterval(() => {
    if (!user || busy || !saved) return;
    const progress = saved.progress;
    if (saved.status === 'SCHEDULED' || progress?.status === 'CHECKED_IN' ||
        progress?.status === 'IN_CONSULTATION' || progress?.orders.some(order => !['COMPLETED', 'CANCELLED'].includes(order.status))) {
        refreshReceipt();
    }
}, 15000);

(async () => {
    try {
        const results = await Promise.all([api('/api/catalogs'), api('/api/auth/session')]);
        catalog = results[0];
        serverOffset = Date.parse(catalog.server_now) - Date.now();
        for (const [value, label] of Object.entries(catalog.purposes)) option($('purpose'), value, label);
        for (const department of catalog.departments) option($('department'), department.id, department.name);
        await setUser(results[1].user);
    } catch (error) {
        feedback('page-error', 'Chưa tải được trang đặt lịch. ' + error.message);
    }
})();
