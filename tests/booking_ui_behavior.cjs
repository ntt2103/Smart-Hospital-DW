const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const bookingDir = path.join(__dirname, '../src/booking');
const html = fs.readFileSync(path.join(bookingDir, 'index.html'), 'utf8');
const script = fs.readFileSync(path.join(bookingDir, 'patient.js'), 'utf8');
const now = Date.parse('2026-12-01T03:00:00Z');
const scheduled = '2026-12-02T11:00';
const user = {user_id: 7, role: 'PATIENT', username: 'nguyen.minh.an', patient_code: null};
const ready = () => new Promise(setImmediate);

class TestDate extends Date {
    constructor(...args) { super(...(args.length ? args : [now])); }
    static now() { return now; }
}

class Element {
    constructor(tag) {
        this.tag = tag;
        this.value = '';
        this.hidden = false;
        this.disabled = false;
        this.children = [];
        this.handlers = new Map();
    }

    addEventListener(name, handler) {
        const handlers = this.handlers.get(name) || [];
        handlers.push(handler);
        this.handlers.set(name, handlers);
    }

    append(...values) {
        if (this.tag === 'select' && !this.children.length && values.length) this.value = values[0].value;
        this.children.push(...values);
    }

    replaceChildren(...values) { this.children = []; this.value = ''; this.append(...values); }
    get options() { return this.children; }
    setCustomValidity(value) { this.validationMessage = value; }
    setAttribute(name, value) { this[name] = value; }
    reportValidity() { return !this.validationMessage; }
    reset() {}
    showModal() { this.open = true; }
    close() { this.open = false; }

    async act(event) {
        assert.ok(this.handlers.has(event), `Missing ${event} handler for ${this.tag}`);
        await Promise.all(this.handlers.get(event).map(handler => handler({preventDefault() {}})));
    }
}

function harness({actor = user, initialReceipts = [], failOnce = false} = {}) {
    const elements = new Map();
    for (const [, tag, id] of html.matchAll(/<([a-z][a-z0-9-]*)\b[^>]*\bid="([^"]+)"/gi)) {
        elements.set(id, new Element(tag));
    }
    const el = id => {
        assert.ok(elements.has(id), `Missing element ${id}`);
        return elements.get(id);
    };
    for (const id of ['purpose', 'department', 'doctor']) el(id).append(new Element('option'));
    el('booking-form').reset = () => {
        for (const id of ['patient-name', 'purpose', 'department', 'doctor']) el(id).value = '';
    };

    const sessionStorage = new Map();
    const posts = [];
    const writes = [];
    const reads = [];
    const receipts = new Map(initialReceipts.map(receipt => [receipt.request_id, receipt]));
    const pausedReads = new Map();
    let interval;
    let fail = failOnce;
    const respond = (data, status = 200) => ({ok: status < 400, status, json: async () => data});
    const fetch = async (url, options = {}) => {
        if (options.method === 'POST') {
            writes.push(url);
            assert.equal(url, '/api/registrations', 'patient UI does not write clinical progress');
            const payload = JSON.parse(options.body);
            posts.push(payload);
            if (fail) {
                fail = false;
                throw new TypeError('network failure');
            }
            const receipt = {...payload, registration_saved: true, awaiting_patient_code: !payload.patient_code,
                appointment_id: 99, encounter_id: null, status: 'SCHEDULED', progress: null};
            receipts.set(receipt.request_id, receipt);
            return respond(receipt);
        }
        reads.push(url);
        if (url === '/api/auth/session') return respond({user: actor && {...actor}});
        if (url === '/api/catalogs') return respond({
            server_now: new Date(now).toISOString(), default_slot_local: scheduled,
            purposes: {GENERAL: 'Khám sức khỏe tổng quát', FOLLOW_UP: 'Tái khám theo lịch hẹn'},
            departments: [{id: 1, name: 'Nội tổng quát'}], doctors: [{id: 1, name: 'Nguyễn Minh An', department_id: 1}],
        });
        if (url === '/api/registrations') return respond({registrations: [...receipts.values()]});
        if (url.startsWith('/api/registrations/')) {
            const requestId = url.split('/').at(-1);
            const receipt = receipts.get(requestId);
            await pausedReads.get(requestId);
            return receipt ? respond(receipt) : respond({error: 'Không tìm thấy lịch hẹn.'}, 404);
        }
        if (url.startsWith('/api/arrivals?')) return respond({
            start: '2026-11-02', end: '2026-11-29', matching_days: 4,
            hours: [{hour: 8, average: 4, observed_days: 4}, {hour: 10, average: 1.5, observed_days: 2},
                {hour: 13, average: 3, observed_days: 4}, {hour: 15, average: 2, observed_days: 3}],
        });
        throw new Error('Unexpected ' + url);
    };
    const context = vm.createContext({
        document: {getElementById: el, createElement: tag => new Element(tag)},
        sessionStorage: {
            getItem: key => sessionStorage.get(key) || null,
            setItem: (key, value) => sessionStorage.set(key, value),
            removeItem: key => sessionStorage.delete(key),
        },
        crypto: crypto.webcrypto, Date: TestDate, Intl, AbortSignal, fetch,
        setInterval: handler => { interval = handler; return 0; },
    });
    vm.runInContext(script, context, {filename: 'patient.js'});
    return {
        el, posts, reads, writes, sessionStorage,
        setReceipt: value => { receipts.set(value.request_id, value); }, tick: () => interval(),
        pauseReceipt: requestId => {
            let resume;
            pausedReads.set(requestId, new Promise(resolve => { resume = resolve; }));
            return () => { pausedReads.delete(requestId); resume(); };
        },
        act: (id, event = 'click') => el(id).act(event),
    };
}

async function checkBooking() {
    const h = harness({failOnce: true});
    await ready();
    assert.equal(h.el('workspace').hidden, false);
    assert.equal(h.el('patient-code-field').hidden, true);
    assert.equal(h.el('purpose').options.find(option => option.value === 'FOLLOW_UP').disabled, true);
    h.el('purpose').value = 'GENERAL';
    h.el('patient-name').value = 'Nguyễn Minh An';
    h.el('department').value = '1';
    await h.act('department', 'change');
    await ready();
    h.el('doctor').value = '1';
    assert.ok(h.reads.includes('/api/arrivals?department_id=1&day=2026-12-02'));
    assert.equal(h.el('arrivals-panel').hidden, false);
    assert.match(h.el('arrivals-note').textContent, /4 ngày cùng thứ/);
    assert.deepEqual(h.el('suggested-hours').children.map(button => button.textContent.slice(0, 5)),
        ['10:00', '15:00', '13:00']);
    assert.equal(h.el('all-hour-values').children.length, 4);
    await h.el('suggested-hours').children[0].act('click');
    assert.equal(h.el('scheduled-at').value, '2026-12-02T10:00');

    await h.act('booking-form', 'submit');
    assert.equal(h.posts.length, 0, 'preview never creates a registration');
    assert.equal(h.el('confirmation').open, true);
    await h.act('confirm');
    assert.equal(h.posts.length, 1);
    assert.equal(h.el('booking-fields').disabled, true, 'ambiguous result locks the payload');
    assert.equal(h.el('edit').disabled, true);
    assert.equal(h.sessionStorage.size, 1);
    await h.act('confirm');
    assert.equal(h.posts.length, 2);
    assert.deepEqual(h.posts[0], h.posts[1], 'retry retains UUID and payload');
    assert.equal(h.posts[1].patient_type, 'FIRST');
    assert.equal(h.posts[1].scheduled_at, '2026-12-02T10:00:00+07:00');
    assert.equal(h.el('receipt').hidden, false);
    assert.equal(h.el('confirmation').open, false);

    h.setReceipt({...h.posts[1], status: 'NO_SHOW', appointment_id: 99, encounter_id: null, progress: null});
    await h.act('refresh');
    assert.equal(h.el('receipt-title').textContent, 'Vắng hẹn');
    assert.match(h.el('receipt-note').textContent, /vắng hẹn/);
    await h.act('new');
    assert.equal(h.sessionStorage.size, 0);
    assert.equal(h.el('booking-fields').disabled, false);
    h.el('scheduled-at').value = '2026-12-01T10:10';
    await h.act('booking-form', 'submit');
    assert.match(h.el('slot-error').textContent, /30 phút/);
    assert.equal(h.el('scheduled-at')['aria-invalid'], 'true');
    assert.equal(h.posts.length, 2);
    h.el('scheduled-at').value = '2026-12-01T10:31';
    await h.act('scheduled-at', 'input');
    assert.equal(h.el('slot-error').hidden, true);
    assert.equal(h.el('scheduled-at')['aria-invalid'], 'false');
}

async function checkProgress() {
    const timestamp = '2026-11-30T03:30:00Z';
    const actor = {...user, patient_id: 22, patient_code: 'BN-00000022'};
    const order = {test_name: 'Công thức máu', status: 'PROCESSING', ordered_at: timestamp,
        collected_at: timestamp, processing_started_at: timestamp, result_completed_at: null};
    const progress = {status: 'COMPLETED', checked_in_at: timestamp,
        consultation_started_at: timestamp, consultation_completed_at: timestamp, orders: [order]};
    const receipt = {request_id: crypto.randomUUID(), encounter_id: 4, appointment_id: 3, status: 'CHECKED_IN',
        patient_code: actor.patient_code, patient_name: 'Nguyễn Minh An', department_id: 1, doctor_id: 1,
        scheduled_at: timestamp, purpose: 'FOLLOW_UP', progress};
    const h = harness({actor, initialReceipts: [receipt]});
    await ready();
    assert.equal(h.el('patient-code-field').hidden, false);
    assert.equal(h.el('patient-code').value, actor.patient_code);
    assert.equal(h.el('purpose').options.find(option => option.value === 'FOLLOW_UP').disabled, false);
    assert.match(html, /id="patient-code" readonly/);
    assert.doesNotMatch(html, /id="checkin"/);
    assert.equal(h.el('progress').hidden, false);
    assert.equal(h.el('visit-timeline').children.length, 3);
    assert.match(h.el('lab-progress').children[0].children[0].textContent, /Công thức máu · Đang xử lý/);

    h.setReceipt({...receipt, progress: {...progress,
        orders: [{...order, status: 'COMPLETED', result_completed_at: timestamp}]}});
    h.tick();
    await ready();
    assert.match(h.el('lab-progress').children[0].children[0].textContent, /Hoàn tất xét nghiệm/);
    const readCount = h.reads.length;
    h.tick();
    await ready();
    assert.equal(h.reads.length, readCount, 'finished consultations and orders stop polling');
    assert.deepEqual(h.writes, []);

    h.el('patient-name').value = receipt.patient_name;
    h.el('purpose').value = 'FOLLOW_UP';
    h.el('department').value = '1';
    await h.act('department', 'change');
    h.el('doctor').value = '1';
    await h.act('booking-form', 'submit');
    await h.act('confirm');
    assert.equal(h.posts[0].patient_type, 'RETURNING');
    assert.equal(h.posts[0].patient_code, actor.patient_code);
}

async function checkReceiptSelection() {
    const first = {request_id: crypto.randomUUID(), status: 'NO_SHOW', scheduled_at: '2026-11-30T03:30:00Z'};
    const second = {...first, request_id: crypto.randomUUID(), status: 'SCHEDULED'};
    const h = harness({initialReceipts: [first, second]});
    await ready();
    assert.equal(h.el('receipt-title').textContent, 'Vắng hẹn');

    const resume = h.pauseReceipt(first.request_id);
    const firstRead = h.act('refresh');
    h.el('my-bookings').value = second.request_id;
    await h.act('my-bookings', 'change');
    assert.equal(h.el('receipt-title').textContent, 'Đã đặt lịch');
    resume();
    await firstRead;
    assert.equal(h.el('receipt-title').textContent, 'Đã đặt lịch', 'an older response cannot overwrite a new selection');
}

(async () => {
    assert.match(html, /<script src="\/patient\.js" defer><\/script>/);
    await checkBooking();
    await checkProgress();
    await checkReceiptSelection();
    console.log('Booking UI checks PASS: preview, retry isolation, slot validation, arrivals, and read-only progress.');
})().catch(error => { console.error(error); process.exitCode = 1; });
