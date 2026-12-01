CREATE SCHEMA care;
REVOKE ALL ON SCHEMA care FROM PUBLIC;

CREATE TABLE care.app_users (
    user_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    username TEXT NOT NULL UNIQUE CHECK (username ~ '^[a-z0-9][a-z0-9._-]{2,63}$'),
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL,
    patient_id BIGINT UNIQUE REFERENCES public.patients(patient_id),
    department_id BIGINT REFERENCES public.departments(department_id),
    doctor_id BIGINT REFERENCES public.doctors(doctor_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (
        (role = 'PATIENT' AND department_id IS NULL AND doctor_id IS NULL)
        OR (role = 'RECEPTION' AND patient_id IS NULL AND doctor_id IS NULL)
        OR (role = 'DOCTOR' AND patient_id IS NULL AND department_id IS NOT NULL AND doctor_id IS NOT NULL)
        OR (role = 'LAB' AND patient_id IS NULL AND department_id IS NULL AND doctor_id IS NULL)
    )
);

CREATE TABLE care.app_sessions (
    token_hash BYTEA PRIMARY KEY CHECK (octet_length(token_hash) = 32),
    user_id BIGINT NOT NULL REFERENCES care.app_users(user_id) ON DELETE CASCADE,
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX app_sessions_user_expiry_idx ON care.app_sessions(user_id, expires_at);

ALTER TABLE public.booking_registrations ADD COLUMN user_id BIGINT REFERENCES care.app_users(user_id);
CREATE INDEX booking_registrations_user_idx ON public.booking_registrations(user_id) WHERE user_id IS NOT NULL;

CREATE TABLE care.status_history (
    history_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    actor_user_id BIGINT NOT NULL REFERENCES care.app_users(user_id),
    encounter_id BIGINT NOT NULL REFERENCES public.encounters(encounter_id),
    lab_order_id BIGINT REFERENCES public.lab_orders(lab_order_id),
    previous_status TEXT,
    new_status TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX care_status_history_encounter_idx ON care.status_history(encounter_id, occurred_at);

CREATE TABLE care.lab_order_requests (
    request_id UUID PRIMARY KEY,
    lab_order_id BIGINT NOT NULL UNIQUE REFERENCES public.lab_orders(lab_order_id)
);

GRANT USAGE ON SCHEMA care TO hospital_writer;
GRANT SELECT, INSERT ON care.app_users TO hospital_writer;
GRANT UPDATE (patient_id, password_hash) ON care.app_users TO hospital_writer;
GRANT SELECT, INSERT, DELETE ON care.app_sessions TO hospital_writer;
GRANT SELECT, INSERT ON care.status_history, care.lab_order_requests TO hospital_writer;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA care TO hospital_writer;
