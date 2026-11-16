ALTER TABLE public.encounters
 ADD COLUMN preliminary_diagnosis_id BIGINT REFERENCES public.diagnoses(diagnosis_id),
 ADD CONSTRAINT encounter_preliminary_diagnosis_context CHECK (
   preliminary_diagnosis_id IS NULL OR
   (encounter_type='OUTPATIENT' AND consultation_started_at IS NOT NULL)
 );
