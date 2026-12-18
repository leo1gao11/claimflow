-- Reference data: maximum allowed amount per procedure (CPT) code.
create table fee_schedule (
    procedure_code varchar(10)    primary key,
    description    varchar(200)   not null,
    max_allowed    numeric(12, 2) not null check (max_allowed > 0)
);

create table claims (
    id                uuid           primary key,
    claim_number      varchar(64)    not null,
    member_id         varchar(64)    not null,
    provider_id       varchar(64)    not null,
    procedure_code    varchar(10)    not null,
    diagnosis_code    varchar(10)    not null,
    service_date      date           not null,
    billed_amount     numeric(12, 2) not null check (billed_amount > 0),
    allowed_amount    numeric(12, 2),
    paid_amount       numeric(12, 2),
    status            varchar(20)    not null,
    rejection_reason  varchar(64),
    publish_attempts  integer        not null default 0,
    last_published_at timestamptz,
    processed_at      timestamptz,
    created_at        timestamptz    not null,
    updated_at        timestamptz    not null,
    version           bigint         not null default 0,
    constraint uq_claims_claim_number unique (claim_number),
    constraint ck_claims_status check (status in ('RECEIVED', 'PROCESSED', 'REJECTED', 'FAILED'))
);

-- Member / provider look-ups, newest service first.
create index idx_claims_member   on claims (member_id, service_date desc);
create index idx_claims_provider on claims (provider_id, service_date desc);

-- Analytics scan by service-date range. INCLUDE makes it a covering index,
-- so summary queries can be answered with an index-only scan.
create index idx_claims_service_date on claims (service_date)
    include (status, provider_id, billed_amount, allowed_amount, paid_amount);

-- Duplicate detection during adjudication.
create index idx_claims_duplicate_check on claims (member_id, provider_id, procedure_code, service_date)
    where status = 'PROCESSED';

-- The sweeper only ever looks at claims still waiting for processing; a partial
-- index keeps it tiny no matter how large the processed history grows.
create index idx_claims_pending on claims ((coalesce(last_published_at, created_at)))
    where status = 'RECEIVED';

create table dead_letters (
    id              bigserial     primary key,
    claim_id        uuid,
    source_topic    varchar(200)  not null,
    kafka_partition integer       not null,
    kafka_offset    bigint        not null,
    message_key     varchar(200),
    payload         text,
    exception_class varchar(300),
    error_message   text,
    failed_at       timestamptz   not null,
    replayed_at     timestamptz
);

create index idx_dead_letters_open on dead_letters (failed_at desc) where replayed_at is null;

-- Illustrative fee schedule (amounts are made up for the demo).
insert into fee_schedule (procedure_code, description, max_allowed) values
    ('99203', 'Office visit, new patient, low complexity',          150.00),
    ('99213', 'Office visit, established patient, low complexity',  110.00),
    ('99214', 'Office visit, established patient, moderate',        160.00),
    ('80053', 'Comprehensive metabolic panel',                       15.00),
    ('85025', 'Complete blood count with differential',              11.00),
    ('36415', 'Routine venipuncture',                                 3.00),
    ('71046', 'Chest X-ray, 2 views',                                40.00),
    ('93000', 'Electrocardiogram with interpretation',               17.00);
