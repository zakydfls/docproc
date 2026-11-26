CREATE TABLE batches (
    id BIGSERIAL PRIMARY KEY CHECK (id > 0),
    batch_no VARCHAR(64) NOT NULL UNIQUE,
    total_documents INT NOT NULL DEFAULT 0 CHECK (total_documents >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE documents (
    id BIGSERIAL PRIMARY KEY CHECK (id > 0),
    batch_id BIGINT NOT NULL REFERENCES batches (id),
    document_no VARCHAR(64) NOT NULL,
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload) IN ('string', 'null')),
    status VARCHAR(16) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'PROCESSING', 'SUCCESS', 'FAILED')),
    attempt_count INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 3 CHECK (max_attempts = 3),
    last_error TEXT,
    next_retry_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT documents_batch_id_document_no_key UNIQUE (batch_id, document_no),
    CHECK (attempt_count BETWEEN 0 AND max_attempts)
);

CREATE TABLE document_callbacks (
    id BIGSERIAL PRIMARY KEY CHECK (id > 0),
    document_id BIGINT NOT NULL REFERENCES documents (id),
    callback_id VARCHAR(128) NOT NULL UNIQUE,
    status VARCHAR(16) NOT NULL CHECK (status IN ('SUCCESS', 'FAILED')),
    payload JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX documents_batch_work_idx ON documents (batch_id, status, id)
    WHERE status IN ('PENDING', 'FAILED');
