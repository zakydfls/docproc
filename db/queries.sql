-- Contoh independen, bukan migrasi. Bind parameter $n saat menjalankan query.

-- 1. Dokumen dalam batch $1, diurutkan berdasarkan ID, beserta metadata batch.
SELECT d.*, b.batch_no, b.total_documents, b.created_at AS batch_created_at
FROM batches AS b
JOIN documents AS d ON d.batch_id = b.id
WHERE b.batch_no = $1
ORDER BY d.id;

-- 2. Hitung semua status per batch, termasuk hitungan nol dan batch kosong.
SELECT b.id, b.batch_no, b.total_documents,
       count(*) FILTER (WHERE d.status = 'PENDING') AS pending,
       count(*) FILTER (WHERE d.status = 'PROCESSING') AS processing,
       count(*) FILTER (WHERE d.status = 'SUCCESS') AS success,
       count(*) FILTER (WHERE d.status = 'FAILED') AS failed
FROM batches AS b
LEFT JOIN documents AS d ON d.batch_id = b.id
GROUP BY b.id, b.batch_no
ORDER BY b.id;

-- 3. Batch belum selesai. FAILED yang masih punya jatah dihitung meski backoff belum habis.
SELECT b.id, b.batch_no, b.total_documents, b.created_at
FROM batches AS b
WHERE EXISTS (
    SELECT 1
    FROM documents AS d
    WHERE d.batch_id = b.id
      AND (d.status IN ('PENDING', 'PROCESSING')
           OR (d.status = 'FAILED' AND d.attempt_count < d.max_attempts))
)
ORDER BY b.id;

-- 4. Dokumen yang sudah bisa di-retry sekarang, termasuk jadwal NULL.
SELECT d.*
FROM documents AS d
WHERE d.status = 'FAILED' AND d.attempt_count < d.max_attempts
  AND (d.next_retry_at IS NULL OR d.next_retry_at <= now())
ORDER BY d.id;

-- 5. Klaim maksimal $2 dokumen dari batch $1; commit sebelum I/O ke Principal.
WITH candidates AS (
    SELECT d.id
    FROM batches AS b
    JOIN documents AS d ON d.batch_id = b.id
    WHERE b.batch_no = $1
      AND d.status = 'PENDING'
      AND d.attempt_count < d.max_attempts
    ORDER BY d.id
    LIMIT $2
    FOR UPDATE OF d SKIP LOCKED
)
UPDATE documents AS d
SET status = 'PROCESSING', attempt_count = d.attempt_count + 1, updated_at = now()
FROM candidates AS c
WHERE d.id = c.id
RETURNING d.*;

-- 6. Tambah indeks unik callback_id jika belum ada.
CREATE UNIQUE INDEX IF NOT EXISTS document_callbacks_callback_id_key
    ON document_callbacks (callback_id);

-- $1 = dokumen, $2 = callback, $3 = status, $4 = pesan (NULL berarti kosong).
-- Satu ID kembali berarti event baru; nol baris berarti duplikat.
-- Ini hanya contoh insert; proses callback lengkap memakai nomor 7.
INSERT INTO document_callbacks (document_id, callback_id, status, payload)
VALUES ($1, $2, $3, jsonb_build_object('message', COALESCE(CAST($4 AS text), '')))
ON CONFLICT (callback_id) DO NOTHING
RETURNING id;

-- 7. Catat callback dan ubah status secara atomik. $1–$4 seperti nomor 6;
-- $5 dan $6 adalah jadwal retry untuk percobaan 1 dan 2 (boleh NULL).
BEGIN;
WITH new_event AS (
    INSERT INTO document_callbacks (document_id, callback_id, status, payload)
    VALUES ($1, $2, $3, jsonb_build_object('message', COALESCE(CAST($4 AS text), '')))
    ON CONFLICT (callback_id) DO NOTHING
    RETURNING document_id, status, payload
)
UPDATE documents AS d
SET status = e.status,
    last_error = CASE WHEN e.status = 'SUCCESS' THEN NULL ELSE e.payload->>'message' END,
    next_retry_at = CASE WHEN e.status = 'FAILED' THEN
        CASE d.attempt_count WHEN 1 THEN CAST($5 AS timestamptz) WHEN 2 THEN CAST($6 AS timestamptz) END
    END,
    updated_at = now()
FROM new_event AS e
WHERE d.id = e.document_id
  AND ((e.status = 'FAILED' AND d.status = 'PROCESSING')
       OR (e.status = 'SUCCESS' AND d.status IN ('PROCESSING', 'FAILED')));
COMMIT;

-- 8. batch_id dan status menyaring pekerjaan; id mendukung ORDER BY saat keduanya tetap.
-- Indeks parsial lebih kecil, tetapi perubahan ke/dari PENDING atau FAILED
-- tetap menambah biaya tulis.
CREATE INDEX IF NOT EXISTS documents_batch_work_idx ON documents (batch_id, status, id)
    WHERE status IN ('PENDING', 'FAILED');
