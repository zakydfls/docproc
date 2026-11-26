# docproc — pengiriman dokumen batch

Service Go untuk menerima batch, mengirim dokumen ke API eksternal Principal,
dan memproses hasil callback. Enam operasi utama tersedia sebagai API Go.
Adapter HTTP menyediakan endpoint callback, bukan server standalone.
Aplikasi menyediakan `PrincipalClient.Submit(ctx, doc)`. Return `nil` berarti
request diterima, bukan dokumen sudah diproses. Client harus mengikuti
cancellation dan deadline dari `ctx`.

## Arsitektur

- [`domain/`](domain): entitas dokumen dan batch, tipe status, serta error domain.
- [`usecase/`](usecase): keenam method `Service` dan port yang digunakannya,
  `Repository` serta `PrincipalClient`. Kode produksi di package ini hanya
  mengimpor domain dan standard library.
- [`infrastructure/memory/`](infrastructure/memory): adapter in-memory dan test kontrak.
- [`infrastructure/postgres/`](infrastructure/postgres): adapter PostgreSQL/GORM dan
  integration test.
- [`transport/callbackhttp/`](transport/callbackhttp): adapter HTTP yang
  meneruskan `POST /callbacks` ke `HandleCallback`.

`usecase` mendefinisikan port `Repository` dan `PrincipalClient`. Aplikasi
memilih adapter dan memasukkannya saat membuat `Service`.

## Menjalankan

Perlu Go 1.25 atau lebih baru. Unit test tidak memerlukan database atau koneksi
ke Principal.

```sh
go build ./...
go test -race -count=10 ./...
go test -run '^$' -bench . -benchmem ./...
```

Untuk repository persisten, terapkan [`db/schema.sql`](db/schema.sql) ke database
aplikasi, buka koneksi PostgreSQL dengan driver GORM, lalu buat
`usecase.NewService(postgres.New(db), principalClient)` dengan import
`docproc/usecase` dan `docproc/infrastructure/postgres`. Untuk in-memory, ganti
`postgres.New(db)` dengan `memory.New()` dari `docproc/infrastructure/memory`.
Berikan `postgres.New` koneksi GORM utama, bukan handle transaksi aktif:
claim harus commit sebelum service memanggil Principal.

Jika database lokal dibuat dari skema lama tanpa `batches.total_documents`,
hentikan proses yang melakukan write dan jalankan backfill ini sekali. Set
`DATABASE_URL` ke DSN database tersebut. Untuk database baru, lewati langkah ini.

```sh
psql "${DATABASE_URL:?Set DATABASE_URL}" -X -v ON_ERROR_STOP=1 --single-transaction \
  -c 'ALTER TABLE batches ADD COLUMN total_documents INT NOT NULL DEFAULT 0 CHECK (total_documents >= 0)' \
  -c 'UPDATE batches AS b
      SET total_documents = counts.total
      FROM (SELECT batch_id, count(*) AS total FROM documents GROUP BY batch_id) AS counts
      WHERE counts.batch_id = b.id'
```

Jika skema lama juga belum punya `documents.next_retry_at`, jalankan:

```sh
psql "${DATABASE_URL:?Set DATABASE_URL}" -X -v ON_ERROR_STOP=1 \
  -c 'ALTER TABLE documents ADD COLUMN next_retry_at TIMESTAMPTZ'
```

Dokumen gagal tanpa jadwal bisa langsung di-retry jika jatah attempt masih ada.

Integration test memakai PostgreSQL sungguhan dan membuat serta menghapus skema
unik miliknya. Gunakan **database pengujian**, dengan user yang punya izin
`CREATE` pada database. Tidak perlu menerapkan skema manual untuk test:

```sh
DOCPROC_TEST_DSN='postgres://localhost:5432/docproc_test?sslmode=disable' \
  go test -race -count=10 ./...
```

Tanpa `DOCPROC_TEST_DSN`, integration test PostgreSQL dilewati.
[`db/queries.sql`](db/queries.sql) berisi delapan contoh, bukan migrasi.
Jalankan setiap contoh terpisah dengan parameter binding. Batch yang menunggu
backoff masih dianggap belum selesai, tetapi query retry hanya mengambil
dokumen yang sudah waktunya di-retry. Jawaban esai ada di
[`docs/answers.md`](docs/answers.md).

## HTTP callback

Pasang `callbackhttp.NewHandler(svc)` dari `docproc/transport/callbackhttp` pada
server aplikasi. Gunakan instance `svc` yang juga memproses batch.
`POST /callbacks` menerima `Content-Type: application/json` dengan body
maksimal 64 KiB, misalnya:

```json
{"callback_id":"evt-123","document_id":"42","status":"SUCCESS","message":"processed"}
```

`callback_id`, `document_id`, dan `status` (`SUCCESS` atau `FAILED`) wajib.
`message` opsional dan tidak boleh mengandung NUL. Respons: `204`
jika diterima atau duplikat, `400` untuk input tidak valid, `404` jika dokumen
tidak ditemukan, `405` untuk method selain `POST`, `413` jika body terlalu
besar, `415` untuk media type yang salah, `503` untuk pembatalan atau timeout,
dan `500` untuk error internal.

```sh
go test -race -v ./transport/callbackhttp
```

Test membuka server lokal dan mengirim request HTTP tanpa memerlukan
PostgreSQL atau Principal sungguhan.

## Alur dan keputusan

1. `CreateBatch` melakukan insert batch dan semua dokumen `PENDING` secara
   atomik. Input dokumen: `DocumentNo` dan `Payload`. Repository membuat ID.
   `BatchNo` unik, `DocumentNo` unik per batch. Duplikat mengembalikan error.
   Batch kosong langsung `COMPLETED`.
2. `ProcessBatch` mengambil snapshot ID yang `PENDING` dan menunggu worker
   miliknya, **bukan** menunggu callback. `ProcessDocument` juga bisa dipanggil
   langsung. Semua jalur memakai semaphore yang sama per `Service`, maksimal tiga
   `Submit` aktif lintas batch. Claim atomik menaikkan attempt dan mengubah status
   sebelum I/O. Tidak ada lock repository selama `Submit`. Dokumen yang tidak
   bisa diklaim, termasuk `SUCCESS`, dilewati.
3. `Submit` mendapat deadline 30 detik atau deadline caller yang lebih awal.
   Kegagalannya mengisi `LastError` hanya jika attempt yang sama masih
   `PROCESSING`. Adapter PostgreSQL mengganti NUL dan byte non-UTF-8 dengan
   karakter pengganti sebelum menyimpan `LastError`. `ProcessDocument` tetap
   mengembalikan error asli yang dibungkus. `ProcessBatch` terus memproses
   dokumen lain dan hanya mengembalikan error repository atau cancellation,
   bukan error submit yang sudah tercatat. Dokumen yang belum diklaim tetap
   `PENDING`. Update kegagalan submit memakai deadline lima detik, terpisah
   dari context caller.
4. `HandleCallback` mencatat `CallbackID` unik dan menerapkan transisi dalam
   satu operasi. Event duplikat tidak diproses ulang. Event baru yang tidak bisa
   mengubah status tetap disimpan sebagai audit. `SUCCESS` boleh datang sesudah
   `FAILED`, tetapi tidak bisa ditimpa atau disubmit ulang.
5. `RetryFailed` mengembalikan dokumen `FAILED` ke `PENDING` hanya jika masih
   punya jatah percobaan dan `next_retry_at` sudah tercapai. Jadwal dicatat saat
   submit atau callback gagal: *equal jitter* 500 ms–1 s setelah kegagalan
   pertama dan 1–2 s setelah kegagalan kedua. Kegagalan ketiga tidak dijadwalkan.
   Worker tidak melakukan sleep atau submit ulang otomatis. Caller memanggil
   `RetryFailed` dan `ProcessBatch` lagi. Batch tetap `IN_PROGRESS` selama backoff.
6. `GetBatchStatus` mengambil satu snapshot, termasuk hitungan nol untuk tiap
   status. Batch `PENDING` sebelum attempt pertama dan `IN_PROGRESS` jika sudah
   ada attempt dan masih ada pekerjaan. Batch `COMPLETED` ketika tidak ada
   dokumen `PENDING`, `PROCESSING`, atau `FAILED` yang masih punya jatah retry.
   `COMPLETED` tidak berarti semua dokumen sukses.

Error dari service diberi konteks dengan `%w`. Gunakan `errors.Is` untuk
mengenali sentinel domain seperti `ErrBatchNotFound` atau `ErrDocumentNotFound`.
Sentinel dideklarasikan sebagai konstanta bertipe, bukan variabel global.

Status batch dihitung dari dokumen saat dibaca. Row batch tidak berubah selama
pemrosesan, jadi menyimpan `created_at` saja, tanpa `updated_at`. PostgreSQL
menyimpan `total_documents` sebagai metadata tetap: `CreateBatch` mengisinya
dalam transaksi yang sama dengan insert dokumen. Claim, callback, dan retry
tidak mengubah keanggotaan batch. `GetBatchStatus` membaca total bersama
hitungan per status dalam satu query.

`documents.payload` tetap memakai JSONB. `[]byte` disimpan sebagai string
Base64 (atau JSON `null` untuk slice `nil`) agar byte asli bisa dipulihkan.
`document_callbacks.status` hanya menerima `SUCCESS` dan `FAILED`, yaitu
hasil yang dilaporkan Principal, bukan status internal pemrosesan.

Adapter PostgreSQL memakai model dan query builder GORM untuk bulk insert,
pencarian, agregasi, dan update bersyarat. Callback memakai `clause.OnConflict`
dan hanya menerapkan transisi ketika insert menghasilkan satu row, dalam
transaksi yang sama. Claim tetap berupa satu statement SQL eksplisit agar
`FOR UPDATE SKIP LOCKED`, update attempt, dan `RETURNING` mudah diperiksa.

Backoff aktif secara default. `usecase.WithRetryBaseDelay(d)` mengatur batas
atas retry pertama. Jendela berikutnya dua kali lebih besar, maksimum 30 detik.
Nilai nol menonaktifkan delay tanpa mengubah batas jumlah attempt.

## Structured logging

Suntikkan logger bila ingin mencatat event service:

```go
logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
svc := usecase.NewService(repo, principalClient, usecase.WithLogger(logger))
```

Event mencakup `batch_created`, `submit_failed`, `retry_queued`, dan
`callback_handled`, dengan field seperti `batch_no`, `document_id`, `attempt`,
atau `callback_id`. `submit_accepted` menggunakan level `DEBUG`. Log service
tidak menyertakan payload dokumen, pesan callback, atau teks error mentah.
Tanpa `WithLogger`, service tidak mengeluarkan log. Logger GORM punya
konfigurasi terpisah. Jangan log parameter SQL atau detail error database
yang bisa berisi data dokumen.

## Mengapa unit test tidak bergantung pada timing

Fake Principal memakai channel untuk mengatur kapan `Submit` mulai dan selesai.
`testing/synctest` menunggu goroutine mencapai barrier dan memakai virtual clock
untuk deadline. Test cancellation juga memastikan `ProcessBatch` tidak return
sebelum worker selesai. Uji batas in-flight menjalankan lebih dari satu batch
untuk mendeteksi semaphore yang salah scope. Integration test memeriksa locking
dan deduplikasi langsung di PostgreSQL.

## Hal yang akan diperbaiki jika ada waktu tambahan

- Timeout atau cancel tidak membuktikan request ditolak Principal. Retry lokal
  tidak menjamin exactly-once. Tambahkan `request_id` yang dipahami Principal,
  lease claim, dan reconciliation setelah crash atau callback hilang.
- `CallbackID` adalah ID event, bukan ID attempt. Tanpa `request_id` di callback,
  `FAILED` dari attempt lama tidak bisa dibedakan dari kegagalan attempt aktif
  ketika dokumen `PROCESSING`. Update dari worker lokal sudah dibatasi nomor
  attempt. Callback yang datang saat `PENDING` dicatat tanpa transisi.
- Tambahkan graceful shutdown proses, recovery otomatis saat lease habis, dan
  metrics (misalnya jumlah submit aktif dan umur dokumen `PROCESSING`).
  Saat ini batas tiga request berlaku per `Service`, bukan lintas replika.
- Pasang autentikasi Principal sebelum mengekspos callback ke jaringan yang
  tidak tepercaya.
