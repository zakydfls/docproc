# Jawaban database dan performance

## A. Risiko SELECT lalu UPDATE tanpa locking

Worker A dan B sama-sama `SELECT` dokumen 42 dan mendapat `PENDING`. Keduanya
menjalankan `UPDATE ... WHERE id = 42`, lalu `Submit(42)`. Row lock mengantrekan
`UPDATE` kedua, tetapi `WHERE id = 42` tetap match setelah A commit. Hasilnya:
dua `Submit` untuk satu dokumen dan `attempt_count` bisa naik dua kali.

- **Batch claim:** pilih kandidat dengan `FOR UPDATE SKIP LOCKED`. Set
  `PROCESSING` dan increment `attempt_count` sebelum commit. Worker lain
  melewati row yang sudah dikunci.
- **Claim satu ID:** `UPDATE ... WHERE id = $1 AND status = 'PENDING' AND
  attempt_count < max_attempts RETURNING id`. Di `READ COMMITTED`, PostgreSQL
  mengevaluasi ulang `WHERE` setelah A commit. B mendapat nol row dan tidak
  memanggil `Submit`.

Adapter PostgreSQL memakai `FOR UPDATE SKIP LOCKED`, termasuk untuk satu ID.
Adapter in-memory menjalankan cek status, update, dan increment dalam satu
critical section. Panggilan `Submit` baru dimulai setelah claim selesai dan
lock dilepas.

## B. Transaction, row-level lock, dan unique constraint

- **Transaction:** insert callback dan update dokumen commit atau rollback
  bersama. Jika update gagal, insert ikut rollback sehingga callback bisa
  dikirim ulang. Transaction `READ COMMITTED` saja tidak mencegah dua
  `SELECT` biasa mendapat status `PENDING` yang sama.
- **Row-level lock:** `FOR UPDATE SKIP LOCKED` mencegah dua worker mengklaim
  row yang sama. Lock dilepas saat transaction berakhir, jadi tidak
  mendeteksi callback yang dikirim ulang setelah commit. Row callback
  yang belum ada juga tidak bisa dikunci.
- **Unique constraint:** `UNIQUE (callback_id)` mencegah duplikat meski dua
  callback masuk paralel. Constraint tidak mengatur transisi status dan
  tidak membuat insert serta update atomik.

`INSERT ... ON CONFLICT (callback_id) DO NOTHING RETURNING id` menghasilkan
satu row untuk event baru dan nol row untuk duplikat. Update status hanya
dijalankan untuk event baru, dalam transaction yang sama. Event `FAILED`
hanya bisa mengubah `PROCESSING`. Event `SUCCESS` bisa mengubah `PROCESSING`
atau `FAILED`. Jadi dua event dengan ID berbeda pun tidak bisa membuat
`FAILED` menimpa `SUCCESS`.

## C. Recovery saat Principal menerima request tetapi database gagal

Claim dokumen 42 sudah commit (`PROCESSING`, attempt 1). Principal menerima
request, tetapi koneksi putus sebelum worker mendapat respons. Timeout tidak
berarti request ditolak. Setelah `Submit` sukses, worker tidak melakukan
write status lagi. Hasil akhir datang lewat callback. Jika database down
saat callback masuk, transaction gagal dan Principal bisa replay event.
Jika callback tidak datang atau write kegagalan submit gagal, dokumen bisa
tertinggal di `PROCESSING`.

1. **Idempotency key:** persist `request_id` per attempt bersama claim dan
   kirim ke Principal. Replay setelah timeout atau crash memakai ID yang sama.
   Attempt baru setelah kegagalan definitif memakai ID baru. Jika Principal
   menyertakan ID di callback, hasil attempt lama bisa dibedakan dari attempt
   aktif.
2. **Lease dan reconciliation:** persist `lease_until` atau `locked_at`. Ambil
   alih lease yang expired dengan conditional update dan lease version baru
   agar worker lama tidak bisa melakukan write. Cek status ke Principal lewat
   `request_id` atau tunggu callback dalam jendela yang ditentukan. Jika perlu
   replay, pakai key yang sama. Tanpa status dari Principal atau jaminan
   deduplikasi, tandai hasil sebagai `unknown` daripada retry otomatis.
3. **Transactional outbox:** insert outbox entry dan `request_id` dalam
   transaction yang sama dengan claim. Publisher bisa replay setelah crash,
   termasuk ketika Principal sudah menerima request tetapi entry belum
   ditandai selesai.

Outbox dengan retry memberi *at-least-once delivery*. Efeknya idempotent jika
Principal menegakkan key dalam scope dan masa retensi yang disepakati.
Transaction PostgreSQL sendiri tidak menjamin *exactly-once delivery*.

## D. Analisis EXPLAIN ANALYZE

Contoh: query dokumen `PENDING` per batch dengan `ORDER BY id LIMIT 50`.
Jalankan `EXPLAIN (ANALYZE, BUFFERS)` dengan data dan parameter yang
representatif.

- **Scan:** `Seq Scan` dengan banyak `Rows Removed by Filter` pada tabel
  besar bisa berarti filter tidak didukung index. `Seq Scan` tetap masuk
  akal jika tabel kecil atau query butuh sebagian besar row. Pada
  `Index Scan`, `Index Cond` membatasi kandidat dan `Filter` diterapkan
  setelahnya. Index `(batch_id, status, id)` mendukung filter equality
  pada dua kolom pertama dan urutan `id` untuk query ini.
- **Estimasi:** jika estimated `rows` = 5 tetapi `actual rows` = 5.000,
  planner bisa memilih nested loop yang mahal. Jalankan `ANALYZE` jika
  statistik usang. Jika estimasi masih meleset karena korelasi `batch_id`
  dan `status`, pertimbangkan extended statistics.
- **Loops:** `actual rows` dan actual time adalah rata-rata per loop.
  Inner scan 10.000 kali bisa mendominasi total. Jangan jumlahkan waktu
  parent dan child karena waktunya inklusif.
- **Buffers dan sort:** `shared hit` berarti block tersedia di shared
  buffers. `shared read` berarti block masuk dari luar shared buffers,
  mungkin dari cache OS. `temp read/written` menandakan temporary I/O.
  `Sort Method: external merge Disk: ...` menunjukkan sort spill. Coba
  index yang mendukung urutan atau query rewrite sebelum menaikkan
  `work_mem`.

Bandingkan plan dan buffer sebelum dan sesudah perubahan. `EXPLAIN` tanpa
`ANALYZE` tidak mengeksekusi query. `EXPLAIN ANALYZE` pada `UPDATE` atau
`DELETE` menjalankan write, mengambil lock, dan bisa memicu trigger serta
WAL. `ROLLBACK` membatalkan perubahan transaksional, bukan biaya eksekusi
atau efek eksternal. Uji write di staging.
