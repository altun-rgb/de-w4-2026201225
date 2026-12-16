# Qərar jurnalı — Həftə 4 (ID 2026201225)

Fərdi API: şəhər **Bakı**, **4 sensor** (`S41-1` … `S41-4`), xəta ehtimalı **20%** (`FAIL = 0.15 + 5/100`):
təxminən 6,7% `429` (həmişə `Retry-After: 2` ilə) və 13,3% `503` (`Retry-After` olmadan).
Bir gün = 96 sətir = `per_page=20` ilə **5 səhifə**.

---

## Qərar 1 — Retry sayı və gecikmə

**Seçim:** hər səhifə üçün ilk cəhddən sonra ən çox `MAX_RETRIES = 5` təkrar cəhd.
Gözləmə: `min(30, 0.5 · 2^cəhd) + random(0 … 0.5)` saniyə (0,5 → 1 → 2 → 4 → 8 s + jitter).
`429` cavabında `Retry-After` başlığına hörmət olunur (ən azı 2 s gözlənilir).
Yalnız müvəqqəti xətalar təkrarlanır: `429`, `503`, timeout və bağlantı xətası; digər `4xx` (məs. `404`) dərhal dayandırır.
Parametrlər kodu dəyişmədən mühit dəyişəni ilə verilir (`MAX_RETRIES=1 python src/extract.py …`).

**Niyə:** 20% xəta ilə bir səhifənin 6 cəhdin hamısında uğursuz olma ehtimalı 0,2⁶ ≈ 0,00006-dır, yəni praktik olaraq bütün günlər tamamlanır.
Retry olmadan bir gün (5 sorğu) yalnız 0,8⁵ ≈ 33% hallarda uğurlu olur — retry-siz ilk versiya bunu logda göstərdi.

**Rədd edilən alternativ:** jitter-siz sabit gözləmə (məs. hər dəfə 2 s).
**Səbəb:** eyni anda xəta alan çoxlu klient eyni anda qayıdır və serveri yenidən yükləyir (thundering herd); jitter onları vaxta görə səpələyir.
Sonsuz retry də rədd edildi: server tam çökəndə pipeline sonsuza qədər asılı qalardı; `GIVE_UP` ilə dayanıb Airflow-a xəta vermək daha düzgündür (Airflow task-ı `retries=2` ilə özü yenidən başladır).

---

## Qərar 2 — İdempotentlik üsulu

**Seçim:** eyni günü neçə dəfə işə salsaq da nəticə eyni qalır:
- **Bronze:** səhifələr əvvəlcə `bronze/<gün>.tmp/` qovluğuna yazılır, hamısı uğurlu olduqda köhnə `bronze/<gün>/` silinib yerinə köçürülür. Yarımçıq run köhnə datanı korlamır, yeni run köhnə fayllarla qarışmır.
- **Silver / Gold:** hər gün öz Parquet faylına yazılır və yenidən yazılır (overwrite).
- **DuckDB:** `gold` cədvəlində `PRIMARY KEY (sensor, day)` və `INSERT … ON CONFLICT (sensor, day) DO UPDATE` (upsert).

**Sübut:** `src/check_idempotency.sh` eyni günü iki dəfə işə salır, `COUNT(*)` dəyişmir (`screenshots/02_idempotency.png`).

**Rədd edilən alternativ:** sadə `INSERT`.
**Səbəb:** hər təkrar run (və ya Airflow retry/backfill) sətirləri ikiqat artırardı.
`DELETE WHERE day = … ; INSERT` də işləyir, amma iki ayrı əmrdir və arada xəta olsa gün boş qala bilər; upsert bir əmrdə və açara görə işləyir.

---

## Qərar 3 — Partisiyalama

**Seçim:** bütün qatlar **günə görə** bölünür: `data/bronze/<gün>/page_<n>.json`, `data/silver/<gün>.parquet`, `data/gold/<gün>.parquet`.
Bu, Airflow-un `{{ ds }}` dəyəri ilə üst-üstə düşür: hər run yalnız öz gününə toxunur, ona görə bir günü yenidən işə salmaq və ya backfill etmək digər günlərə təsir etmir.

**Rədd edilən alternativ:** bütün günlər üçün tək fayl.
**Səbəb:** bir günü yenidən emal etmək üçün bütün faylı yenidən yazmaq lazım olardı, paralel və ya yarımçıq run-lar bütün datanı korlaya bilərdi.
Sensora görə bölmə də rədd edildi: sorğular və pipeline günə görə işləyir, sensor isə cəmi 4-dür.

---

## Əlavə qərar — DuckDB və `max_active_runs=1`

**Seçim:** gold üçün DuckDB (server lazım deyil, tək fayl, `ON CONFLICT` dəstəkləyir). DAG-da `max_active_runs=1`.
**Səbəb:** DuckDB faylına eyni anda yalnız bir proses yaza bilər; backfill zamanı günlər paralel işləsə, load taskları bir-birini bloklayardı.
**Rədd edilən alternativ:** PostgreSQL — daha güclüdür, amma bu həcm üçün ayrıca server qurmaq lazımsız mürəkkəblikdir.
DAG-da `end_date = 2026-11-07` qoyuldu ki, DAG aktivləşdiriləndə tapşırıq dövründən kənar (bugünkü tarix üçün) run yaranmasın.
