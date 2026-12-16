# Hesabat — Həftə 4: Etibarsız API-dən idempotent pipeline

**Tələbə ID:** 2026201225 · **Qrup:** M656a · **DAG:** `week4_2026201225`
**Fərdi API:** şəhər **Bakı**, **4 sensor** (`S41-1` … `S41-4`), xəta ehtimalı **20%**

## 1. API-nin kəşfi

- Bir günün datası 4 sensor × 24 saat = **96 sətirdir**; `per_page=20` ilə **5 səhifədir** (4 tam səhifə + 16 sətirlik son səhifə).
- Cavabda yalnız `city`, `page`, `items` var — `total` və ya `next` yoxdur, ona görə son səhifə `items` sayı `per_page`-dən az olanda tanınır.
- Görülən status kodları: **200**, **429** (həmişə `Retry-After: 2` başlığı ilə) və **503** (`Retry-After` olmadan).
- Ekran: `screenshots/01_api.png`.

## 2. Sorğu statistikası (`logs/pipeline.log`)

Rəqəmlər log faylından `python src/log_stats.py` ilə hesablanıb. Yalnız `GET` sətirləri sorğu kimi sayılır, ona görə təkrarlanan xəta iki dəfə sayılmır.

| Göstərici | Dəyər |
|---|---|
| Cəmi sorğu | **98** |
| Uğurlu (200) | 74 |
| `429 Too Many Requests` | **9** |
| `503 Service Unavailable` | **15** |
| Uğursuz sorğu cəmi | 24 (24,5%) |
| Təkrar cəhd (`RETRY` sətirləri) | **18** |
| Təkrarlanmamış xəta | 6 |
| `GIVE_UP` (bütün cəhdlər bitdi) | 0 |
| Uğurlu extract (`EXTRACT_DONE`) | 13 |
| Ən uzun gözləmə | **2,00 s** |

Ən uzun gözləmənin log sətri:

```
2026-12-17 01:15:51,100 WARNING extract RETRY date=2026-11-04 page=5 status=429 attempt=1/5 wait=2.00s
```

**Şərh:**
- Müşahidə olunan xəta payı (24,5%) API-nin nəzəri 20%-inə yaxındır; fərq kiçik seçmə (98 sorğu) və xətaların təsadüfi olması ilə izah olunur.
- **6 təkrarlanmamış xəta** retry əlavə olunmazdan əvvəlki ilk versiyaya aiddir: o versiya ilk xətada dayanırdı (bir gün yalnız ~33% hallarda tam alınırdı). Retry əlavə olunandan sonra bütün **18** təkrar cəhd uğurla bitdi, heç bir `GIVE_UP` olmadı.
- Ən uzun gözləmə 2,00 s-dir, çünki `429` cavabı `Retry-After: 2` göndərir və kod buna hörmət edir; `503` üçün eksponensial backoff birinci-ikinci cəhddə 0,5–1,5 s civarında qaldı.

## 3. Gold nəticələri

`gold` cədvəlində 2026-11-01 … 2026-11-07 üçün hər gün 4 sətir, cəmi **28 sətir** var (hər sensor və gün üçün bir sətir).

PM2.5 həddini (35 µg/m³) ən çox aşan sensor və gün:

| Sensor | Gün | Orta temperatur, °C | Maks. PM2.5 | PM2.5 > 35 saat |
|---|---|---|---|---|
| **S41-2** | **2026-11-02** | 13,02 | **48,2** | **10** |
| S41-4 | 2026-11-03 | 9,91 | 46,1 | 10 |
| S41-3 | 2026-11-05 | 11,5 | 46,1 | 9 |

İki sensor bərabərdir (10 saat); maksimum PM2.5-ə görə birinci **S41-2, 2026-11-02**-dir (48,2).

Sorğu:

```sql
SELECT * FROM gold ORDER BY hours_pm25_over_35 DESC, max_pm25 DESC LIMIT 3;
```

## 4. İdempotentlik və Airflow

- Eyni gün iki dəfə işə salındı, `COUNT(*)` dəyişmədi (`src/check_idempotency.sh`, `screenshots/02_idempotency.png`).
- DAG `week4_2026201225`: `extract_task → transform_task → load_task`, `retries=2`, tarix `{{ ds }}` ilə ötürülür.
- 2026-11-01 – 2026-11-07 dövrü backfill edildi, **7 run uğurludur** (`screenshots/03_graph.png`, `04_runs.png`, `05_task_log.png`).
- Qərarların əsaslandırılması: `DECISIONS.md`.

## 5. Maraqlı məsləhətlər — nə öyrəndim

- **`curl -i`**: başlıqlara baxanda gördüm ki, `Retry-After` yalnız `429`-da gəlir, `503`-də gəlmir — ona görə kod hər iki halı ayrıca idarə etməlidir.
- **`jq '.items[0]'`**: Python yazmadan cavabın quruluşunu gördüm və `total`/`next` sahəsinin olmadığını, son səhifəni sətir sayına görə tanımaq lazım olduğunu başa düşdüm.
- **`mock_api_w4.py`-ni oxumaq**: xəta ehtimalının `FAIL = 0.15 + (ID % 10)/100` düsturu ilə təyin olunduğunu və data ID və günə görə sabit olduğu üçün idempotentliyi yoxlamağın asan olduğunu gördüm.

**Maraqlı sual — jitter niyə lazımdır?** Minlərlə klient eyni anda xəta alıb hamısı "2 saniyə gözlə və təkrarla" desə, 2 saniyə sonra hamısı eyni anda qayıdır və server yenidən çökür (thundering herd). Jitter hər klientin gözləməsinə təsadüfi əlavə verir, sorğular vaxta görə səpələnir və server yükü bərabərləşir.

## 6. Necə təkrarlamaq olar

```bash
python mock_api_w4.py 2026201225          # 1-ci terminal
python src/pipeline.py 2026-11-03         # bir gün
bash src/check_idempotency.sh 2026-11-03  # idempotentlik sübutu
python src/log_stats.py                   # hesabat rəqəmləri
MAX_RETRIES=1 python src/extract.py 2026-11-03   # retry parametrini dəyişmək
```
