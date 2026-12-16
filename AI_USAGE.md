# Süni intellektdən istifadə

**Alət:** Claude (Anthropic).

## Harada və necə istifadə etdim

- **Planlama:** tapşırığı addımlara bölmək, commit ardıcıllığı.
- **Kod:** `src/extract.py` (səhifələmə, retry, backoff + jitter, `Retry-After`), `src/transform.py`, `src/load.py`, `src/pipeline.py`, `src/check_idempotency.sh`, `src/log_stats.py` və `dags/week4_2026201225.py` Claude-un köməyi ilə yazılıb.
- **Quraşdırma:** Airflow 3.4.1-in ayrı venv-də qurulması və backfill əmri.
- **Sənədlər:** `DECISIONS.md` və `REPORT.md` üçün qaralama.

## Özüm nə etdim

- `mock_api_w4.py`-ni öz ID-mlə (2026201225) işə saldım, API-ni `curl` və `jq` ilə araşdırdım.
- Bütün kodu öz kompüterimdə işə saldım, nəticələri yoxladım, ekran görüntülərini çəkdim.
- Hesabatdakı bütün rəqəmlər mənim `logs/pipeline.log` faylımdan və DuckDB cədvəlimdəndir.
- Kodun hər hissəsini oxudum və müdafiədə izah edə bilirəm: retry məntiqi, jitter-in mənası, upsert ilə idempotentlik, `ds` və backfill.
