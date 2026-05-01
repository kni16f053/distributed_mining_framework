# scraper_mvp

## Eng

Minimal runnable bundle of the current Kafka-based scraping framework (producer + consumer + Redpanda),
with a clear folder structure:

- `producer/` — producer service
  - `init_modules/` — producer internal modules (`backup.py`, `result_store.py`)
- `consumer/` — consumer service
  - `functions/` — user-owned parse functions (e.g. `forvo.py`)
- `examples/` — input items
- `.runtime/` — generated outputs

### Run

From this folder:

```bash
docker compose up -d --build
```

To run multiple consumers in parallel (same `GROUP_ID`), make sure `REQ_PARTITIONS` is high enough (see `.env`),
then run:

```bash
docker compose up -d --build --scale consumer=4
```

### Outputs

- `.runtime/backup.json`: crash-safe snapshot of producer `read_pointer` + pending window + input file checksum
- `.runtime/results.json`: JSON map of `canonical_item_string -> consumer_json`
- `.runtime/done.json`: written when producer reaches the batch end and pending window is empty (`read_pointer == total_items` and no pending requests)

On successful completion, the stack removes its own containers automatically after `done.json` is written.

### Parser function

Configured via `.env`:

- `PARSER_PATH`
- `PARSER_NAME`

Contract for user parser function (`parse`):
- input: one JSON-like item from `INPUT_FILE` list (string/object/list/number/bool/null)
- output: JSON-like value (must be JSON-serializable)
- behavior: should always return a JSON-like result even on failures (prefer error object instead of raising)

### Input file

Configured via `.env`:

- `INPUT_FILE`

Requirements:
- must be a `.json` file
- top-level JSON must be a list of items

The producer always processes the whole input list from beginning to end.
Resume is driven only by backup state: beffer_size + sliding_window_size + `read_pointer` + sliding_pending_window.
If the input file checksum changed, the backup is discarded and the run starts from the beginning.

### Sliding window size

Configured via `.env`:

- `WINDOW_SIZE`

Precedence:
- if `backup.json` exists and its saved input file checksum matches the current `INPUT_FILE`, producer restores `read_pointer`, `pending_requests`, and saved `window_size` from backup and continues from there
- if `backup.json` exists but the checksum does not match, producer logs a warning, deletes the stale backup, and starts from the beginning
- if no `backup.json` exists, producer starts with settings from `.env` (or compose defaults)

## Ru

Минимальный доступный для запуска пакет текущей платформы очистки на основе Kafka (производитель + потребитель + Redpanda)
с четкой структурой папок:

- `producer/` — сервис производителя
  - `init_modules/` — внутренние модули производителя (`backup.py`, `result_store.py`)
- `consumer/` — сервис добытчика
  - `functions/` — пользовательские функции парсинга (напр. `forvo.py`)
- `examples/` — примеры ввода
- `.runtime/` — то, что выводится

### Запуск

Из этой папки:

```bash
docker compose up -d --build
```

Чтобы запустить несколько consumer'ов параллельно (один и тот же `GROUP_ID`), убедитесь, что значение `REQ_PARTITIONS` достаточно велико (см. файл `.env`),
тогда запускайте:

```bash
docker compose up -d --build --scale consumer=4
```

Вывод:

- `.runtime/backup.json`: защищенный от сбоев моментальный снапшот производителя `read_pointer` + pending окно + контрольная сумма входного файла
- `.runtime/results.json`: JSONL мапа `canonical_item_string -> consumer_json`
- `.runtime/done.json`: записывается, когда producer достигает конца пакета и окно ожидания пусто (`read_pointer == total_items` и нет ожидающих запросов)

При успешном завершении стек автоматически удаляет свои собственные контейнеры после записи `done.json`.

### Функция парсера

Настраивается через `.env`:

- `INPUT_FILE`

Требования:

- должен быть `.json` файл
- JSON верхнего уровня должен быть списком элементов

Producer всегда обрабатывает весь входной список от начала до конца.
Возобновление зависит только от состояния бэкапа: размер буфера + размер окна + `read_pointer` + скользящее ожидающее окно.
Если контрольная сумма входного файла изменилась, бэкап-чекпоинт удаляется и запуск начинается с самого начала.

### Размер скользящего окна

Настраивается через `.env`:

- `WINDOW_SIZE`

Приоритетность источника:
- если `backup.json` существует и контрольная сумма его сохраненного входного файла совпадает с текущим `INPUT_FILE`, производитель восстанавливает `read_pointer`, `pending_requests` и сохраненный `window_size` из резервной копии и продолжает с этого момента
- если файл `backup.json` существует, но контрольная сумма не совпадает, producer выдает предупреждение, удаляет устаревшую резервную копию и начинает с самого начала
- если файл `backup.json` не существует, producer начинает с настроек из `.env` (или compose defaults).