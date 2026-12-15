# db-project

Учебная time-series БД, вдохновлённая внутренним устройством Prometheus TSDB.
Проект курса ПИРСБД, ИТМО. 5 лабораторных = единый проект.

Спецификация: [docs/specs.md](docs/specs.md), форматы и юзкейсы: [docs/structure-and-usecases.md](docs/structure-and-usecases.md).

## Требования

- JDK 21+ (Gradle сам подтянет toolchain, если стоит `foojay`)
- Gradle wrapper уже в репо — отдельный Gradle ставить не нужно

## Сборка

```bash
./gradlew build
```

Первый запуск скачает Gradle 9.6 и зависимости — займёт несколько минут.

## Компиляция без тестов

```bash
./gradlew compileKotlin
```

## CI

Каждый push в `master` и каждый PR прогоняет `./gradlew build` и демо-сценарий
на JDK 21 — см. [.github/workflows/build.yml](.github/workflows/build.yml).
Отчёт по упавшим тестам выкладывается артефактом прогона.

## Тесты

```bash
./gradlew test
```

117 тестов шести уровней: round-trip кодировщиков, Head, k-way merge на фейковых
источниках, end-to-end, мусор и порча файлов, конкурентность.

## Демо

```bash
./gradlew run
```

Сценарий пишет серии, читает с фильтром по лейблам, удаляет диапазон, флашит Head
в блок на диске, дописывает в уже сброшенную серию, перезапускает БД и показывает
out-of-order вставку с перезаписью дубликата.

В выводе каждая серия помечена источником: `[HEAD]`, `[BLOCK]` или `[HEAD+BLOCK]`.
Последняя пометка это и есть доказательство, что запрос действительно сливает
память и диск, а не просто держит всё в памяти.

Посмотреть блок руками:

```bash
cat demo-data/*/meta.json          # метаданные блока
xxd -l 16 demo-data/*/index        # magic 0xBAAAD700
ls -R demo-data/                   # блоки на месте, .tmp не осталось
```

## Лаба 4: standalone и etcd HA PoC

`TSDB_HA_ENABLED=false` (по умолчанию) — независимая локальная БД: чтение,
запись, delete и flush без репликации, daemon, etcd или leadership grant.
Старый `TSDB_ROLE` не включает репликацию.

```bash
docker compose -p tsdb-standalone-poc up --build -d
curl -fsS -X PUT localhost:8080/cpu -H 'Content-Type: application/json' -d '{"at":10,"value":1.0}'
curl -fsS -X POST localhost:8080/cpu/query -H 'Content-Type: application/json' -d '{"from":0,"to":30}'
docker compose -p tsdb-standalone-poc down
```

### HA: запуск с новыми томами

Топология: две БД с отдельными Kotlin daemon и три etcd 3.5.17.
Только A инициализирует отсутствующий кластер. Daemon не имеет доступа к файлам
БД или Docker socket; только он обращается к etcd. Используйте отдельное новое
имя Compose-проекта, не тома от standalone/старой репликации.

До первой попытки bootstrap БД fsync-сохраняет identity тома в `wal/node-id`.
Постоянный initialization record в etcd связывает pending root с этим identity
и node A. Если первая установка root не завершилась, только тот же том может
восстановить pending bootstrap после рестарта; другой пустой том — не может.
Первый READY атомарно закрывает этот recovery-путь навсегда. Writable tenure
не восстанавливается: узел с уже установленной history проходит новую promotion.

```bash
export HA_A_TOKEN="$(openssl rand -hex 32)"
export HA_B_TOKEN="$(openssl rand -hex 32)"
docker compose -p tsdb-ha-poc -f compose.ha.yaml config -q
docker compose -p tsdb-ha-poc -f compose.ha.yaml up --build -d
python3 scripts/ha-poc-smoke.py --project tsdb-ha-poc
```

Сохраните pair secrets в защищённом окружении перед перезапуском. Не публикуйте
вывод `docker compose config` без `-q`: он содержит секреты. HTTP: 8080/8081;
etcd test ports 23790–23792 привязаны к loopback. `TSDB_A_HTTP_PORT`,
`TSDB_B_HTTP_PORT`, `ETCD_1_TEST_PORT`… позволяют избежать конфликтов портов.
Это доверенная локальная демонстрационная сеть, не безопасное развёртывание:
etcd/gRPC без TLS/auth, обычный data API открыт; не выставляйте её в интернет.

### Discovery, роли и control API

`GET /replication/status` показывает роль, boot ID, history, durable/applied
position, token, grant и причину остановки без pair secret. Найдите leased
`/tsdb/<cluster-id>/leader` через etcdctl: только `phase=READY` вместе с живым
PRIMARY grant означает текущего писателя. Smoke script делает это автоматически.
Клиент сам отправляет запись на этот HTTP адрес; write proxy отсутствует.
После смены tenure timeline ID меняется, после обычного heartbeat/flush — нет.

`/internal/ha/status` и POST `freeze`, `promote`, `renew`, `follow`, `fence`,
`diverge` требуют `X-TSDB-HA-Token` соответствующей пары. Команды привязаны
к boot ID и sequence; точный повтор не продлевает grant. Неверный secret → 401,
устаревшая/конфликтующая команда → 409.

HA стартует FENCED. PRIMARY пишет только с локальным grant; здоровый подключённый
FOLLOWER читает потенциально устаревшие данные и отвергает изменения с 405.
Отключённый follower, FENCED и DIVERGED возвращают 503 на data API; status доступен.
Потеря HA никогда не превращает узел в writable standalone.
После потери транспорта совместимый follower переподключается с backoff
3/6/12/15 секунд, включая восстановленный непустой WAL.

### Гарантии и границы

WAL внутри БД задаёт порядок и локальную durability; запись fsync до применения,
при рестарте WAL воспроизводится и строит block views заново. Managed v2 хранит
cluster/timeline identity каждого batch и атомарный fsynced `wal/history.json`.
Receipt ACK не является durable replica ACK. Репликация асинхронна:
при failover подтверждённые только старым primary записи могут быть потеряны.
Несовместимый старый suffix не обрезается: узел навсегда становится DIVERGED.

etcd lease 30 s, reconcile 5 s, RPC timeout 2 s, safety margin 5 s,
DB grant не более 10 s. Умерший daemon не позволяет обычно работающей БД
писать бесконечно. Это cooperative self-fencing, **не production watchdog**:
произвольные паузы процесса, неограниченные задержки доставки и in-flight
записи вне гарантии; уже записанный abandoned suffix не отменяется.
Ожидание control mutex/WAL/fsync расходует grant с момента приёма команды
БД; медленная установка timeline не начинает новый полный grant. Если
daemon не может подтвердить локальный fence/drain, он прекращает renew, но
не освобождает leader key раньше естественного истечения lease.
Потеря etcd quorum закрывает запись. Нет rewind/repair/reseed, multi-writer,
общего freshest-replica алгоритма или zero-data-loss обещания.
Два DB-контейнера демонстрируют единственного surviving replica-кандидата,
а не независимые физические failure domains.

### Проверки и восстановление

```bash
./gradlew test
ETCD_ENDPOINTS=http://127.0.0.1:23790,http://127.0.0.1:23791,http://127.0.0.1:23792 ./gradlew :ha-daemon:etcdIntegrationTest
python3 scripts/ha-poc-smoke.py --project tsdb-ha-poc
python3 scripts/ha-poc-faults.py --project tsdb-ha-poc
```

Fault script предназначен **только для выделенного PoC-проекта**, останавливает
его контейнеры и временно разрывает сети; финальный divergence-сценарий оставляет
один узел в DIVERGED. Логи содержат tokens/histories/boot IDs/grants, но не secrets.
Для остановки без удаления данных: `docker compose -p tsdb-ha-poc -f compose.ha.yaml down`.

Автоматического unquarantine API нет. Оператор должен явно остановить daemon/БД
повреждённой пары, проверить имя **только её** data volume через
`docker inspect <db-container>` и пересоздать этот конкретный том. Не удаляйте
здоровый primary или etcd volumes; никаких широких cleanup-команд не требуется.
Вернувшийся пустой узел сначала должен присоединиться к READY primary, а не
инициализировать новый кластер.

## Структура

```
src/main/kotlin/org/pirsbd/tsdb/
├── api/           — публичный контракт: TSDB, Appender, Querier, SeriesSource, модели
│   └── impl/      — DefaultTSDB, HeadAppender, DefaultQuerier, k-way merge
├── chunks/        — чанки (timestamp, value)
├── index/         — типы индекса блока
├── storage/       — блоки на диске: FileStorage, FileBlockWriter, DiskBlock
│   └── codec/     — форматы файлов: chunks, index, tombstones, meta.json
└── head/          — in-memory часть, отдаёт HeadSnapshot при флаше
```

Ключевая вещь в архитектуре: `SeriesSource` реализуют и `MemoryHead`, и `DiskBlock`,
поэтому запросу всё равно, откуда пришли данные. `DefaultQuerier` собирает подходящие
источники и сливает их ленивым k-way merge по лейблам, Head идёт первым и выигрывает
при равном таймстемпе.

Дизайн и обоснования: [docs/superpowers/specs/2026-10-14-lab2-local-tsdb-design.md](docs/superpowers/specs/2026-10-14-lab2-local-tsdb-design.md).

## Чего нет, сознательно

Компакция блоков, сжатие (XOR, дельты, LZ4), mmap, матчеры
кроме `=`. Обоснование в разделе 2 спеки.

HTTP сервер использует persistent WAL с fsync и recovery. Локальное storage demo
по умолчанию использует in-memory WAL и сохраняет Head при штатном закрытии.

## Статус по лабам

- [x] Лаба 1 — интерфейсы
- [x] Лаба 2 — реализация, локальная БД
- [ ] Лаба 3 — REST/gRPC сервер, Docker
- [ ] Лаба 4 — репликация
- [ ] Лаба 5 — шардирование
