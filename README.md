# Методы обработки больших данных

Решения четырёх домашних работ в Jupyter Notebook. [Условия курса](https://github.com/SergUSProject/BigDataProc_HomeWorks/tree/1c098ebd31d106d98c7d703ce4c09b3f26d98fef/spark) · [Лекции](https://github.com/SergUSProject/BigDataProcSystems_lectures)

| Работа | Ноутбук | Результат |
| --- | --- | --- |
| ДЗ 1 · RDD | [Открыть](hw01-rdd/solution.ipynb) | Расстояния, средние рейтинги Amazon Electronics, сходство фильмов |
| ДЗ 2 · DataFrame | [Открыть](hw02-dataframe/solution.ipynb) | Статистика Citi Bike, картограмма и две временные тепловые карты |
| ДЗ 3 · Streaming | [Открыть](hw03-streaming/solution.ipynb) | Подсчёт сообщений в окнах 1 и 10 минут, рейтинги слов по всем каналам и отдельно по каждому каналу |
| ДЗ 4 · MLlib | [Открыть](hw04-mllib/solution.ipynb) | Три жанровых варианта, две модели соседей и ALS на двух наборах MovieLens |

## Решение ДЗ 1 · Spark RDD

Все три задачи выполнены через Spark RDD. [Ноутбук ДЗ 1](hw01-rdd/solution.ipynb) · [Условие ДЗ 1](https://github.com/SergUSProject/BigDataProc_HomeWorks/blob/1c098ebd31d106d98c7d703ce4c09b3f26d98fef/spark/docs/BigData_HW1.md)

### 1. Расстояния между заведениями

- Использован [файл заведений `places.csv`](data/provided/places.csv) из репозитория задания. Координаты читаются модулем `csv`.
- Функция `haversine` из одноимённой библиотеки рассчитывает расстояния в километрах от точки `(55.751244, 37.618423)` до 769 заведений и между 295 296 уникальными парами заведений.
- В ноутбуке показаны первые 10 записей, 10 ближайших и 10 наиболее удалённых для обоих расчётов.

### 2. Средние рейтинги Amazon Electronics

- Архив отзывов `reviews_Electronics_5.json.gz` сохранён как `data/downloads/electronics-reviews.json.gz`. [Архив отзывов на Stanford SNAP](https://snap.stanford.edu/data/amazon/productGraph/categoryFiles/reviews_Electronics_5.json.gz)
- Архив метаданных `meta_Electronics.json.gz` сохранён как `data/downloads/electronics-meta.json.gz`. [Архив метаданных на Stanford SNAP](https://snap.stanford.edu/data/amazon/productGraph/categoryFiles/meta_Electronics.json.gz)
- Средний рейтинг рассчитан по идентификатору товара ASIN. Названия присоединены из метаданных. Словари читаются через `eval`, как указано в условии. Перед вызовом проверяется, что строка содержит словарь из литералов. Показаны первые 10 записей со средним рейтингом и 10 товаров с наименьшим средним рейтингом из выборки ниже 3. Все 2 625 товаров из этой выборки сохранены в формате JSON Lines в `outputs/hw01/amazon-below-3-*`. Файлы `part-*` внутри папки — части одной выгрузки Spark.
- По умолчанию ноутбук использует полные архивы из условия. Для пробного запуска `BIGDATA_AMAZON_SAMPLE=1` переключает его на `data/provided/sample_100.json` и `data/provided/sample_100_meta.json`. [Описание набора данных](https://cseweb.ucsd.edu/~jmcauley/datasets/amazon/links.html)
- Публикация, указанная в условии использования данных — R. He, J. McAuley, *Ups and Downs: Modeling the Visual Evolution of Fashion Trends with One-Class Collaborative Filtering*, WWW 2016. [Статья](https://cseweb.ucsd.edu/~jmcauley/pdfs/www16a.pdf)

### 3. Сходство фильмов MovieLens

- Использован MovieLens Small. Архив `ml-latest-small.zip` сохранён как `data/downloads/movie-small.zip`. После распаковки в `data/extracted/ml-latest-small/` ноутбук читает `ratings.csv` для расчёта сходства и `movies.csv` для названий. [Архив MovieLens Small](https://files.grouplens.org/datasets/movielens/ml-latest-small.zip)
- Оценки каждого фильма нормированы по длине вектора. Косинусное сходство вычислено для 13 157 672 пар фильмов с общими зрителями.
- Для фильма `589` («Терминатор 2») сформирован RDD с названиями и сходством со всеми остальными фильмами. При отсутствии общих зрителей сходство равно нулю. В топ-10 первым оказался «Парк юрского периода» со сходством около 0,720.

## Решение ДЗ 2 · Spark DataFrame

Расчёты выполнены через Spark DataFrame. В оригинальном условии указан архив за февраль 2019 года. Для решения использованы пять выданных CSV за апрель 2026 года с 3 942 643 поездками. Выданные файлы лежат в `data/extracted/citibike/2026-04/`. Если файлов не хватает, ноутбук распаковывает соответствующий ZIP-архив и при необходимости скачивает его. [Ноутбук ДЗ 2](hw02-dataframe/solution.ipynb) · [Условие ДЗ 2](https://github.com/SergUSProject/BigDataProc_HomeWorks/blob/1c098ebd31d106d98c7d703ce4c09b3f26d98fef/spark/docs/BigData_HW2.md)

- `202604-citibike-tripdata-part1.csv` – `202604-citibike-tripdata-part4.csv` содержат 3 860 371 поездку NYC. [Архив NYC](https://s3.amazonaws.com/tripdata/202604-citibike-tripdata.zip)
- `JC-202604-citibike-tripdata.csv` содержит 82 272 поездки Jersey City и Hoboken. [Архив Jersey City и Hoboken](https://s3.amazonaws.com/tripdata/JC-202604-citibike-tripdata.zip)

### 1. Поездки по станциям и кварталам

- Начала и завершения поездок подсчитаны отдельно по ID станции. События без ID пропущены. Для станции выбирается наиболее частое сочетание названия и координат, приоритет отдан корректным координатам.
- Станции сопоставлены с полигонами кварталов с помощью Shapely. В сохранённом расчёте используется слой NYC NTA 2010 из 195 полигонов в `data/downloads/nyc.geojson`. При отсутствии локального файла ноутбук пробует ссылку из условия, затем официальный слой NTA 2010. События вне кварталов NYC входят в строку `OUTSIDE` в CSV. Картограмма показывает кварталы NYC. [Слой кварталов NYC](https://services5.arcgis.com/GfwWNkhOj9bNBqoJ/arcgis/rest/services/NYC_Neighborhood_Tabulation_Areas_2010/FeatureServer/0)
- В `outputs/hw02/` записаны четыре таблицы, отсортированные по убыванию числа начал или завершений. `stations_by_starts/` и `stations_by_ends/` содержат результаты по станциям, `zones_by_starts/` и `zones_by_ends/` — по кварталам. В `choropleth.html` можно переключаться между слоями начал и завершений. Подложка OpenStreetMap используется на всех трёх картах и открывается без API-ключа.

### 2. Расстояния между станциями

- Формула гаверсинуса применяется к координатам начала и завершения поездки средствами Spark. В расчёт вошли 3 850 634 поездки, для которых известны два разных ID станций и обе пары координат корректны.
- В `outputs/hw02/distance_stats/` сохранены максимум (27 103,76 м), среднее (2 045,47 м), выборочное стандартное отклонение (1 685,39 м) и медиана (1 538,00 м).

### 3. Средние по дням и времени суток

- Начала и завершения агрегированы по местному времени соответствующего события (`America/New_York`). Средние учитывают все 30 дней апреля, в том числе дни без поездок на станции. Для разреза по дням недели используются пять сред и четыре воскресенья. Завершения в мае входят в общие подсчёты по файлам, а средние рассчитаны по событиям апреля.
- В `outputs/hw02/daily/` лежат средние за день по каждой станции, в `time_of_day/` — по четырём шестичасовым интервалам, в `wed_sun/` — по тем же интервалам отдельно для сред и воскресений.
- `heat_avg_starts.html` и `heat_avg_ends.html` показывают средние начала и завершения на двух временных тепловых картах.

## Решение ДЗ 3 · Kafka и Spark Structured Streaming

Spark Structured Streaming читает сообщения из Kafka. По умолчанию ноутбук отправляет в брокер 90 синтетических сообщений двух учебных каналов с метками времени за 30 минут. Сохранённые выводы получены в этом режиме. Для живого потока предусмотрено подключение к восьми каналам из условия через Telethon. Живой запуск пока ждёт проверки с авторизованной сессией Telegram. Порядок запуска описан в разделе «Kafka и Telegram». [Ноутбук ДЗ 3](hw03-streaming/solution.ipynb) · [Условие ДЗ 3](https://github.com/SergUSProject/BigDataProc_HomeWorks/blob/1c098ebd31d106d98c7d703ce4c09b3f26d98fef/spark/docs/BigData_HW3.md)

### 1. Сообщения по пользователям

- Spark разбивает поток на 30-секундные интервалы. Каждые 30 секунд времени событий он суммирует сообщения каждого пользователя за последние 1 и 10 минут.
- Результаты сортируются по убыванию количества сообщений и сохраняются в `users-60s-<t>.csv` и `users-600s-<t>.csv`. Демонстрационный поток даёт по 60 файлов на каждое окно. В выводе ноутбука показан последний отчёт для каждого окна. Для сообщений без `username` живой режим использует ID отправителя или канала.

### 2. Накопительный подсчёт собственных имён

- По правилу из условия кандидатами считаются слова из русских букв, начинающиеся с заглавной буквы, включая первые слова предложений. Слова приводятся к нижнему регистру, затем у них удаляются конечные гласные и «й». Например, «Москва» сохраняется как `москв`.
- Каждую минуту сохраняется накопительный отчёт `words-<t>.csv`, отсортированный по убыванию частоты. По завершении выводится топ-10. В демонстрационном запуске получается 30 минутных отчётов.

### 3. Подсчёт собственных имён по каналам

- Пункт оставлен в условии как `TODO`. В ноутбуке он реализован как отдельный накопительный рейтинг имён в каждом канале. Отчёт `channels-<t>.csv` создаётся каждую минуту.

Все CSV сохраняются в `outputs/hw03/<id запуска>/`. В именах файлов `<t>` — время отчёта в секундах Unix.

## Решение ДЗ 4 · Spark MLlib

Сначала обрабатывается MovieLens Small, затем полный MovieLens. Условие назначает варианты по фамилии. Ноутбук выполняет все три варианта анализа жанров и оба варианта коллаборативной фильтрации. Архивы лежат в `data/downloads/movie-small.zip` и `data/downloads/movie-full.zip`. Из них в `data/extracted/ml-latest-small/` и `data/extracted/ml-latest/` распаковываются `ratings.csv` с оценками и `movies.csv` с названиями и жанрами. [Ноутбук ДЗ 4](hw04-mllib/solution.ipynb) · [Условие ДЗ 4](https://github.com/SergUSProject/BigDataProc_HomeWorks/blob/1c098ebd31d106d98c7d703ce4c09b3f26d98fef/spark/docs/BigData_HW4.md) · [Данные MovieLens от GroupLens](https://grouplens.org/datasets/movielens/)

### 1. Анализ жанров

- Фильм учитывается в каждом из своих жанров. Для каждого жанра посчитано количество фильмов, а для каждого фильма — число оценок и средний рейтинг.
- Для каждого из девяти жанров построено по четыре топ-10. Таблицы `most_ratings/` и `fewest_ratings_over_10/` ранжируют фильмы по числу оценок, `highest_mean_over_10/` и `lowest_mean_over_10/` — по среднему рейтингу. В трёх таблицах с суффиксом `_over_10` учитываются фильмы с более чем 10 оценками.

### 2. Коллаборативная фильтрация

- Оценки детерминированно разделены по хешу пары «пользователь–фильм» примерно в отношении 80/20. Базовая модель предсказывает среднюю оценку обучающей части.
- В обеих моделях соседей вычисляется косинусное сходство центрированных оценок. Для сравнения берутся до 64 активных профилей и до 48 наиболее часто встречающихся признаков. В модели по пользователям это популярные фильмы, в модели по фильмам — активные пользователи. Прогноз строится по оценкам не более 20 соседей.
- При отсутствии прогноза подставляется средняя оценка обучающей части. В `metrics/` для каждой модели указаны RMSE на всём тесте, доля оценок с собственным прогнозом и RMSE на этих оценках.

### 3. Матричная факторизация ALS

- Проверена вся сетка из условия на четырёх фолдах обучающей части. Для `rank` взяты значения `5, 10, 15`, для `regParam` — `0.001, 0.01, 0.1, 1, 10`. Это 60 обучений на набор при первом полном расчёте. При выборе модели RMSE каждого фолда считается только на оценках с прогнозом, а доля таких оценок сохраняется отдельно. В `als_cv/` сохранены результаты по фолдам, а `cv-*.json` позволяет продолжить подбор. Лучшие параметры на малом наборе — `rank=5`, `regParam=0.1`, на полном — `rank=10`, `regParam=0.1`.
- Модель с выбранными параметрами переобучена на всей обучающей части. Тестовый RMSE для ALS рассчитан с той же подстановкой среднего, что и для моделей соседей. Для одного пользователя из каждого набора показаны топ-10 рекомендаций ALS и обеих моделей соседей среди фильмов, которых нет в его обучающей истории. Списки сравниваются по числу общих фильмов.

| Модель | RMSE на MovieLens Small | RMSE на полном MovieLens |
| --- | ---: | ---: |
| Среднее по обучению | 1,036 | 1,064 |
| По пользователям | 0,966 | 0,986 |
| По фильмам | 0,959 | 0,960 |
| ALS | 0,897 | 0,810 |

Таблицы сохраняются отдельно в `outputs/hw04/small/` и `outputs/hw04/full/`. Параметр `BIGDATA_ML_DATASETS=small` запускает только малый набор, `BIGDATA_ML_DATASETS=full` — только полный. По умолчанию обрабатываются оба.

## Окружение и запуск

Нужны Python 3.11 и Java 8u371+, 11 или 17. Для Windows PowerShell из корня репозитория:

~~~powershell
py -3.11 -m venv .venv-spark
.\.venv-spark\Scripts\python -m pip install -r requirements.txt
.\.venv-spark\Scripts\jupyter-lab.exe
~~~

Если используете `uv`, первые две команды можно заменить на `uv venv --python 3.11 .venv-spark` и `uv pip install --python .venv-spark/Scripts/python.exe -r requirements.txt`. На Linux или macOS используйте `python3.11 -m venv .venv-spark`, затем `.venv-spark/bin/python -m pip install -r requirements.txt` и `.venv-spark/bin/jupyter-lab`. Откройте нужный ноутбук и выполните **Run All Cells**. Для пакетной проверки можно выполнить `jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=-1 путь/solution.ipynb` из активированного окружения.

Для записи результатов и checkpoint Spark на Windows нужны `winutils.exe` и `hadoop.dll`. Проект использует уже заданный `HADOOP_HOME` или находит библиотеки в `.runtime/hadoop/bin`. Для локальной установки:

~~~powershell
New-Item -ItemType Directory -Force .runtime/hadoop/bin | Out-Null
$source = 'https://raw.githubusercontent.com/cdarlint/winutils/7386986d5d8a079b5cd4464f4599766dd27e7d13/hadoop-3.3.5/bin'
foreach ($file in 'winutils.exe', 'hadoop.dll') {
    curl.exe -fSL "$source/$file" -o ".runtime/hadoop/bin/$file"
    if ($LASTEXITCODE -ne 0) { throw "Не удалось загрузить $file" }
}
~~~

## Данные и результаты

- Ноутбуки загружают внешние источники в `data/downloads/`.
- Для Spark можно задать `BIGDATA_SPARK_MASTER`, `BIGDATA_SPARK_MEMORY` и `BIGDATA_SPARK_PARTITIONS`.
- Полные входные архивы, выходные таблицы, окружение и сессия Telegram хранятся локально. Для MovieLens действуют [условия GroupLens](https://grouplens.org/datasets/movielens/).

## Kafka и Telegram

Для ДЗ 3 нужен Kafka. Подойдёт локальный брокер на `127.0.0.1:9092`, либо адрес из `BIGDATA_KAFKA`. На Windows распакуйте [Apache Kafka 3.7.2](https://archive.apache.org/dist/kafka/3.7.2/kafka_2.13-3.7.2.tgz) в `.runtime/kafka_2.13-3.7.2` и запустите `.\.venv-spark\Scripts\python hw03-streaming/start_kafka.py` в отдельном PowerShell. С Docker можно запустить `docker run --rm -p 127.0.0.1:9092:9092 apache/kafka:3.7.2`. Spark загружает Kafka-коннектор из Maven при первом запуске, либо использует локальные JAR из `.runtime/spark-kafka/`.

После запуска Kafka выполните все ячейки ноутбука для демонстрационного прогона. Для подключения к Telegram задайте `BIGDATA_TELEGRAM_LIVE=1`, `TELEGRAM_API_ID` и `TELEGRAM_API_HASH` до запуска Jupyter и пройдите авторизацию Telethon в ноутбуке. Для незнакомых аккаунту каналов можно дополнительно задать `TELEGRAM_CHANNELS_JSON` с соответствием числовых ID публичным именам. Живой режим по умолчанию наблюдает поток 30 минут. [Создание приложения Telegram](https://core.telegram.org/api/obtaining_api_id)
