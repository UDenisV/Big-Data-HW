"""Local Spark and data cache shared by the four notebooks."""

import os
import shutil
import ssl
import sys
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen
from uuid import uuid4
from zipfile import ZipFile

import certifi
from pyspark.sql import SparkSession


ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
DOWNLOADS = DATA / "downloads"
EXTRACTED = DATA / "extracted"
OUTPUTS = ROOT / "outputs"
MOVIELENS = "https://files.grouplens.org/datasets/movielens"
AMAZON = "https://snap.stanford.edu/data/amazon/productGraph/categoryFiles"
CITI = "https://s3.amazonaws.com/tripdata"
NYC = "https://data.cityofnewyork.us/api/geospatial/d3c5-ddgc?method=export&format=GeoJSON"
NYC_DCP = (
    "https://services5.arcgis.com/GfwWNkhOj9bNBqoJ/arcgis/rest/services/"
    "NYC_Neighborhood_Tabulation_Areas_2010/FeatureServer/0/query"
    "?where=1%3D1&outFields=*&outSR=4326&f=geojson"
)


def spark_session(name, *, packages=None):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    runtime_hadoop = ROOT / ".runtime" / "hadoop"
    if (runtime_hadoop / "bin" / "winutils.exe").is_file():
        os.environ.setdefault("HADOOP_HOME", str(runtime_hadoop))
        os.environ["PATH"] = str(runtime_hadoop / "bin") + os.pathsep + os.environ["PATH"]

    builder = (
        SparkSession.builder.appName(name)
        .master(os.environ.get("BIGDATA_SPARK_MASTER", "local[4]"))
        .config("spark.driver.memory", os.environ.get("BIGDATA_SPARK_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", os.environ.get("BIGDATA_SPARK_PARTITIONS", "16"))
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    local_jars = sorted((ROOT / ".runtime" / "spark-kafka").glob("*.jar"))
    jars = os.environ.get("BIGDATA_SPARK_JARS") or ",".join(path.as_uri() for path in local_jars)
    if jars and packages:
        builder = builder.config("spark.jars", jars)
    elif packages:
        builder = builder.config("spark.jars.packages", packages).config(
            "spark.jars.repositories", "https://repo.maven.apache.org/maven2"
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def download(name, *urls):
    DOWNLOADS.mkdir(parents=True, exist_ok=True)
    path = DOWNLOADS / name
    if path.is_file() and path.stat().st_size:
        return path

    errors = []
    ssl_context = ssl.create_default_context(cafile=certifi.where())
    for url in urls:
        tmp = path.with_suffix(f".{uuid4().hex}.part")
        try:
            with urlopen(url, timeout=90, context=ssl_context) as response, tmp.open("wb") as out:
                shutil.copyfileobj(response, out)
            if not tmp.stat().st_size:
                raise ValueError("empty response")
            tmp.replace(path)
            return path
        except (OSError, URLError, ValueError) as exc:
            errors.append(f"{url}: {exc}")
            tmp.unlink(missing_ok=True)
    raise RuntimeError(f"Download {name} to {DOWNLOADS}.\n" + "\n".join(errors))


def extract_members(archive, destination, names):
    destination.mkdir(parents=True, exist_ok=True)
    with ZipFile(archive) as zipped:
        for name in names:
            matches = [
                item for item in zipped.namelist()
                if Path(item).name == name and "__MACOSX" not in item
            ]
            if len(matches) != 1:
                raise ValueError(f"Expected one {name} in {archive}, found {matches}")
            path = destination / name
            if path.is_file() and path.stat().st_size == zipped.getinfo(matches[0]).file_size:
                continue
            temp = path.with_suffix(f".{uuid4().hex}.part")
            try:
                with zipped.open(matches[0]) as source, temp.open("wb") as output:
                    shutil.copyfileobj(source, output)
                temp.replace(path)
            finally:
                temp.unlink(missing_ok=True)


def movielens(full=False):
    prefix = "ml-latest" if full else "ml-latest-small"
    archive = download("movie-full.zip" if full else "movie-small.zip", f"{MOVIELENS}/{prefix}.zip")
    destination = EXTRACTED / prefix
    extract_members(archive, destination, ("ratings.csv", "movies.csv", "README.txt"))
    return destination


def citibike():
    destination = EXTRACTED / "citibike" / "2026-04"
    archives = {
        "202604-citibike-tripdata.zip": tuple(
            f"202604-citibike-tripdata-part{part}.csv" for part in range(1, 5)
        ),
        "JC-202604-citibike-tripdata.zip": ("JC-202604-citibike-tripdata.csv",),
    }
    files = []
    for archive, names in archives.items():
        paths = [destination / name for name in names]
        if not all(path.is_file() and path.stat().st_size for path in paths):
            extract_members(download(archive, f"{CITI}/{archive}"), destination, names)
        files.extend(paths)
    return files
