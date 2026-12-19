#!/bin/sh
set -eu

python3 - <<'PY'
import openpyxl
import pandas
import pymysql
import psycopg2
import requests
import httpx

print("Python 数据处理依赖检查通过")
PY
