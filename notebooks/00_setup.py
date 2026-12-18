# Databricks notebook source
print(spark.version)
spark.sql("SELECT current_catalog() AS catalog, current_schema() AS schema, current_user() AS user").show(truncate=False)
spark.sql("SHOW CATALOGS").show()

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gold")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.bronze.raw_files")

spark.sql("SHOW SCHEMAS IN workspace").show()
spark.sql("SHOW VOLUMES IN workspace.bronze").show()

# COMMAND ----------

files = dbutils.fs.ls("/Volumes/workspace/bronze/raw_files/olist/")
for f in files:
    print(f"{f.name:55} {f.size/1024/1024:8.2f} MB")
print("Total files:", len(files))

# COMMAND ----------

base = "/Volumes/workspace/bronze/raw_files/"
def walk(path, depth=0):
    for f in dbutils.fs.ls(path):
        print("  " * depth + f.name, "" if f.isDir() else f"({f.size/1024/1024:.2f} MB)")
        if f.isDir() and depth < 2:
            walk(f.path, depth + 1)
walk(base)

# COMMAND ----------

files = dbutils.fs.ls("/Volumes/workspace/bronze/raw_files/olist/")
for f in files:
    print(f"{f.name:55} {f.size/1024/1024:8.2f} MB")
print("Total files:", len(files))

# COMMAND ----------

dbutils.fs.mkdirs("/Volumes/workspace/bronze/raw_files/olist")
for f in dbutils.fs.ls("/Volumes/workspace/bronze/raw_files/"):
    print(f.name)

# COMMAND ----------

files = dbutils.fs.ls("/Volumes/workspace/bronze/raw_files/olist/")
for f in files:
    print(f"{f.name:55} {f.size/1024/1024:8.2f} MB")
print("Total files:", len(files))

# COMMAND ----------

def walk(path, depth=0):
    for f in dbutils.fs.ls(path):
        print("  " * depth + f.name)
        if f.isDir() and depth < 3:
            walk(f.path, depth + 1)
walk("/Volumes/workspace/bronze/raw_files/")

# COMMAND ----------

files = dbutils.fs.ls("/Volumes/workspace/bronze/raw_files/olist/")
for f in files:
    print(f"{f.name:55} {f.size/1024/1024:8.2f} MB")
print("Total files:", len(files))

# COMMAND ----------

