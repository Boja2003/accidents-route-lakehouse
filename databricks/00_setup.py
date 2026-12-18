# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.baac;
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.baac.brut;
# MAGIC

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/baac/brut/2023/"))
