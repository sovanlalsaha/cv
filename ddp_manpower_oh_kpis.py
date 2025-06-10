from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import *
from os.path import join
from google.cloud import bigquery
from pyspark.sql.functions import col, row_number, when, array_agg
from datetime import date
from google.cloud import storage
from pyspark.sql.functions import *
import yaml
import re


def transform_source_to_df(spark, composer_bucket, business_date, source, target_project_id):
  try:
    error = 'None'
    MNPWR_ACC = spark.read.format("bigquery").option("table", f"{source}.mdp_ad_slv_bqd_common.mile_manpower_data").load()
    AD_AI_BRANCH = spark.read.format('bigquery').option('table', f"{target_project_id}.mdp_ad_gld_bqd_common.ddp_ad_ai_final_dimension").load()
    AD_AI_MILE = spark.read.format('bigquery').option('table', f"{target_project_id}.mdp_ad_gld_bqd_common.ddp_ad_ai_mile_dimension").load()
    CM_PIN = spark.read.format('bigquery').option('table', f'{source}.mdp_ad_slv_bqd_location.dms_cm_pin').load().filter(col('actv_ind') == 'Y')


    wndw_cmpin = Window.partitionBy('pin_cd').orderBy(col('last_updt_date').desc())
    CM_PIN = CM_PIN.withColumn('pin_rank', row_number().over(wndw_cmpin))
    CM_PIN = CM_PIN.filter(CM_PIN.pin_rank==1)
    final_df = MNPWR_ACC.join(AD_AI_MILE, (MNPWR_ACC.code == AD_AI_MILE.delr_cd), 'left') \
                            .join(AD_AI_BRANCH.alias('AD_AI_BRANCH'), (AD_AI_MILE.parnt_grop == AD_AI_BRANCH.parnt_grop) & (AD_AI_MILE.loctn_cd == AD_AI_BRANCH.loctn_cd) & (AD_AI_MILE.prodct_divsn == AD_AI_BRANCH.prodct_divsn), 'left') \
                            .join(CM_PIN, (AD_AI_BRANCH.loctn_pin_cd == CM_PIN.pin_cd), 'left') \
                            .select(MNPWR_ACC.startdate,MNPWR_ACC.enddate,coalesce(AD_AI_BRANCH.zone_name,lit('N/A')).alias('zone_ofce'),coalesce(AD_AI_BRANCH.area_name,lit('N/A')).alias('area_ofce'),coalesce(AD_AI_BRANCH.delr_name,lit('N/A')).alias('delr_name'),coalesce(AD_AI_BRANCH.delr_cd,lit('N/A')).alias('delr_cd'),AD_AI_BRANCH.loctn_pin_cd.alias("pin_cd"),CM_PIN.stat_desc,CM_PIN.city_name,coalesce(AD_AI_BRANCH.rccm,lit('N/A')).alias('rccm_cd'),coalesce(AD_AI_BRANCH.rccm_name,lit('N/A')).alias('rccm_name'),coalesce(AD_AI_BRANCH.srv_engnr,lit('N/A')).alias('accm_cd'),coalesce(AD_AI_BRANCH.ccm_name,lit('N/A')).alias('accm_name'),AD_AI_BRANCH.sals_orgnztn,AD_AI_BRANCH.prodct_divsn,coalesce(AD_AI_BRANCH.parnt_grop,lit('N/A')).alias("parnt_grop"),coalesce(AD_AI_BRANCH.loctn_cd,lit('N/A')).alias("loctn_cd"),coalesce(AD_AI_BRANCH.loctn_name,lit("N/A")).alias('loctn_name'),MNPWR_ACC.manpowerid,when((col('identifier')=='Service')&(col('skill_id').isin(28,59,60,73)), MNPWR_ACC.manpowerid).alias('ser218')\
                                    ,(when((col('identifier')=='Service')&(col('skill_id') == 58), MNPWR_ACC.manpowerid)).alias('ser219')\
                                    ,(when((col('identifier')=='Service')&(col('skill_id') == 57), MNPWR_ACC.manpowerid)).alias('ser220')\
                                    ,(when((col('identifier')=='Service')&(col('skill_id').isin(8,72,77)), MNPWR_ACC.manpowerid)).alias('ser221')\
                                    ,(when((col('identifier')=='Service')&(col('skill_id') == 80), MNPWR_ACC.manpowerid)).alias('ser222')\
                                    ,(when((col('identifier')=='Service')&(col('skill_id').isin(56,7,79,74,75)), MNPWR_ACC.manpowerid)).alias('ser223')).withColumn("metrics_name",lit("Actual"))\
                                    .select(col("startdate"),col("enddate"),col("zone_ofce"),col("area_ofce"),col("delr_name"),col("delr_cd"),col("pin_cd"),col("stat_desc"),col("city_name"),col("rccm_cd"),col("rccm_name"),col("accm_cd"),col("accm_name"),col("sals_orgnztn"),col("prodct_divsn"),col("parnt_grop"),col("loctn_cd"),col("loctn_name"),col("ser218"),col("ser219"),col("ser220"),col("ser221"),col("ser222"),col("ser223"),col("metrics_name"))
                            # .agg( countDistinct(when((col('identifier')=='Service')&(col('skill_id').isin(28,59,60,73)), MNPWR_ACC.manpowerid)).alias('ser218')
                            # ,countDistinct(when((col('identifier')=='Service')&(col('skill_id') == 58), MNPWR_ACC.manpowerid)).alias('ser219')
                            # ,countDistinct(when((col('identifier')=='Service')&(col('skill_id') == 57), MNPWR_ACC.manpowerid)).alias('ser220')
                            # ,countDistinct(when((col('identifier')=='Service')&(col('skill_id').isin(8,72,77)), MNPWR_ACC.manpowerid)).alias('ser221')
                            # ,countDistinct(when((col('identifier')=='Service')&(col('skill_id') == 80), MNPWR_ACC.manpowerid)).alias('ser222')
                            # ,countDistinct(when((col('identifier')=='Service')&(col('skill_id').isin(56,7,79,74,75)), MNPWR_ACC.manpowerid)).alias('ser223')).withColumn("metrics_name",lit("Actual"))\
    final_df = final_df.distinct()
    print(" Done transforming source df ")
  except Exception as e:
    print(f"Error while transforming target table: {e}")
    final_df = 'None'
    string = f"""{e}"""
    error = " "
    for line in string.split('\n'):
        if re.search('Error|Exception|attribute', line):
            error += line + '   '
  return final_df, error