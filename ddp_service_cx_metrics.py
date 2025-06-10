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
    #load the data
    dms_cm_zo_mst = spark.read.format("bigquery").option("table",f"{source}.mdp_ad_slv_bqd_location.dms_cm_zo_mst").load()
    dms_cm_ao_mst = spark.read.format("bigquery").option("table",f"{source}.mdp_ad_slv_bqd_location.dms_cm_ao_mst").load()
    dms_cm_pin = spark.read.format("bigquery").option("table",f"{source}.mdp_ad_slv_bqd_location.dms_cm_pin").load()
    #dms_ad_ai_branch = spark.read.format("bigquery").option("table",f"{source}.mdp_ad_slv_bqd_common.dms_ad_ai_branch").load().filter((col('sals_orgnztn') == 'A001') & (col('prodct_divsn').isin('01','03','05','BL','IS','RN','TH','S4','S0','B1','IH','BS','ZS','BT','IX','BM','BE','PP','TA','04','ID','17','02','06','AC'))).distinct()
    ZAPO = spark.read.format("bigquery").option("table",f"{source}.mdp_ad_slv_bqd_material.erp_tbl_s4hana_zapo_matcategory").load().filter((col('vkorg') == 'A001') & (col('prod_seg_cd') != 'LMM'))
    service_cx_metrics = spark.read.format("bigquery").option("table",f"{target_project_id}.mdp_ad_gld_bqd_cx.stg_service_cx_metrics").load()
    CM_EMPLY = spark.read.format("bigquery").option("table", f"{source}.mdp_ad_slv_bqd_common.dms_cm_emply").load().filter(col('emply_stats') == 'Y')
    
    window_cm  = Window.partitionBy('emply_cd').orderBy(col('last_updt_date').desc())
    CM_EMPLY = CM_EMPLY.withColumn('emp_rnk',row_number().over(window_cm))
    CM_EMPLY = CM_EMPLY.filter(CM_EMPLY.emp_rnk==1)
    
    dms_ad_ai_branch = spark.read.format('bigquery').option('table', f"{target_project_id}.mdp_ad_gld_bqd_common.ddp_ad_ai_final_dimension").load()
    #windowSpec = Window.partitionBy("PARNT_GROP", "LOCTN_CD").orderBy(col("LAST_UPDT_DATE").desc())
    #dms_ad_ai_branch = dms_ad_ai_branch_df.withColumn("dealer_rnk", row_number().over(windowSpec)).filter(col("dealer_rnk") == 1)
            
    wndw_cmpin = Window.partitionBy('pin_cd').orderBy(col('last_updt_date').desc())
    dms_cm_pin = dms_cm_pin.withColumn('pin_rank', row_number().over(wndw_cmpin))
    dms_cm_pin = dms_cm_pin.filter(dms_cm_pin.pin_rank==1)
    
    ZAPO = ZAPO.select(col('vkorg'),col("matnr").alias("value"), col("ztrim_lvl").alias("modelgroup"), col("ztrim_level").alias("trim"), \
                    col("zfuel").alias("fuel"), col("zdrive").alias("drive"), col("zseating").alias("seat"), \
                    col("veh_type").alias("modelgroup2"), col("mvgr4").alias("modelfamily"), col("zseating").alias("seating"), \
                    col("matkl").alias("materialgroup"), col("colour").alias("colour"), col("zengine").alias("engine"), \
                    col("subgrp").alias("matsubgroup"), col("trans").alias("transmission"), col("charg").alias('colr_cd'), \
                    col("emission").alias("emission"), col("gearbox").alias("gearbox"), col("spart").alias("division"), \
                    when(col("prod_seg_cd")=="PROSPER","COMMERCIAL").otherwise(col("prod_seg_cd")).alias("productsegmentcode"), \
                    concat_ws("*",coalesce(col('ztrim_lvl'),lit("N/A")),coalesce(col('ztrim_level'),lit("N/A")),coalesce(col('zfuel'),lit("N/A")),coalesce(col('trans'),lit("N/A")),coalesce(col('zdrive'),lit("N/A"))).alias('oh_variant'))
        
    ser_110_df = service_cx_metrics.filter(col("kpi") == 110).select("kpi",lit("Top Box % - Mechanical").alias("metricname"),"recorded_date","zone_name","area_ofce","dealer_name","state_desc","city_desc","pin_cd","engine_type","vechile_type","model_grop","colr_cd","loctn_cd","varnt_cd","servc_type","ro_sourc","customer_type","parnt_grop","dealer_location","co_ccm","rccm","rate_experience","rec_count","service_advisor_name",'reg_cnt',col('oem_modl_cd')).groupBy(col("kpi"),col("metricname"),col("recorded_date"),col("zone_name"),col("area_ofce"),col("dealer_name"),col("state_desc"),col("city_desc"),col("pin_cd"),col("engine_type"),col("vechile_type"),col("model_grop"),col("colr_cd"),col("varnt_cd"),col("servc_type"),col("loctn_cd"),col("ro_sourc"),col("customer_type"),col("parnt_grop"),col("dealer_location"),col("service_advisor_name"),col("co_ccm"),col("rccm"),col('oem_modl_cd')).agg(sum(when(col("rate_experience").isin('Excellent ','Excellent'),col("rec_count")).otherwise(0)).alias("ser_nr"),sum(col("reg_cnt")).alias("ser_dnr")).select(col("kpi"),col("metricname"),col("recorded_date"),col("zone_name"),col("area_ofce"),col("dealer_name"),col("state_desc"),col("city_desc"),col("pin_cd"),col("engine_type"),col("vechile_type"),col("model_grop"),col("colr_cd"),col("varnt_cd"),col("servc_type"),col("loctn_cd"),col("ro_sourc"),col("customer_type"),col("parnt_grop"),col("dealer_location"),col("service_advisor_name"),col("co_ccm"),col("rccm"),col("ser_nr"),col("ser_dnr"),col('oem_modl_cd'))
        
    ser_111_df = service_cx_metrics.filter(col("kpi") == 111).select("kpi",lit("Top Box % - Body Shop").alias("metricname"),"recorded_date","zone_name","area_ofce","dealer_name","state_desc","city_desc","pin_cd","engine_type","vechile_type","model_grop","colr_cd","loctn_cd","varnt_cd","servc_type","ro_sourc","customer_type","parnt_grop","dealer_location","co_ccm","rccm","rate_experience","rec_count","service_advisor_name",'reg_cnt',col('oem_modl_cd')).groupBy(col("kpi"),col("metricname"),col("recorded_date"),col("zone_name"),col("area_ofce"),col("dealer_name"),col("state_desc"),col("city_desc"),col("pin_cd"),col("engine_type"),col("vechile_type"),col("model_grop"),col("colr_cd"),col("varnt_cd"),col("servc_type"),col("loctn_cd"),col("ro_sourc"),col("customer_type"),col("parnt_grop"),col("dealer_location"),col("service_advisor_name"),col("co_ccm"),col("rccm"),col('oem_modl_cd')).agg(sum(when(col("rate_experience").isin('Excellent ','Excellent'),col("rec_count")).otherwise(0)).alias("ser_nr"),sum(col("reg_cnt")).alias("ser_dnr")).select(col("kpi"),col("metricname"),col("recorded_date"),col("zone_name"),col("area_ofce"),col("dealer_name"),col("state_desc"),col("city_desc"),col("pin_cd"),col("engine_type"),col("vechile_type"),col("model_grop"),col("colr_cd"),col("varnt_cd"),col("servc_type"),col("loctn_cd"),col("ro_sourc"),col("customer_type"),col("parnt_grop"),col("dealer_location"),col("service_advisor_name"),col("co_ccm"),col("rccm"),col("ser_nr"),col("ser_dnr"),col('oem_modl_cd'))
        
    ser_112_df = service_cx_metrics.filter(col("kpi") == 112).select("kpi",lit("CC/1000 - Mechanical").alias("metricname"),"recorded_date","zone_name","area_ofce","dealer_name","state_desc","city_desc","pin_cd","engine_type","vechile_type","model_grop","colr_cd","loctn_cd","varnt_cd","servc_type","ro_sourc","customer_type","parnt_grop","dealer_location","co_ccm","rccm","rate_experience","rec_count","service_advisor_name",col('message'),'reg_cnt',col('oem_modl_cd')).groupBy(col("kpi"),col("metricname"),col("recorded_date"),col("zone_name"),col("area_ofce"),col("dealer_name"),col("state_desc"),col("city_desc"),col("pin_cd"),col("engine_type"),col("vechile_type"),col("model_grop"),col("colr_cd"),col("varnt_cd"),col("servc_type"),col("loctn_cd"),col("ro_sourc"),col("customer_type"),col("parnt_grop"),col("dealer_location"),col("service_advisor_name"),col("co_ccm"),col("rccm"),col('oem_modl_cd')).agg(sum(when(col('message')=="GeneratedSuccessfully",col("rec_count")).otherwise(0)).alias("ser_nr"),sum(col("reg_cnt")).alias("ser_dnr")).select(col("kpi"),col("metricname"),col("recorded_date"),col("zone_name"),col("area_ofce"),col("dealer_name"),col("state_desc"),col("city_desc"),col("pin_cd"),col("engine_type"),col("vechile_type"),col("model_grop"),col("colr_cd"),col("varnt_cd"),col("servc_type"),col("loctn_cd"),col("ro_sourc"),col("customer_type"),col("parnt_grop"),col("dealer_location"),col("service_advisor_name"),col("co_ccm"),col("rccm"),col("ser_nr"),col("ser_dnr"),col('oem_modl_cd'))
        
    ser_113_df = service_cx_metrics.filter((col("kpi") == 113)).select("kpi",lit("CC/1000 - Body Shop").alias("metricname"),"recorded_date","zone_name","area_ofce","dealer_name","state_desc","city_desc","pin_cd","engine_type","vechile_type","model_grop","colr_cd","loctn_cd","varnt_cd","servc_type","ro_sourc","customer_type","parnt_grop","dealer_location","co_ccm","rccm","rate_experience","rec_count","service_advisor_name",col('message'),'reg_cnt',col('oem_modl_cd')).groupBy(col("kpi"),col("metricname"),col("recorded_date"),col("zone_name"),col("area_ofce"),col("dealer_name"),col("state_desc"),col("city_desc"),col("pin_cd"),col("engine_type"),col("vechile_type"),col("model_grop"),col("colr_cd"),col("varnt_cd"),col("servc_type"),col("loctn_cd"),col("ro_sourc"),col("customer_type"),col("parnt_grop"),col("dealer_location"),col("service_advisor_name"),col("co_ccm"),col("rccm"),col('oem_modl_cd')).agg(sum(when(col('message')=="GeneratedSuccessfully",col("rec_count")).otherwise(0)).alias("ser_nr"),sum(col("reg_cnt")).alias("ser_dnr")).select(col("kpi"),col("metricname"),col("recorded_date"),col("zone_name"),col("area_ofce"),col("dealer_name"),col("state_desc"),col("city_desc"),col("pin_cd"),col("engine_type"),col("vechile_type"),col("model_grop"),col("colr_cd"),col("varnt_cd"),col("servc_type"),col("loctn_cd"),col("ro_sourc"),col("customer_type"),col("parnt_grop"),col("dealer_location"),col("service_advisor_name"),col("co_ccm"),col("rccm"),col("ser_nr"),col("ser_dnr"),col('oem_modl_cd'))
    
    final_df = ser_110_df.unionAll(ser_111_df).unionAll(ser_112_df).unionAll(ser_113_df).distinct()
    
    final_df = final_df.select(col("kpi"),col('metricname'),col("recorded_date"),col("ro_sourc"),col("customer_type").alias('custmr_type'),col("parnt_grop"),col("dealer_location"),col("service_advisor_name"),col("co_ccm"),col("rccm"),col('colr_cd'),col('oem_modl_cd').alias('modl_cd'),col('loctn_cd'),col('pin_cd'),col('ser_nr'),col('ser_dnr'),col('state_desc').alias("stat_cd"),col('city_desc').alias("city_cd"),col("vechile_type"))
    
                            
    final_df = final_df.alias('final').join(ZAPO.alias('zapo_cat'), (trim(col('final.modl_cd')) == trim(col('zapo_cat.value'))) & (col('final.colr_cd') == col('zapo_cat.colr_cd')), 'left')\
    .join(dms_ad_ai_branch.alias('ai_brnch'),(col('final.parnt_grop') == col('ai_brnch.parnt_grop')) & (col('final.loctn_cd') == col('ai_brnch.loctn_cd')) & (col('ai_brnch.prodct_divsn') == col('zapo_cat.division')), 'left')\
    .join(dms_cm_pin.alias('pin'), (col('ai_brnch.loctn_pin_cd') == col('pin.pin_cd')), 'left')\
        .withColumn('segment_classification', when(upper(col('zapo_cat.productsegmentcode')) == 'PERSONAL', 'PV')
                                            .when(upper(col('zapo_cat.productsegmentcode')).isin('PROSPER', 'COMMERCIAL'), 'CV').otherwise(col('zapo_cat.productsegmentcode')) )\
        .withColumn('engine_classification', when(upper(col('zapo_cat.fuel')) == 'ELECTR', 'EV').otherwise(lit('ICE')))\
        .select(final_df.kpi ,final_df.metricname,final_df.recorded_date  , final_df.ro_sourc, final_df.custmr_type ,coalesce(col("final.parnt_grop"),lit("N/A")).alias("parnt_grop") , coalesce(col("final.loctn_cd"),lit("N/A")).alias("loctn_cd") , coalesce(col("ai_brnch.loctn_name"),lit("N/A")).alias("loctn_name"),final_df.dealer_location ,final_df.vechile_type,final_df.service_advisor_name ,final_df.co_ccm , final_df.rccm,final_df.ser_nr ,final_df.ser_dnr,coalesce(col("ai_brnch.zone_name"),lit("N/A")).alias("zone_office"), coalesce(col("ai_brnch.area_name"),lit("N/A")).alias("area_office"), coalesce(col("ai_brnch.delr_cd"),lit("N/A")).alias("delr_cd"), \
        coalesce(col("ai_brnch.delr_name"),lit("N/A")).alias("delr_name"), coalesce(col("ai_brnch.delr_type"),lit("N/A")).alias("delr_type"),  coalesce(col("pin.stat_desc"),lit("N/A")).alias("stat_desc"),coalesce(col("pin.stat_cd"),lit("N/A")).alias("stat_cd"), coalesce(col("pin.city_name"),lit("N/A")).alias("city_name"),coalesce(col("pin.city_cd"),lit("N/A")).alias("city_cd"), \
        coalesce(col("pin.pin_cd"),lit("N/A")).alias("pin_cd"), coalesce(col("ai_brnch.rccm"),lit("N/A")).alias("rccm_cd"),coalesce(col("ai_brnch.srv_engnr"),lit("N/A")).alias("accm_cd"), coalesce(col("ai_brnch.rccm_name"),lit("N/A")).alias("rccm_name"),coalesce(col("ai_brnch.asm_name"),lit("N/A")).alias("accm_name"),'segment_classification', 'engine_classification', 'zapo_cat.*')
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