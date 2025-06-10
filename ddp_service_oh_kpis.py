from google.cloud import storage
from pyspark.sql.functions import *
from datetime import date
from pyspark.sql.window import Window
import re

def transform_source_to_df(spark, composer_bucket, business_date, source, target_project_id):
  try:
    error = 'None'    
    spark.conf.set("spark.sql.legacy.timeParserPolicy","LEGACY")    
    oprnl_metrcs = spark.read.format('bigquery').option('table', f"{target_project_id}.mdp_ad_gld_bqd_services.stg_service_operational_metrics").load()
    oem_mst = spark.read.format('bigquery').option('table', f"{source}.mdp_ad_slv_bqd_services.dms_sv_servc_type_oem_mst").load()
    cccf_src_map = spark.read.format("bigquery").option("table", f"{source}.mdp_ad_slv_bqd_common.dms_cccf_src_map").load()
    complain_metrcs = spark.read.format("bigquery").option("table", f"{target_project_id}.mdp_ad_gld_bqd_common.stg_complaints_metrics").load()
    #labour_revenue = spark.read.format('bigquery').option('table', f"{target_project_id}.mdp_ad_gld_bqd_services.stg_labour_revenue_metrics").load()
    #parts_revenue = spark.read.format('bigquery').option('table', f"{target_project_id}.mdp_ad_gld_bqd_services.stg_parts_revenue_metrics").load()
    #ro_aging = spark.read.format('bigquery').option('table', f"{target_project_id}.mdp_ad_gld_bqd_services.stg_ro_aging").load()
    #bdy_repr_mtrcs = spark.read.format('bigquery').option('table', f"{target_project_id}.mdp_ad_gld_bqd_services.stg_body_repair_labour_metrics").load()
    concern_df = spark.read.format("bigquery").option("table", f"{target_project_id}.mdp_ad_gld_bqd_services.stg_concern_metrics").load()
    
    oprnl_metrcs_ro  = oprnl_metrcs.select(oprnl_metrcs.ro_date, oprnl_metrcs.parnt_grop, oprnl_metrcs.loctn_cd, oprnl_metrcs.pin_cd, oprnl_metrcs.varnt_cd, oprnl_metrcs.modl_cd, oprnl_metrcs.segmnt_cd, oprnl_metrcs.colr_cd).distinct()
    oprnl_metrcs_cancl = oprnl_metrcs.select(oprnl_metrcs.ro_cancl_date, oprnl_metrcs.parnt_grop, oprnl_metrcs.loctn_cd, oprnl_metrcs.pin_cd, oprnl_metrcs.varnt_cd, oprnl_metrcs.modl_cd, oprnl_metrcs.segmnt_cd, oprnl_metrcs.colr_cd).distinct()
    oprnl_metrcs_cmplnt = complain_metrcs.select(complain_metrcs.complnt_date,complain_metrcs.parnt_grop ,complain_metrcs.loctn_cd ,complain_metrcs.pin_cd , complain_metrcs.varnt_cd ,complain_metrcs.modl_cd ,complain_metrcs.segmnt_cd ,complain_metrcs.colr_cd)
    oprnl_metrcs_cmplnt_closd = complain_metrcs.select(complain_metrcs.closd_date,complain_metrcs.parnt_grop ,complain_metrcs.loctn_cd ,complain_metrcs.pin_cd , complain_metrcs.varnt_cd ,complain_metrcs.modl_cd ,complain_metrcs.segmnt_cd ,complain_metrcs.colr_cd)
    oprnl_metrcs_bill = oprnl_metrcs.select(oprnl_metrcs.bill_date, oprnl_metrcs.parnt_grop, oprnl_metrcs.loctn_cd, oprnl_metrcs.pin_cd, oprnl_metrcs.varnt_cd, oprnl_metrcs.modl_cd, oprnl_metrcs.segmnt_cd, oprnl_metrcs.colr_cd).distinct()
    oprnl_metrcs_rocancl = oprnl_metrcs_ro.unionAll(oprnl_metrcs_cancl).distinct()
    #bdy_repr_mtrcs_doc = bdy_repr_mtrcs.select(bdy_repr_mtrcs.doc_date,bdy_repr_mtrcs.parnt_grop ,bdy_repr_mtrcs.loctn_cd ,bdy_repr_mtrcs.pin_cd , bdy_repr_mtrcs.varnt_cd ,bdy_repr_mtrcs.modl_cd ,bdy_repr_mtrcs.segmnt_cd ,bdy_repr_mtrcs.colr_cd)
    #labour_revenue_doc = labour_revenue.select(labour_revenue.doc_date,labour_revenue.parnt_grop ,labour_revenue.loctn_cd ,labour_revenue.pin_cd , labour_revenue.varnt_cd ,labour_revenue.modl_cd ,labour_revenue.segmnt_cd ,labour_revenue.colr_cd)
    #parts_revenue_doc = parts_revenue.select(parts_revenue.doc_date,parts_revenue.parnt_grop ,parts_revenue.loctn_cd ,parts_revenue.pin_cd , parts_revenue.varnt_cd ,parts_revenue.modl_cd ,parts_revenue.segmnt_cd ,parts_revenue.colr_cd)
    #ro_aging_rodt = ro_aging.select(ro_aging.ro_date,ro_aging.parnt_grop ,ro_aging.loctn_cd ,ro_aging.pin_cd , ro_aging.varnt_cd ,ro_aging.modl_cd ,ro_aging.segmnt_cd ,ro_aging.colr_cd)
    concern_df_cncrndt = concern_df.select(concern_df.concrn_date,concern_df.parnt_grop,concern_df.loctn_cd,concern_df.pin_cd,concern_df.varnt_cd,concern_df.modl_cd,concern_df.segmnt_cd,concern_df.colr_cd)
    
    RO_HDR = spark.read.format('bigquery').option('table', f'{source}.mdp_ad_slv_bqd_services.dms_sv_ro_hdr').load().filter(col('mdp_activ_ind') == "Y")
    RO_HDR_HIST = spark.read.format('bigquery').option('table', f'{source}.mdp_ad_slv_bqd_services.dms_sv_ro_hdr_hist').load().filter((col('mdp_activ_ind') == "Y") & (expr('ro_date + interval 2 hour')<=col('log_date')))
    
    # wndw_ro_hst = Window.partitionBy('sv_ro_hdr_sk').orderBy(col('log_date').desc())
    # RO_HDR_HIST = RO_HDR_HIST.withColumn('ro_rank', row_number().over(wndw_ro_hst))
    # RO_HDR_HIST = RO_HDR_HIST.filter(RO_HDR_HIST.ro_rank==1)
    
    AD_AI_BRANCH = spark.read.format("bigquery").option("table", f"{target_project_id}.mdp_ad_gld_bqd_common.ddp_ad_ai_final_dimension").load()
    CM_AO_MST = spark.read.format("bigquery").option("table", f"{source}.mdp_ad_slv_bqd_location.dms_cm_ao_mst").load()
    CM_ZO_MST = spark.read.format("bigquery").option("table", f"{source}.mdp_ad_slv_bqd_location.dms_cm_zo_mst").load()
    CM_PIN = spark.read.format("bigquery").option("table", f"{source}.mdp_ad_slv_bqd_location.dms_cm_pin").load().filter(col('actv_ind') == 'Y')
    CM_VIN = spark.read.format('bigquery').option('table', f'{source}.mdp_ad_slv_bqd_vehicle.dms_cm_vin').load().filter(col('mdp_activ_ind') == "Y")
    ZAPO = spark.read.format("bigquery").option("table",f"{source}.mdp_ad_slv_bqd_material.erp_tbl_s4hana_zapo_matcategory").load()
    # CM_EMPLY = spark.read.format("bigquery").option("table", f"{source}.mdp_ad_slv_bqd_common.dms_cm_emply").load().filter(col('emply_stats') == 'Y')
    
    # window_cm  = Window.partitionBy('emply_cd').orderBy(col('last_updt_date').desc())
    # CM_EMPLY = CM_EMPLY.withColumn('emp_rnk',row_number().over(window_cm))
    # CM_EMPLY = CM_EMPLY.filter(CM_EMPLY.emp_rnk==1)
    
    # window_ai  = Window.partitionBy('parnt_grop','loctn_cd').orderBy(col('last_updt_date').desc())
    # AD_AI_BRANCH = AD_AI_BRANCH.withColumn('dealer_rnk',row_number().over(window_ai))
    # AD_AI_BRANCH = AD_AI_BRANCH.filter(AD_AI_BRANCH.dealer_rnk==1)
    
    wndw_cmpin = Window.partitionBy('pin_cd').orderBy(col('last_updt_date').desc())
    CM_PIN = CM_PIN.withColumn('pin_rank', row_number().over(wndw_cmpin))
    CM_PIN = CM_PIN.filter(CM_PIN.pin_rank==1)
    
    windowSpec  = Window.partitionBy("complnt_sorc","src_type" ,"escalated_flag").orderBy("complnt_sorc")
    cccf_src_map_df1 = cccf_src_map.withColumn("src_cd_rank",row_number().over(windowSpec))
    cccf_df = cccf_src_map_df1.filter(cccf_src_map_df1.src_cd_rank==1)
    
    ZAPO = ZAPO.select(col("vkorg"), col("matnr").alias("value"), col("ztrim_lvl").alias("modelgroup"), col("ztrim_level").alias("trim"), \
    col("zfuel").alias("fuel"), col("zdrive").alias("drive"), col("zseating").alias("seat"), \
    col("veh_type").alias("modelgroup2"), col("mvgr4").alias("modelfamily"), col("zseating").alias("seating"), \
    col("matkl").alias("materialgroup"), coalesce(col("colour"),lit("N/A")).alias("colour"), col("zengine").alias("engine"), \
    col("subgrp").alias("matsubgroup"), col("trans").alias("transmission"), col("charg").alias('colr_cd'), \
    col("emission").alias("emission"), col("gearbox").alias("gearbox"), col("spart").alias("division"), \
    when(col("prod_seg_cd")=="PROSPER","COMMERCIAL").otherwise(col("prod_seg_cd")).alias("productsegmentcode"), \
    concat_ws("*",coalesce(col('ztrim_lvl'),lit("N/A")),coalesce(col('ztrim_level'),lit("N/A")),coalesce(col('zfuel'),lit("N/A")),coalesce(col('trans'),lit("N/A")),coalesce(col('zdrive'),lit("N/A"))).alias('oh_variant'))
    
    #SER-64 Calculation
    ser_64_temp2 = oprnl_metrcs.groupBy(month(oprnl_metrcs.ro_date).alias("month"),year(oprnl_metrcs.ro_date).alias("year"),oprnl_metrcs.parnt_grop.alias('parnt_grop_64'), oprnl_metrcs.loctn_cd.alias('loctn_cd_64'), oprnl_metrcs.pin_cd.alias('pin_cd_64'), oprnl_metrcs.varnt_cd.alias('varnt_cd_64'), oprnl_metrcs.modl_cd.alias('modl_cd_64'), oprnl_metrcs.segmnt_cd.alias('segmnt_cd_64'), oprnl_metrcs.colr_cd.alias('colr_cd_64')).agg(countDistinct(concat(oprnl_metrcs.parnt_grop, oprnl_metrcs.loctn_cd)).alias('dstnct_prnt_cnt'))
    ser_64_kpi = oprnl_metrcs.join(ser_64_temp2,(month(oprnl_metrcs.ro_date)==ser_64_temp2.month) \
    & (year(oprnl_metrcs.ro_date)==ser_64_temp2.year) & (oprnl_metrcs.parnt_grop == ser_64_temp2.parnt_grop_64)\
    & (oprnl_metrcs.loctn_cd == ser_64_temp2.loctn_cd_64) & (oprnl_metrcs.pin_cd == ser_64_temp2.pin_cd_64)\
    & (oprnl_metrcs.varnt_cd == ser_64_temp2.varnt_cd_64) & (oprnl_metrcs.modl_cd == ser_64_temp2.modl_cd_64)\
    & (oprnl_metrcs.segmnt_cd == ser_64_temp2.segmnt_cd_64) & (oprnl_metrcs.colr_cd == ser_64_temp2.colr_cd_64),"left").select(oprnl_metrcs.ro_date.alias('ser_64_ro_dt'), oprnl_metrcs.parnt_grop.alias('ser_64_prnt_gp'), oprnl_metrcs.loctn_cd.alias('ser_64_loct_cd'), oprnl_metrcs.pin_cd.alias('ser_64_pn_cd'), oprnl_metrcs.varnt_cd.alias('ser_64_vrnt_cd'), oprnl_metrcs.modl_cd.alias('ser_64_mdl_cd'), oprnl_metrcs.segmnt_cd.alias('ser_64_sgmnt_cd'), oprnl_metrcs.colr_cd.alias('ser_64_clr_cd'),ser_64_temp2.dstnct_prnt_cnt.alias('ser_64_kpi_workshop_ro'))
    
    #SER-66 Calculation
    ser_66_kpi = oprnl_metrcs.filter(oprnl_metrcs.ro_stats == 'BIL').groupBy('ro_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum(oprnl_metrcs.ro_count).alias('ser_66_kpi_workshop_ro')).select(oprnl_metrcs.ro_date.alias('ser_66_ro_dt'), oprnl_metrcs.parnt_grop.alias('ser_66_prnt_gp'), oprnl_metrcs.loctn_cd.alias('ser_66_loct_cd'), oprnl_metrcs.pin_cd.alias('ser_66_pn_cd'), oprnl_metrcs.varnt_cd.alias('ser_66_vrnt_cd'), oprnl_metrcs.modl_cd.alias('ser_66_mdl_cd'), oprnl_metrcs.segmnt_cd.alias('ser_66_sgmnt_cd'), oprnl_metrcs.colr_cd.alias('ser_66_clr_cd'),'ser_66_kpi_workshop_ro')
    
    #SER-51 Calculation
    ser_51_query_1 = oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner') \
    .filter(~oem_mst.servc_catgry.isin('A','C','AC','D','T') ) \
    .groupBy(oprnl_metrcs.ro_date.alias('temp1_ro_date'), 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ro_count')).select('ro_count' ,'temp1_ro_date', oprnl_metrcs.parnt_grop ,oprnl_metrcs.loctn_cd ,oprnl_metrcs.pin_cd , oprnl_metrcs.varnt_cd ,oprnl_metrcs.modl_cd ,oprnl_metrcs.segmnt_cd ,oprnl_metrcs.colr_cd)
    
    ser_51_query_2 = oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner') \
    .filter((~oem_mst.servc_catgry.isin('A','C','AC','D','T')) & (oprnl_metrcs.ro_stats == 'CAN')) \
    .groupBy(oprnl_metrcs.ro_date.alias('temp2_ro_date'),'ro_cancl_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ro_cancl_count')).select('ro_cancl_count','temp2_ro_date' ,'ro_cancl_date', oprnl_metrcs.parnt_grop,oprnl_metrcs.loctn_cd ,oprnl_metrcs.pin_cd , oprnl_metrcs.varnt_cd ,oprnl_metrcs.modl_cd ,oprnl_metrcs.segmnt_cd ,oprnl_metrcs.colr_cd)
    
    ser_51_temp2_in = ser_51_query_2.groupBy(ser_51_query_2.ro_cancl_date, ser_51_query_2.parnt_grop,ser_51_query_2.loctn_cd, ser_51_query_2.pin_cd, ser_51_query_2.varnt_cd, ser_51_query_2.modl_cd, ser_51_query_2.segmnt_cd, ser_51_query_2.colr_cd).agg(sum('ro_cancl_count').alias('ro_cancl_count')).select(ser_51_query_2.ro_cancl_date, ser_51_query_2.parnt_grop,ser_51_query_2.loctn_cd, ser_51_query_2.pin_cd, ser_51_query_2.varnt_cd, ser_51_query_2.modl_cd, ser_51_query_2.segmnt_cd, ser_51_query_2.colr_cd,'ro_cancl_count')
    
    dm_ser51_answer_temp1 = ser_51_query_1.join(ser_51_temp2_in, (ser_51_query_1.temp1_ro_date == ser_51_temp2_in.ro_cancl_date) & (ser_51_query_1.parnt_grop == ser_51_temp2_in.parnt_grop) & (ser_51_query_1.loctn_cd == ser_51_temp2_in.loctn_cd) & (ser_51_query_1.pin_cd == ser_51_temp2_in.pin_cd) & (ser_51_query_1.varnt_cd == ser_51_temp2_in.varnt_cd) & (ser_51_query_1.modl_cd == ser_51_temp2_in.modl_cd) & (ser_51_query_1.segmnt_cd == ser_51_temp2_in.segmnt_cd) & (ser_51_query_1.colr_cd == ser_51_temp2_in.colr_cd), 'left') \
    .groupBy(ser_51_query_1.temp1_ro_date,ser_51_query_1.parnt_grop, ser_51_query_1.loctn_cd, ser_51_query_1.pin_cd, ser_51_query_1.varnt_cd, ser_51_query_1.modl_cd, ser_51_query_1.segmnt_cd, ser_51_query_1.colr_cd) \
    .agg(sum(ser_51_query_1.ro_count).alias('rocount'),(sum(ser_51_temp2_in.ro_cancl_count).alias('rocanclcount'))) \
    .select('rocount','rocanclcount',ser_51_query_1.temp1_ro_date.alias('ro_date'),ser_51_query_1.parnt_grop, ser_51_query_1.loctn_cd.alias('loctn_cd'), ser_51_query_1.pin_cd.alias('pin_cd'), ser_51_query_1.varnt_cd.alias('varnt_cd'), ser_51_query_1.modl_cd.alias('modl_cd'), ser_51_query_1.segmnt_cd.alias('segmnt_cd'), ser_51_query_1.colr_cd.alias('colr_cd'))
    
    dm_ser51_answer_temp2_df = (ser_51_query_2.alias("a") \
    .join(ser_51_query_1.alias("b"), \
    (col("a.ro_cancl_date") == col("b.temp1_ro_date")) & \
    (col("a.parnt_grop") == col("b.parnt_grop")) & \
    (col("a.loctn_cd") == col("b.loctn_cd")) &  \
    (col("a.pin_cd") == col("b.pin_cd")) & \
    (col("a.varnt_cd") == col("b.varnt_cd")) & \
    (col("a.modl_cd") == col("b.modl_cd")) & \
    (col("a.segmnt_cd") == col("b.segmnt_cd")) & \
    (col("a.colr_cd") == col("b.colr_cd")), \
    "leftanti") \
    .groupBy(ser_51_query_2.temp2_ro_date,ser_51_query_2.ro_cancl_date, ser_51_query_2.parnt_grop, ser_51_query_2.loctn_cd, ser_51_query_2.pin_cd, ser_51_query_2.varnt_cd, ser_51_query_2.modl_cd, ser_51_query_2.segmnt_cd, ser_51_query_2.colr_cd) \
    .agg(sum(ser_51_query_2.ro_cancl_count).alias("roleftcnt")))
    
    ser_51_kpi_df = (dm_ser51_answer_temp1.groupBy(dm_ser51_answer_temp1.ro_date,dm_ser51_answer_temp1.parnt_grop, dm_ser51_answer_temp1.loctn_cd, dm_ser51_answer_temp1.pin_cd, dm_ser51_answer_temp1.varnt_cd, dm_ser51_answer_temp1.modl_cd, dm_ser51_answer_temp1.segmnt_cd, dm_ser51_answer_temp1.colr_cd)
    .agg(sum(dm_ser51_answer_temp1.rocount).alias('ser_51_kpi_mechanical_ro'),sum(dm_ser51_answer_temp1.rocanclcount).alias('rocanclcount'))
    .select(dm_ser51_answer_temp1.ro_date.alias('ser_51_ro_dt'), dm_ser51_answer_temp1.parnt_grop.alias('ser_51_prnt_gp'), dm_ser51_answer_temp1.loctn_cd.alias('ser_51_loct_cd'), dm_ser51_answer_temp1.pin_cd.alias('ser_51_pn_cd'), dm_ser51_answer_temp1.varnt_cd.alias('ser_51_vrnt_cd'), dm_ser51_answer_temp1.modl_cd.alias('ser_51_mdl_cd'), dm_ser51_answer_temp1.segmnt_cd.alias('ser_51_sgmnt_cd'), dm_ser51_answer_temp1.colr_cd.alias('ser_51_clr_cd'),'ser_51_kpi_mechanical_ro','rocanclcount',lit(None).alias('roleftcnt'))).unionAll(dm_ser51_answer_temp2_df.groupBy(dm_ser51_answer_temp2_df.ro_cancl_date,dm_ser51_answer_temp2_df.parnt_grop, dm_ser51_answer_temp2_df.loctn_cd, dm_ser51_answer_temp2_df.pin_cd, dm_ser51_answer_temp2_df.varnt_cd, dm_ser51_answer_temp2_df.modl_cd, dm_ser51_answer_temp2_df.segmnt_cd, dm_ser51_answer_temp2_df.colr_cd) \
    .agg(sum(dm_ser51_answer_temp2_df.roleftcnt).alias('roleftcnt'))
    .select(dm_ser51_answer_temp2_df.ro_cancl_date, dm_ser51_answer_temp2_df.parnt_grop, dm_ser51_answer_temp2_df.loctn_cd, dm_ser51_answer_temp2_df.pin_cd, dm_ser51_answer_temp2_df.varnt_cd, dm_ser51_answer_temp2_df.modl_cd, dm_ser51_answer_temp2_df.segmnt_cd, dm_ser51_answer_temp2_df.colr_cd,lit(None).alias('ser_51_kpi_mechanical_ro'),lit(None).alias('rocanclcount'),'roleftcnt'))
    
    ser_51_df_final = ser_51_kpi_df.select(ser_51_kpi_df.ser_51_ro_dt, ser_51_kpi_df.ser_51_prnt_gp,ser_51_kpi_df.ser_51_loct_cd,ser_51_kpi_df.ser_51_pn_cd, ser_51_kpi_df.ser_51_vrnt_cd,ser_51_kpi_df.ser_51_mdl_cd,ser_51_kpi_df.ser_51_sgmnt_cd,ser_51_kpi_df.ser_51_clr_cd,((coalesce(ser_51_kpi_df.ser_51_kpi_mechanical_ro ,lit(0)) - (coalesce(ser_51_kpi_df.rocanclcount, lit(0)) + coalesce(ser_51_kpi_df.roleftcnt,lit(0)))).alias('ser_51_kpi_mechanical_ro')))
    
    ser_51_kpi = ser_51_df_final.groupBy(ser_51_df_final.ser_51_ro_dt, ser_51_df_final.ser_51_prnt_gp,ser_51_df_final.ser_51_loct_cd,ser_51_df_final.ser_51_pn_cd, ser_51_df_final.ser_51_vrnt_cd,ser_51_df_final.ser_51_mdl_cd,ser_51_df_final.ser_51_sgmnt_cd,ser_51_df_final.ser_51_clr_cd)\
    .agg(sum('ser_51_kpi_mechanical_ro').alias('ser_51_kpi_mechanical_ro')).\
    select(ser_51_df_final.ser_51_ro_dt, ser_51_df_final.ser_51_prnt_gp,ser_51_df_final.ser_51_loct_cd,ser_51_df_final.ser_51_pn_cd, ser_51_df_final.ser_51_vrnt_cd,ser_51_df_final.ser_51_mdl_cd,ser_51_df_final.ser_51_sgmnt_cd,ser_51_df_final.ser_51_clr_cd,'ser_51_kpi_mechanical_ro')
    
    #SER-123 Calculation
    ser_123_kpi = oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner') \
    .filter(oem_mst.servc_catgry.isin('F','M')) \
    .groupBy(oprnl_metrcs.bill_date.alias('ser_123_bill_dt'), 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ser_123_kpi_free_ser_ro')).select('ser_123_kpi_free_ser_ro' ,'ser_123_bill_dt', oprnl_metrcs.parnt_grop.alias('ser_123_prnt_gp') ,oprnl_metrcs.loctn_cd.alias('ser_123_loct_cd') ,oprnl_metrcs.pin_cd.alias('ser_123_pn_cd') , oprnl_metrcs.varnt_cd.alias('ser_123_vrnt_cd') ,oprnl_metrcs.modl_cd.alias('ser_123_mdl_cd') ,oprnl_metrcs.segmnt_cd.alias('ser_123_sgmnt_cd') ,oprnl_metrcs.colr_cd.alias('ser_123_clr_cd'))
    
    #SER-124 Calculation
    ser_124_kpi = oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner') \
    .filter(oem_mst.servc_catgry == 'P') \
    .groupBy(oprnl_metrcs.bill_date.alias('ser_124_bill_dt'), 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ser_124_kpi_pd_ser_ro')).select('ser_124_kpi_pd_ser_ro' ,'ser_124_bill_dt', oprnl_metrcs.parnt_grop.alias('ser_124_prnt_gp') ,oprnl_metrcs.loctn_cd.alias('ser_124_loct_cd') ,oprnl_metrcs.pin_cd.alias('ser_124_pn_cd') , oprnl_metrcs.varnt_cd.alias('ser_124_vrnt_cd') ,oprnl_metrcs.modl_cd.alias('ser_124_mdl_cd') ,oprnl_metrcs.segmnt_cd.alias('ser_124_sgmnt_cd') ,oprnl_metrcs.colr_cd.alias('ser_124_clr_cd'))
    
    #SER-125 Calculation
    ser_125_query_1 = oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner') \
    .filter(oem_mst.servc_catgry.isin('R') ) \
    .groupBy(oprnl_metrcs.ro_date.alias('temp1_ro_date'), 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ro_count')).select('ro_count' ,'temp1_ro_date', oprnl_metrcs.parnt_grop ,oprnl_metrcs.loctn_cd ,oprnl_metrcs.pin_cd , oprnl_metrcs.varnt_cd ,oprnl_metrcs.modl_cd ,oprnl_metrcs.segmnt_cd ,oprnl_metrcs.colr_cd)
    
    ser_125_query_2 = oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner') \
    .filter((oem_mst.servc_catgry.isin('R')) & (oprnl_metrcs.ro_stats == 'CAN')) \
    .groupBy(oprnl_metrcs.ro_date.alias('temp2_ro_date'),'ro_cancl_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ro_cancl_count')).select('ro_cancl_count','temp2_ro_date' ,'ro_cancl_date', oprnl_metrcs.parnt_grop,oprnl_metrcs.loctn_cd ,oprnl_metrcs.pin_cd , oprnl_metrcs.varnt_cd ,oprnl_metrcs.modl_cd ,oprnl_metrcs.segmnt_cd ,oprnl_metrcs.colr_cd)
    
    ser_125_temp2_in = ser_125_query_2.groupBy(ser_125_query_2.ro_cancl_date, ser_125_query_2.parnt_grop,ser_125_query_2.loctn_cd, ser_125_query_2.pin_cd, ser_125_query_2.varnt_cd, ser_125_query_2.modl_cd, ser_125_query_2.segmnt_cd, ser_125_query_2.colr_cd).agg(sum('ro_cancl_count').alias('ro_cancl_count')).select(ser_125_query_2.ro_cancl_date, ser_125_query_2.parnt_grop,ser_125_query_2.loctn_cd, ser_125_query_2.pin_cd, ser_125_query_2.varnt_cd, ser_125_query_2.modl_cd, ser_125_query_2.segmnt_cd, ser_125_query_2.colr_cd,'ro_cancl_count')
    
    dm_ser125_answer_temp1 = ser_125_query_1.join(ser_125_temp2_in, (ser_125_query_1.temp1_ro_date == ser_125_temp2_in.ro_cancl_date) & (ser_125_query_1.parnt_grop == ser_125_temp2_in.parnt_grop) & (ser_125_query_1.loctn_cd == ser_125_temp2_in.loctn_cd) & (ser_125_query_1.pin_cd == ser_125_temp2_in.pin_cd) & (ser_125_query_1.varnt_cd == ser_125_temp2_in.varnt_cd) & (ser_125_query_1.modl_cd == ser_125_temp2_in.modl_cd) & (ser_125_query_1.segmnt_cd == ser_125_temp2_in.segmnt_cd) & (ser_125_query_1.colr_cd == ser_125_temp2_in.colr_cd), 'left') \
    .groupBy(ser_125_query_1.temp1_ro_date,ser_125_query_1.parnt_grop, ser_125_query_1.loctn_cd, ser_125_query_1.pin_cd, ser_125_query_1.varnt_cd, ser_125_query_1.modl_cd, ser_125_query_1.segmnt_cd, ser_125_query_1.colr_cd) \
    .agg(sum(ser_125_query_1.ro_count).alias('rocount'),(sum(ser_125_temp2_in.ro_cancl_count).alias('rocanclcount'))) \
    .select('rocount','rocanclcount',ser_125_query_1.temp1_ro_date.alias('ro_date'),ser_125_query_1.parnt_grop, ser_125_query_1.loctn_cd.alias('loctn_cd'), ser_125_query_1.pin_cd.alias('pin_cd'), ser_125_query_1.varnt_cd.alias('varnt_cd'), ser_125_query_1.modl_cd.alias('modl_cd'), ser_125_query_1.segmnt_cd.alias('segmnt_cd'), ser_125_query_1.colr_cd.alias('colr_cd'))
    
    dm_ser125_answer_temp2_df = (ser_125_query_2.alias("a") \
    .join(ser_125_query_1.alias("b"), \
    (col("a.ro_cancl_date") == col("b.temp1_ro_date")) & \
    (col("a.parnt_grop") == col("b.parnt_grop")) & \
    (col("a.loctn_cd") == col("b.loctn_cd")) &  \
    (col("a.pin_cd") == col("b.pin_cd")) & \
    (col("a.varnt_cd") == col("b.varnt_cd")) & \
    (col("a.modl_cd") == col("b.modl_cd")) & \
    (col("a.segmnt_cd") == col("b.segmnt_cd")) & \
    (col("a.colr_cd") == col("b.colr_cd")), \
    "leftanti") \
    .groupBy(ser_125_query_2.temp2_ro_date,ser_125_query_2.ro_cancl_date, ser_125_query_2.parnt_grop, ser_125_query_2.loctn_cd, ser_125_query_2.pin_cd, ser_125_query_2.varnt_cd, ser_125_query_2.modl_cd, ser_125_query_2.segmnt_cd, ser_125_query_2.colr_cd) \
    .agg(sum(ser_125_query_2.ro_cancl_count).alias("roleftcnt")))
    
    ser_125_kpi_df = (dm_ser125_answer_temp1.groupBy(dm_ser125_answer_temp1.ro_date,dm_ser125_answer_temp1.parnt_grop, dm_ser125_answer_temp1.loctn_cd, dm_ser125_answer_temp1.pin_cd, dm_ser125_answer_temp1.varnt_cd, dm_ser125_answer_temp1.modl_cd, dm_ser125_answer_temp1.segmnt_cd, dm_ser125_answer_temp1.colr_cd)
    .agg(sum(dm_ser125_answer_temp1.rocount).alias('ser_125_kpi_rpr_ro'),sum(dm_ser125_answer_temp1.rocanclcount).alias('rocanclcount'))
    .select(dm_ser125_answer_temp1.ro_date.alias('ser_125_ro_dt'), dm_ser125_answer_temp1.parnt_grop.alias('ser_125_prnt_gp'), dm_ser125_answer_temp1.loctn_cd.alias('ser_125_loct_cd'), dm_ser125_answer_temp1.pin_cd.alias('ser_125_pn_cd'), dm_ser125_answer_temp1.varnt_cd.alias('ser_125_vrnt_cd'), dm_ser125_answer_temp1.modl_cd.alias('ser_125_mdl_cd'), dm_ser125_answer_temp1.segmnt_cd.alias('ser_125_sgmnt_cd'), dm_ser125_answer_temp1.colr_cd.alias('ser_125_clr_cd'),'ser_125_kpi_rpr_ro','rocanclcount',lit(None).alias('roleftcnt'))).unionAll(dm_ser125_answer_temp2_df.groupBy(dm_ser125_answer_temp2_df.ro_cancl_date,dm_ser125_answer_temp2_df.parnt_grop, dm_ser125_answer_temp2_df.loctn_cd, dm_ser125_answer_temp2_df.pin_cd, dm_ser125_answer_temp2_df.varnt_cd, dm_ser125_answer_temp2_df.modl_cd, dm_ser125_answer_temp2_df.segmnt_cd, dm_ser125_answer_temp2_df.colr_cd) \
    .agg(sum(dm_ser125_answer_temp2_df.roleftcnt).alias('roleftcnt'))
    .select(dm_ser125_answer_temp2_df.ro_cancl_date, dm_ser125_answer_temp2_df.parnt_grop, dm_ser125_answer_temp2_df.loctn_cd, dm_ser125_answer_temp2_df.pin_cd, dm_ser125_answer_temp2_df.varnt_cd, dm_ser125_answer_temp2_df.modl_cd, dm_ser125_answer_temp2_df.segmnt_cd, dm_ser125_answer_temp2_df.colr_cd,lit(None).alias('ser_125_kpi_rpr_ro'),lit(None).alias('rocanclcount'),'roleftcnt'))
    
    ser_125_df_final = ser_125_kpi_df.select(ser_125_kpi_df.ser_125_ro_dt, ser_125_kpi_df.ser_125_prnt_gp,ser_125_kpi_df.ser_125_loct_cd,ser_125_kpi_df.ser_125_pn_cd, ser_125_kpi_df.ser_125_vrnt_cd,ser_125_kpi_df.ser_125_mdl_cd,ser_125_kpi_df.ser_125_sgmnt_cd,ser_125_kpi_df.ser_125_clr_cd,((coalesce(ser_125_kpi_df.ser_125_kpi_rpr_ro ,lit(0)) - (coalesce(ser_125_kpi_df.rocanclcount, lit(0)) + coalesce(ser_125_kpi_df.roleftcnt,lit(0)))).alias('ser_125_kpi_rpr_ro')))
    
    ser_125_kpi = ser_125_df_final.groupBy(ser_125_df_final.ser_125_ro_dt, ser_125_df_final.ser_125_prnt_gp,ser_125_df_final.ser_125_loct_cd,ser_125_df_final.ser_125_pn_cd, ser_125_df_final.ser_125_vrnt_cd,ser_125_df_final.ser_125_mdl_cd,ser_125_df_final.ser_125_sgmnt_cd,ser_125_df_final.ser_125_clr_cd)\
    .agg(sum('ser_125_kpi_rpr_ro').alias('ser_125_kpi_rpr_ro')).\
    select(ser_125_df_final.ser_125_ro_dt, ser_125_df_final.ser_125_prnt_gp,ser_125_df_final.ser_125_loct_cd,ser_125_df_final.ser_125_pn_cd, ser_125_df_final.ser_125_vrnt_cd,ser_125_df_final.ser_125_mdl_cd,ser_125_df_final.ser_125_sgmnt_cd,ser_125_df_final.ser_125_clr_cd,'ser_125_kpi_rpr_ro')
    
    #SER-126 Calculation
    ser_126_query_1 = oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner') \
    .filter(oem_mst.servc_catgry.isin('M') ) \
    .groupBy(oprnl_metrcs.ro_date.alias('temp1_ro_date'), 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ro_count')).select('ro_count' ,'temp1_ro_date', oprnl_metrcs.parnt_grop ,oprnl_metrcs.loctn_cd ,oprnl_metrcs.pin_cd , oprnl_metrcs.varnt_cd ,oprnl_metrcs.modl_cd ,oprnl_metrcs.segmnt_cd ,oprnl_metrcs.colr_cd)
    
    ser_126_query_2 = oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner') \
    .filter((oem_mst.servc_catgry.isin('M')) & (oprnl_metrcs.ro_stats == 'CAN')) \
    .groupBy(oprnl_metrcs.ro_date.alias('temp2_ro_date'),'ro_cancl_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ro_cancl_count')).select('ro_cancl_count','temp2_ro_date' ,'ro_cancl_date', oprnl_metrcs.parnt_grop,oprnl_metrcs.loctn_cd ,oprnl_metrcs.pin_cd , oprnl_metrcs.varnt_cd ,oprnl_metrcs.modl_cd ,oprnl_metrcs.segmnt_cd ,oprnl_metrcs.colr_cd)
    
    ser_126_temp2_in = ser_126_query_2.groupBy(ser_126_query_2.ro_cancl_date, ser_126_query_2.parnt_grop,ser_126_query_2.loctn_cd, ser_126_query_2.pin_cd, ser_126_query_2.varnt_cd, ser_126_query_2.modl_cd, ser_126_query_2.segmnt_cd, ser_126_query_2.colr_cd).agg(sum('ro_cancl_count').alias('ro_cancl_count')).select(ser_126_query_2.ro_cancl_date, ser_126_query_2.parnt_grop,ser_126_query_2.loctn_cd, ser_126_query_2.pin_cd, ser_126_query_2.varnt_cd, ser_126_query_2.modl_cd, ser_126_query_2.segmnt_cd, ser_126_query_2.colr_cd,'ro_cancl_count')
    
    dm_ser126_answer_temp1 = ser_126_query_1.join(ser_126_temp2_in, (ser_126_query_1.temp1_ro_date == ser_126_temp2_in.ro_cancl_date) & (ser_126_query_1.parnt_grop == ser_126_temp2_in.parnt_grop) & (ser_126_query_1.loctn_cd == ser_126_temp2_in.loctn_cd) & (ser_126_query_1.pin_cd == ser_126_temp2_in.pin_cd) & (ser_126_query_1.varnt_cd == ser_126_temp2_in.varnt_cd) & (ser_126_query_1.modl_cd == ser_126_temp2_in.modl_cd) & (ser_126_query_1.segmnt_cd == ser_126_temp2_in.segmnt_cd) & (ser_126_query_1.colr_cd == ser_126_temp2_in.colr_cd), 'left') \
    .groupBy(ser_126_query_1.temp1_ro_date,ser_126_query_1.parnt_grop, ser_126_query_1.loctn_cd, ser_126_query_1.pin_cd, ser_126_query_1.varnt_cd, ser_126_query_1.modl_cd, ser_126_query_1.segmnt_cd, ser_126_query_1.colr_cd) \
    .agg(sum(ser_126_query_1.ro_count).alias('rocount'),(sum(ser_126_temp2_in.ro_cancl_count).alias('rocanclcount'))) \
    .select('rocount','rocanclcount',ser_126_query_1.temp1_ro_date.alias('ro_date'),ser_126_query_1.parnt_grop, ser_126_query_1.loctn_cd.alias('loctn_cd'), ser_126_query_1.pin_cd.alias('pin_cd'), ser_126_query_1.varnt_cd.alias('varnt_cd'), ser_126_query_1.modl_cd.alias('modl_cd'), ser_126_query_1.segmnt_cd.alias('segmnt_cd'), ser_126_query_1.colr_cd.alias('colr_cd'))
    
    dm_ser126_answer_temp2_df = (ser_126_query_2.alias("a") \
    .join(ser_126_query_1.alias("b"), \
    (col("a.ro_cancl_date") == col("b.temp1_ro_date")) & \
    (col("a.parnt_grop") == col("b.parnt_grop")) & \
    (col("a.loctn_cd") == col("b.loctn_cd")) &  \
    (col("a.pin_cd") == col("b.pin_cd")) & \
    (col("a.varnt_cd") == col("b.varnt_cd")) & \
    (col("a.modl_cd") == col("b.modl_cd")) & \
    (col("a.segmnt_cd") == col("b.segmnt_cd")) & \
    (col("a.colr_cd") == col("b.colr_cd")), \
    "leftanti") \
    .groupBy(ser_126_query_2.temp2_ro_date,ser_126_query_2.ro_cancl_date, ser_126_query_2.parnt_grop, ser_126_query_2.loctn_cd, ser_126_query_2.pin_cd, ser_126_query_2.varnt_cd, ser_126_query_2.modl_cd, ser_126_query_2.segmnt_cd, ser_126_query_2.colr_cd) \
    .agg(sum(ser_126_query_2.ro_cancl_count).alias("roleftcnt")))
    
    ser_126_kpi_df = (dm_ser126_answer_temp1.groupBy(dm_ser126_answer_temp1.ro_date,dm_ser126_answer_temp1.parnt_grop, dm_ser126_answer_temp1.loctn_cd, dm_ser126_answer_temp1.pin_cd, dm_ser126_answer_temp1.varnt_cd, dm_ser126_answer_temp1.modl_cd, dm_ser126_answer_temp1.segmnt_cd, dm_ser126_answer_temp1.colr_cd)
    .agg(sum(dm_ser126_answer_temp1.rocount).alias('ser_126_kpi_pd_ser_ro'),sum(dm_ser126_answer_temp1.rocanclcount).alias('rocanclcount'))
    .select(dm_ser126_answer_temp1.ro_date.alias('ser_126_ro_dt'), dm_ser126_answer_temp1.parnt_grop.alias('ser_126_prnt_gp'), dm_ser126_answer_temp1.loctn_cd.alias('ser_126_loct_cd'), dm_ser126_answer_temp1.pin_cd.alias('ser_126_pn_cd'), dm_ser126_answer_temp1.varnt_cd.alias('ser_126_vrnt_cd'), dm_ser126_answer_temp1.modl_cd.alias('ser_126_mdl_cd'), dm_ser126_answer_temp1.segmnt_cd.alias('ser_126_sgmnt_cd'), dm_ser126_answer_temp1.colr_cd.alias('ser_126_clr_cd'),'ser_126_kpi_pd_ser_ro','rocanclcount',lit(None).alias('roleftcnt'))).unionAll(dm_ser126_answer_temp2_df.groupBy(dm_ser126_answer_temp2_df.ro_cancl_date,dm_ser126_answer_temp2_df.parnt_grop, dm_ser126_answer_temp2_df.loctn_cd, dm_ser126_answer_temp2_df.pin_cd, dm_ser126_answer_temp2_df.varnt_cd, dm_ser126_answer_temp2_df.modl_cd, dm_ser126_answer_temp2_df.segmnt_cd, dm_ser126_answer_temp2_df.colr_cd) \
    .agg(sum(dm_ser126_answer_temp2_df.roleftcnt).alias('roleftcnt'))
    .select(dm_ser126_answer_temp2_df.ro_cancl_date, dm_ser126_answer_temp2_df.parnt_grop, dm_ser126_answer_temp2_df.loctn_cd, dm_ser126_answer_temp2_df.pin_cd, dm_ser126_answer_temp2_df.varnt_cd, dm_ser126_answer_temp2_df.modl_cd, dm_ser126_answer_temp2_df.segmnt_cd, dm_ser126_answer_temp2_df.colr_cd,lit(None).alias('ser_126_kpi_pd_ser_ro'),lit(None).alias('rocanclcount'),'roleftcnt'))
    
    ser_126_df_final = ser_126_kpi_df.select(ser_126_kpi_df.ser_126_ro_dt, ser_126_kpi_df.ser_126_prnt_gp,ser_126_kpi_df.ser_126_loct_cd,ser_126_kpi_df.ser_126_pn_cd, ser_126_kpi_df.ser_126_vrnt_cd,ser_126_kpi_df.ser_126_mdl_cd,ser_126_kpi_df.ser_126_sgmnt_cd,ser_126_kpi_df.ser_126_clr_cd,((coalesce(ser_126_kpi_df.ser_126_kpi_pd_ser_ro ,lit(0)) - (coalesce(ser_126_kpi_df.rocanclcount, lit(0)) + coalesce(ser_126_kpi_df.roleftcnt,lit(0)))).alias('ser_126_kpi_pd_ser_ro')))
    
    ser_126_kpi = ser_126_df_final.groupBy(ser_126_df_final.ser_126_ro_dt, ser_126_df_final.ser_126_prnt_gp,ser_126_df_final.ser_126_loct_cd,ser_126_df_final.ser_126_pn_cd, ser_126_df_final.ser_126_vrnt_cd,ser_126_df_final.ser_126_mdl_cd,ser_126_df_final.ser_126_sgmnt_cd,ser_126_df_final.ser_126_clr_cd)\
    .agg(sum('ser_126_kpi_pd_ser_ro').alias('ser_126_kpi_pd_ser_ro')).\
    select(ser_126_df_final.ser_126_ro_dt, ser_126_df_final.ser_126_prnt_gp,ser_126_df_final.ser_126_loct_cd,ser_126_df_final.ser_126_pn_cd, ser_126_df_final.ser_126_vrnt_cd,ser_126_df_final.ser_126_mdl_cd,ser_126_df_final.ser_126_sgmnt_cd,ser_126_df_final.ser_126_clr_cd,'ser_126_kpi_pd_ser_ro')
    
    #SER-147 Calculation
    ser_147_query_1 = oprnl_metrcs.filter(oprnl_metrcs.servc_type.isin('CMP')) \
    .groupBy(oprnl_metrcs.ro_date.alias('temp1_ro_date'), 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ro_count')).select('ro_count' ,'temp1_ro_date', oprnl_metrcs.parnt_grop ,oprnl_metrcs.loctn_cd ,oprnl_metrcs.pin_cd , oprnl_metrcs.varnt_cd ,oprnl_metrcs.modl_cd ,oprnl_metrcs.segmnt_cd ,oprnl_metrcs.colr_cd)
    
    ser_147_query_2 = oprnl_metrcs.filter(oprnl_metrcs.servc_type.isin('CMP') & (oprnl_metrcs.ro_stats == 'CAN')) \
    .groupBy(oprnl_metrcs.ro_date.alias('temp2_ro_date'),'ro_cancl_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ro_cancl_count')).select('ro_cancl_count','temp2_ro_date' ,'ro_cancl_date', oprnl_metrcs.parnt_grop,oprnl_metrcs.loctn_cd ,oprnl_metrcs.pin_cd , oprnl_metrcs.varnt_cd ,oprnl_metrcs.modl_cd ,oprnl_metrcs.segmnt_cd ,oprnl_metrcs.colr_cd)
    
    ser_147_temp2_in = ser_147_query_2.groupBy(ser_147_query_2.ro_cancl_date, ser_147_query_2.parnt_grop,ser_147_query_2.loctn_cd, ser_147_query_2.pin_cd, ser_147_query_2.varnt_cd, ser_147_query_2.modl_cd, ser_147_query_2.segmnt_cd, ser_147_query_2.colr_cd).agg(sum('ro_cancl_count').alias('ro_cancl_count')).select(ser_147_query_2.ro_cancl_date, ser_147_query_2.parnt_grop,ser_147_query_2.loctn_cd, ser_147_query_2.pin_cd, ser_147_query_2.varnt_cd, ser_147_query_2.modl_cd, ser_147_query_2.segmnt_cd, ser_147_query_2.colr_cd,'ro_cancl_count')
    
    dm_ser147_answer_temp1 = ser_147_query_1.join(ser_147_temp2_in, (ser_147_query_1.temp1_ro_date == ser_147_temp2_in.ro_cancl_date) & (ser_147_query_1.parnt_grop == ser_147_temp2_in.parnt_grop) & (ser_147_query_1.loctn_cd == ser_147_temp2_in.loctn_cd) & (ser_147_query_1.pin_cd == ser_147_temp2_in.pin_cd) & (ser_147_query_1.varnt_cd == ser_147_temp2_in.varnt_cd) & (ser_147_query_1.modl_cd == ser_147_temp2_in.modl_cd) & (ser_147_query_1.segmnt_cd == ser_147_temp2_in.segmnt_cd) & (ser_147_query_1.colr_cd == ser_147_temp2_in.colr_cd), 'left') \
    .groupBy(ser_147_query_1.temp1_ro_date,ser_147_query_1.parnt_grop, ser_147_query_1.loctn_cd, ser_147_query_1.pin_cd, ser_147_query_1.varnt_cd, ser_147_query_1.modl_cd, ser_147_query_1.segmnt_cd, ser_147_query_1.colr_cd) \
    .agg(sum(ser_147_query_1.ro_count).alias('rocount'),(sum(ser_147_temp2_in.ro_cancl_count).alias('rocanclcount'))) \
    .select('rocount','rocanclcount',ser_147_query_1.temp1_ro_date.alias('ro_date'),ser_147_query_1.parnt_grop, ser_147_query_1.loctn_cd.alias('loctn_cd'), ser_147_query_1.pin_cd.alias('pin_cd'), ser_147_query_1.varnt_cd.alias('varnt_cd'), ser_147_query_1.modl_cd.alias('modl_cd'), ser_147_query_1.segmnt_cd.alias('segmnt_cd'), ser_147_query_1.colr_cd.alias('colr_cd'))
    
    dm_ser147_answer_temp2_df = (ser_147_query_2.alias("a") \
    .join(ser_147_query_1.alias("b"), \
    (col("a.ro_cancl_date") == col("b.temp1_ro_date")) & \
    (col("a.parnt_grop") == col("b.parnt_grop")) & \
    (col("a.loctn_cd") == col("b.loctn_cd")) &  \
    (col("a.pin_cd") == col("b.pin_cd")) & \
    (col("a.varnt_cd") == col("b.varnt_cd")) & \
    (col("a.modl_cd") == col("b.modl_cd")) & \
    (col("a.segmnt_cd") == col("b.segmnt_cd")) & \
    (col("a.colr_cd") == col("b.colr_cd")), \
    "leftanti") \
    .groupBy(ser_147_query_2.temp2_ro_date,ser_147_query_2.ro_cancl_date, ser_147_query_2.parnt_grop, ser_147_query_2.loctn_cd, ser_147_query_2.pin_cd, ser_147_query_2.varnt_cd, ser_147_query_2.modl_cd, ser_147_query_2.segmnt_cd, ser_147_query_2.colr_cd) \
    .agg(sum(ser_147_query_2.ro_cancl_count).alias("roleftcnt")))
    
    ser_147_kpi_df = (dm_ser147_answer_temp1.groupBy(dm_ser147_answer_temp1.ro_date,dm_ser147_answer_temp1.parnt_grop, dm_ser147_answer_temp1.loctn_cd, dm_ser147_answer_temp1.pin_cd, dm_ser147_answer_temp1.varnt_cd, dm_ser147_answer_temp1.modl_cd, dm_ser147_answer_temp1.segmnt_cd, dm_ser147_answer_temp1.colr_cd)
    .agg(sum(dm_ser147_answer_temp1.rocount).alias('ser_147_kpi_rpr_ro'),sum(dm_ser147_answer_temp1.rocanclcount).alias('rocanclcount'))
    .select(dm_ser147_answer_temp1.ro_date.alias('ser_147_ro_dt'), dm_ser147_answer_temp1.parnt_grop.alias('ser_147_prnt_gp'), dm_ser147_answer_temp1.loctn_cd.alias('ser_147_loct_cd'), dm_ser147_answer_temp1.pin_cd.alias('ser_147_pn_cd'), dm_ser147_answer_temp1.varnt_cd.alias('ser_147_vrnt_cd'), dm_ser147_answer_temp1.modl_cd.alias('ser_147_mdl_cd'), dm_ser147_answer_temp1.segmnt_cd.alias('ser_147_sgmnt_cd'), dm_ser147_answer_temp1.colr_cd.alias('ser_147_clr_cd'),'ser_147_kpi_rpr_ro','rocanclcount',lit(None).alias('roleftcnt'))).unionAll(dm_ser147_answer_temp2_df.groupBy(dm_ser147_answer_temp2_df.ro_cancl_date,dm_ser147_answer_temp2_df.parnt_grop, dm_ser147_answer_temp2_df.loctn_cd, dm_ser147_answer_temp2_df.pin_cd, dm_ser147_answer_temp2_df.varnt_cd, dm_ser147_answer_temp2_df.modl_cd, dm_ser147_answer_temp2_df.segmnt_cd, dm_ser147_answer_temp2_df.colr_cd) \
    .agg(sum(dm_ser147_answer_temp2_df.roleftcnt).alias('roleftcnt'))
    .select(dm_ser147_answer_temp2_df.ro_cancl_date, dm_ser147_answer_temp2_df.parnt_grop, dm_ser147_answer_temp2_df.loctn_cd, dm_ser147_answer_temp2_df.pin_cd, dm_ser147_answer_temp2_df.varnt_cd, dm_ser147_answer_temp2_df.modl_cd, dm_ser147_answer_temp2_df.segmnt_cd, dm_ser147_answer_temp2_df.colr_cd,lit(None).alias('ser_147_kpi_rpr_ro'),lit(None).alias('rocanclcount'),'roleftcnt'))
    
    ser_147_df_final = ser_147_kpi_df.select(ser_147_kpi_df.ser_147_ro_dt, ser_147_kpi_df.ser_147_prnt_gp,ser_147_kpi_df.ser_147_loct_cd,ser_147_kpi_df.ser_147_pn_cd, ser_147_kpi_df.ser_147_vrnt_cd,ser_147_kpi_df.ser_147_mdl_cd,ser_147_kpi_df.ser_147_sgmnt_cd,ser_147_kpi_df.ser_147_clr_cd,((coalesce(ser_147_kpi_df.ser_147_kpi_rpr_ro ,lit(0)) - (coalesce(ser_147_kpi_df.rocanclcount, lit(0)) + coalesce(ser_147_kpi_df.roleftcnt,lit(0)))).alias('ser_147_kpi_rpr_ro')))
    
    ser_147_kpi = ser_147_df_final.groupBy(ser_147_df_final.ser_147_ro_dt, ser_147_df_final.ser_147_prnt_gp,ser_147_df_final.ser_147_loct_cd,ser_147_df_final.ser_147_pn_cd, ser_147_df_final.ser_147_vrnt_cd,ser_147_df_final.ser_147_mdl_cd,ser_147_df_final.ser_147_sgmnt_cd,ser_147_df_final.ser_147_clr_cd)\
    .agg(sum('ser_147_kpi_rpr_ro').alias('ser_147_kpi_rpr_ro')).\
    select(ser_147_df_final.ser_147_ro_dt, ser_147_df_final.ser_147_prnt_gp,ser_147_df_final.ser_147_loct_cd,ser_147_df_final.ser_147_pn_cd, ser_147_df_final.ser_147_vrnt_cd,ser_147_df_final.ser_147_mdl_cd,ser_147_df_final.ser_147_sgmnt_cd,ser_147_df_final.ser_147_clr_cd,'ser_147_kpi_rpr_ro')
    
    #SER-53 Calculation
    ser_53_kpi = oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner') \
    .filter(oem_mst.servc_catgry == 'R') \
    .groupBy(oprnl_metrcs.bill_date.alias('ser_53_bill_dt'), 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ser_53_kpi_rr_ro')).select('ser_53_kpi_rr_ro' ,'ser_53_bill_dt', oprnl_metrcs.parnt_grop.alias('ser_53_prnt_gp') ,oprnl_metrcs.loctn_cd.alias('ser_53_loct_cd') ,oprnl_metrcs.pin_cd.alias('ser_53_pn_cd') , oprnl_metrcs.varnt_cd.alias('ser_53_vrnt_cd') ,oprnl_metrcs.modl_cd.alias('ser_53_mdl_cd') ,oprnl_metrcs.segmnt_cd.alias('ser_53_sgmnt_cd') ,oprnl_metrcs.colr_cd.alias('ser_53_clr_cd'))
    
    #SER-47 Calculation
    ser_47_kpi = oprnl_metrcs.filter(oprnl_metrcs.servc_type.isin('ACC','BB','FC','PR')) \
    .groupBy(oprnl_metrcs.bill_date.alias('ser_47_bill_dt'), 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ser_47_kpi_body_repair_ro')).select('ser_47_kpi_body_repair_ro' ,'ser_47_bill_dt', oprnl_metrcs.parnt_grop.alias('ser_47_prnt_gp') ,oprnl_metrcs.loctn_cd.alias('ser_47_loct_cd') ,oprnl_metrcs.pin_cd.alias('ser_47_pn_cd') , oprnl_metrcs.varnt_cd.alias('ser_47_vrnt_cd') ,oprnl_metrcs.modl_cd.alias('ser_47_mdl_cd') ,oprnl_metrcs.segmnt_cd.alias('ser_47_sgmnt_cd') ,oprnl_metrcs.colr_cd.alias('ser_47_clr_cd'))
    
    #SER-54 Calculation
    ser_54_query_1 = oprnl_metrcs.filter(oprnl_metrcs.servc_type.isin('RCL')) \
    .groupBy(oprnl_metrcs.ro_date.alias('temp1_ro_date'), 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ro_count')).select('ro_count' ,'temp1_ro_date', oprnl_metrcs.parnt_grop ,oprnl_metrcs.loctn_cd ,oprnl_metrcs.pin_cd , oprnl_metrcs.varnt_cd ,oprnl_metrcs.modl_cd ,oprnl_metrcs.segmnt_cd ,oprnl_metrcs.colr_cd)
    
    ser_54_query_2 = oprnl_metrcs.filter(oprnl_metrcs.servc_type.isin('RCL') & (oprnl_metrcs.ro_stats == 'CAN')) \
    .groupBy(oprnl_metrcs.ro_date.alias('temp2_ro_date'),'ro_cancl_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ro_cancl_count')).select('ro_cancl_count','temp2_ro_date' ,'ro_cancl_date', oprnl_metrcs.parnt_grop,oprnl_metrcs.loctn_cd ,oprnl_metrcs.pin_cd , oprnl_metrcs.varnt_cd ,oprnl_metrcs.modl_cd ,oprnl_metrcs.segmnt_cd ,oprnl_metrcs.colr_cd)
    
    ser_54_temp2_in = ser_54_query_2.groupBy(ser_54_query_2.ro_cancl_date, ser_54_query_2.parnt_grop,ser_54_query_2.loctn_cd, ser_54_query_2.pin_cd, ser_54_query_2.varnt_cd, ser_54_query_2.modl_cd, ser_54_query_2.segmnt_cd, ser_54_query_2.colr_cd).agg(sum('ro_cancl_count').alias('ro_cancl_count')).select(ser_54_query_2.ro_cancl_date, ser_54_query_2.parnt_grop,ser_54_query_2.loctn_cd, ser_54_query_2.pin_cd, ser_54_query_2.varnt_cd, ser_54_query_2.modl_cd, ser_54_query_2.segmnt_cd, ser_54_query_2.colr_cd,'ro_cancl_count')
    
    dm_ser54_answer_temp1 = ser_54_query_1.join(ser_54_temp2_in, (ser_54_query_1.temp1_ro_date == ser_54_temp2_in.ro_cancl_date) & (ser_54_query_1.parnt_grop == ser_54_temp2_in.parnt_grop) & (ser_54_query_1.loctn_cd == ser_54_temp2_in.loctn_cd) & (ser_54_query_1.pin_cd == ser_54_temp2_in.pin_cd) & (ser_54_query_1.varnt_cd == ser_54_temp2_in.varnt_cd) & (ser_54_query_1.modl_cd == ser_54_temp2_in.modl_cd) & (ser_54_query_1.segmnt_cd == ser_54_temp2_in.segmnt_cd) & (ser_54_query_1.colr_cd == ser_54_temp2_in.colr_cd), 'left') \
    .groupBy(ser_54_query_1.temp1_ro_date,ser_54_query_1.parnt_grop, ser_54_query_1.loctn_cd, ser_54_query_1.pin_cd, ser_54_query_1.varnt_cd, ser_54_query_1.modl_cd, ser_54_query_1.segmnt_cd, ser_54_query_1.colr_cd) \
    .agg(sum(ser_54_query_1.ro_count).alias('rocount'),(sum(ser_54_temp2_in.ro_cancl_count).alias('rocanclcount'))) \
    .select('rocount','rocanclcount',ser_54_query_1.temp1_ro_date.alias('ro_date'),ser_54_query_1.parnt_grop, ser_54_query_1.loctn_cd.alias('loctn_cd'), ser_54_query_1.pin_cd.alias('pin_cd'), ser_54_query_1.varnt_cd.alias('varnt_cd'), ser_54_query_1.modl_cd.alias('modl_cd'), ser_54_query_1.segmnt_cd.alias('segmnt_cd'), ser_54_query_1.colr_cd.alias('colr_cd'))
    
    dm_ser54_answer_temp2_df = (ser_54_query_2.alias("a") \
    .join(ser_54_query_1.alias("b"), \
    (col("a.ro_cancl_date") == col("b.temp1_ro_date")) & \
    (col("a.parnt_grop") == col("b.parnt_grop")) & \
    (col("a.loctn_cd") == col("b.loctn_cd")) &  \
    (col("a.pin_cd") == col("b.pin_cd")) & \
    (col("a.varnt_cd") == col("b.varnt_cd")) & \
    (col("a.modl_cd") == col("b.modl_cd")) & \
    (col("a.segmnt_cd") == col("b.segmnt_cd")) & \
    (col("a.colr_cd") == col("b.colr_cd")), \
    "leftanti") \
    .groupBy(ser_54_query_2.temp2_ro_date,ser_54_query_2.ro_cancl_date, ser_54_query_2.parnt_grop, ser_54_query_2.loctn_cd, ser_54_query_2.pin_cd, ser_54_query_2.varnt_cd, ser_54_query_2.modl_cd, ser_54_query_2.segmnt_cd, ser_54_query_2.colr_cd) \
    .agg(sum(ser_54_query_2.ro_cancl_count).alias("roleftcnt")))
    
    ser_54_kpi_df = (dm_ser54_answer_temp1.groupBy(dm_ser54_answer_temp1.ro_date,dm_ser54_answer_temp1.parnt_grop, dm_ser54_answer_temp1.loctn_cd, dm_ser54_answer_temp1.pin_cd, dm_ser54_answer_temp1.varnt_cd, dm_ser54_answer_temp1.modl_cd, dm_ser54_answer_temp1.segmnt_cd, dm_ser54_answer_temp1.colr_cd)
    .agg(sum(dm_ser54_answer_temp1.rocount).alias('ser_54_kpi_ser_actn_ro'),sum(dm_ser54_answer_temp1.rocanclcount).alias('rocanclcount'))
    .select(dm_ser54_answer_temp1.ro_date.alias('ser_54_ro_dt'), dm_ser54_answer_temp1.parnt_grop.alias('ser_54_prnt_gp'), dm_ser54_answer_temp1.loctn_cd.alias('ser_54_loct_cd'), dm_ser54_answer_temp1.pin_cd.alias('ser_54_pn_cd'), dm_ser54_answer_temp1.varnt_cd.alias('ser_54_vrnt_cd'), dm_ser54_answer_temp1.modl_cd.alias('ser_54_mdl_cd'), dm_ser54_answer_temp1.segmnt_cd.alias('ser_54_sgmnt_cd'), dm_ser54_answer_temp1.colr_cd.alias('ser_54_clr_cd'),'ser_54_kpi_ser_actn_ro','rocanclcount',lit(None).alias('roleftcnt'))).unionAll(dm_ser54_answer_temp2_df.groupBy(dm_ser54_answer_temp2_df.ro_cancl_date,dm_ser54_answer_temp2_df.parnt_grop, dm_ser54_answer_temp2_df.loctn_cd, dm_ser54_answer_temp2_df.pin_cd, dm_ser54_answer_temp2_df.varnt_cd, dm_ser54_answer_temp2_df.modl_cd, dm_ser54_answer_temp2_df.segmnt_cd, dm_ser54_answer_temp2_df.colr_cd) \
    .agg(sum(dm_ser54_answer_temp2_df.roleftcnt).alias('roleftcnt'))
    .select(dm_ser54_answer_temp2_df.ro_cancl_date, dm_ser54_answer_temp2_df.parnt_grop, dm_ser54_answer_temp2_df.loctn_cd, dm_ser54_answer_temp2_df.pin_cd, dm_ser54_answer_temp2_df.varnt_cd, dm_ser54_answer_temp2_df.modl_cd, dm_ser54_answer_temp2_df.segmnt_cd, dm_ser54_answer_temp2_df.colr_cd,lit(None).alias('ser_54_kpi_ser_actn_ro'),lit(None).alias('rocanclcount'),'roleftcnt'))
    
    ser_54_df_final = ser_54_kpi_df.select(ser_54_kpi_df.ser_54_ro_dt, ser_54_kpi_df.ser_54_prnt_gp,ser_54_kpi_df.ser_54_loct_cd,ser_54_kpi_df.ser_54_pn_cd, ser_54_kpi_df.ser_54_vrnt_cd,ser_54_kpi_df.ser_54_mdl_cd,ser_54_kpi_df.ser_54_sgmnt_cd,ser_54_kpi_df.ser_54_clr_cd,((coalesce(ser_54_kpi_df.ser_54_kpi_ser_actn_ro ,lit(0)) - (coalesce(ser_54_kpi_df.rocanclcount, lit(0)) + coalesce(ser_54_kpi_df.roleftcnt,lit(0)))).alias('ser_54_kpi_ser_actn_ro')))
    
    ser_54_kpi = ser_54_df_final.groupBy(ser_54_df_final.ser_54_ro_dt, ser_54_df_final.ser_54_prnt_gp,ser_54_df_final.ser_54_loct_cd,ser_54_df_final.ser_54_pn_cd, ser_54_df_final.ser_54_vrnt_cd,ser_54_df_final.ser_54_mdl_cd,ser_54_df_final.ser_54_sgmnt_cd,ser_54_df_final.ser_54_clr_cd)\
    .agg(sum('ser_54_kpi_ser_actn_ro').alias('ser_54_kpi_ser_actn_ro')).\
    select(ser_54_df_final.ser_54_ro_dt, ser_54_df_final.ser_54_prnt_gp,ser_54_df_final.ser_54_loct_cd,ser_54_df_final.ser_54_pn_cd, ser_54_df_final.ser_54_vrnt_cd,ser_54_df_final.ser_54_mdl_cd,ser_54_df_final.ser_54_sgmnt_cd,ser_54_df_final.ser_54_clr_cd,'ser_54_kpi_ser_actn_ro')
    
    #SER-12 Calculation
    ser_12_kpi = oprnl_metrcs.groupBy('ro_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum(when((oprnl_metrcs.ro_date==oprnl_metrcs.bill_date) & (oprnl_metrcs.ro_stats.isin('BILL', 'BIL')) & ~oprnl_metrcs.servc_type.isin('0', 'PRSL', 'ACC', 'ENR', 'SAC','SVC', 'BB', 'FC', 'PR', 'DSS', 'MHS','CH','SHRTG'),oprnl_metrcs.ro_count)\
    .otherwise(lit(0))).alias('ser_12_numerator'),sum(when((oprnl_metrcs.ro_stats!='CAN') & ~oprnl_metrcs.servc_type.isin('0', 'PRSL', 'ACC', 'ENR', 'SAC', 'BB', 'FC', 'PR', 'DSS', 'MHS','SVC','CH','SHRTG'),oprnl_metrcs.ro_count)\
    .otherwise(lit(0))).alias('ser_12_denominator')).select(oprnl_metrcs.ro_date.alias('ser_12_ro_dt'), oprnl_metrcs.parnt_grop.alias('ser_12_prnt_gp'), oprnl_metrcs.loctn_cd.alias('ser_12_loct_cd'), oprnl_metrcs.pin_cd.alias('ser_12_pn_cd'), oprnl_metrcs.varnt_cd.alias('ser_12_vrnt_cd'), oprnl_metrcs.modl_cd.alias('ser_12_mdl_cd'), oprnl_metrcs.segmnt_cd.alias('ser_12_sgmnt_cd'), oprnl_metrcs.colr_cd.alias('ser_12_clr_cd'),'ser_12_numerator' ,'ser_12_denominator')
    
    #SER-67 Calculation
    ser_67_kpi = (oprnl_metrcs.join(oem_mst,oprnl_metrcs.servc_type == oem_mst.servc_type ,'left')
    .groupBy('bill_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd')
    .agg(sum(when((oprnl_metrcs.cretd_from == 'TAB')&(~oprnl_metrcs.servc_type.isin('SAC','SVC'))&(oem_mst.servc_catgry.isin('F','M','P','R')), oprnl_metrcs.ro_count).otherwise(lit(0))).alias('ser_67_kpi_digital_ro_numerator')
    ,sum(when((~oprnl_metrcs.servc_type.isin('SAC','SVC'))&(oem_mst.servc_catgry.isin('F','M','P','R')), oprnl_metrcs.ro_count).otherwise(lit(0))).alias('ser_67_kpi_digital_ro_denominator')
    #,sum(when((oprnl_metrcs.ro_stats.isin('BILL', 'BIL')) & (~oprnl_metrcs.servc_type.isin('0','PRSL','ACC','ENR','SAC','SVC','BB','FC','PR','DSS','MHS','CH','SHRTG')), oprnl_metrcs.ro_count).otherwise(lit(0))).alias('ser_82_total_ro')
    )
    .select(oprnl_metrcs.bill_date.alias('ser_67_bill_dt'), oprnl_metrcs.parnt_grop.alias('ser_67_prnt_gp'), oprnl_metrcs.loctn_cd.alias('ser_67_loct_cd'), oprnl_metrcs.pin_cd.alias('ser_67_pn_cd'), oprnl_metrcs.varnt_cd.alias('ser_67_vrnt_cd'), oprnl_metrcs.modl_cd.alias('ser_67_mdl_cd'), oprnl_metrcs.segmnt_cd.alias('ser_67_sgmnt_cd'), oprnl_metrcs.colr_cd.alias('ser_67_clr_cd'), 'ser_67_kpi_digital_ro_numerator', 'ser_67_kpi_digital_ro_denominator' #, 'ser_82_total_ro'
    ))
    
    #SER-133 Calculation
    ser_133_kpi = oprnl_metrcs.groupBy('bill_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ser_133_kpi_billed_ro')) \
    .select(oprnl_metrcs.bill_date.alias('ser_133_bill_dt'), oprnl_metrcs.parnt_grop.alias('ser_133_prnt_gp'), oprnl_metrcs.loctn_cd.alias('ser_133_loct_cd'), oprnl_metrcs.pin_cd.alias('ser_133_pn_cd'), oprnl_metrcs.varnt_cd.alias('ser_133_vrnt_cd'), oprnl_metrcs.modl_cd.alias('ser_133_mdl_cd'), oprnl_metrcs.segmnt_cd.alias('ser_133_sgmnt_cd'), oprnl_metrcs.colr_cd.alias('ser_133_clr_cd'), 'ser_133_kpi_billed_ro')
    
    #SER-86 Calculation: Moved into ddp_service_labour_ro table
    #ser_86_condition = (oprnl_metrcs.ro_stats != 'CAN') & (~oprnl_metrcs.servc_type.isin('0','PRSL','ACC','ENR','SAC','SVC','BB','FC','PR','DSS','MHS','CH','SHRTG'))
    #ser_86_kpi = oprnl_metrcs.groupBy('ro_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    #.agg(sum(when(ser_86_condition & (oprnl_metrcs.rept_ro_ind.isin('R','V')), oprnl_metrcs.ro_count).otherwise(0)).alias('rep_ro_count'), \
    #sum(when(ser_86_condition & (oprnl_metrcs.revst_ind == 'Y'), oprnl_metrcs.ro_count).otherwise(0)).alias('rep_count'))
    #ser_86_kpi = ser_86_kpi.select(oprnl_metrcs.ro_date.alias('ser_86_ro_dt'), oprnl_metrcs.parnt_grop.alias('ser_86_prnt_gp'), oprnl_metrcs.loctn_cd.alias('ser_86_loct_cd'), oprnl_metrcs.pin_cd.alias('ser_86_pn_cd'), oprnl_metrcs.varnt_cd.alias('ser_86_vrnt_cd'), oprnl_metrcs.modl_cd.alias('ser_86_mdl_cd'), oprnl_metrcs.segmnt_cd.alias('ser_86_sgmnt_cd'), oprnl_metrcs.colr_cd.alias('ser_86_clr_cd'),ser_86_kpi.rep_ro_count.alias('ser_86_numerator') , ser_86_kpi.rep_count.alias('ser_86_denominator'))
    
    #SER-149 Calculation   
    oem_mst_ordered = oem_mst.orderBy("disply_ordr")
    cte_df_149 = oprnl_metrcs.join(oem_mst_ordered, oprnl_metrcs.servc_type == oem_mst_ordered.servc_type, "left") \
    .filter(col("servc_catgry") == 'M') \
    .groupBy('ro_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd', 'servc_type_desc') \
    .agg(sum('ro_count').alias('ro'))
    ser_149_kpi = cte_df_149.groupBy('ro_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(collect_list(struct('servc_type_desc', 'RO')).alias('ser_149_kpi_free_maintenance'))
    ser_149_kpi = ser_149_kpi.withColumn('ser_149_kpi_free_maintenance', to_json(col('ser_149_kpi_free_maintenance'))) \
    .select(oprnl_metrcs.ro_date.alias('ser_149_ro_dt'), oprnl_metrcs.parnt_grop.alias('ser_149_prnt_gp'), oprnl_metrcs.loctn_cd.alias('ser_149_loct_cd'), oprnl_metrcs.pin_cd.alias('ser_149_pn_cd'), oprnl_metrcs.varnt_cd.alias('ser_149_vrnt_cd'), oprnl_metrcs.modl_cd.alias('ser_149_mdl_cd'), oprnl_metrcs.segmnt_cd.alias('ser_149_sgmnt_cd'), oprnl_metrcs.colr_cd.alias('ser_149_clr_cd'), 'ser_149_kpi_free_maintenance')
    
    #SER-146 Calculation
    cte_df_146 = oprnl_metrcs.join(oem_mst_ordered, oprnl_metrcs.servc_type == oem_mst_ordered.servc_type, "left") \
    .filter(col("servc_catgry") == 'F') \
    .groupBy('ro_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd', 'servc_type_desc') \
    .agg(sum('ro_count').alias('ro'))
    ser_146_kpi = cte_df_146.groupBy('ro_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(collect_list(struct('servc_type_desc', 'RO')).alias('ser_146_kpi_free_service'))
    ser_146_kpi = ser_146_kpi.withColumn('ser_146_kpi_free_service', to_json(col('ser_146_kpi_free_service'))) \
    .select(oprnl_metrcs.ro_date.alias('ser_146_ro_dt'), oprnl_metrcs.parnt_grop.alias('ser_146_prnt_gp'), oprnl_metrcs.loctn_cd.alias('ser_146_loct_cd'), oprnl_metrcs.pin_cd.alias('ser_146_pn_cd'), oprnl_metrcs.varnt_cd.alias('ser_146_vrnt_cd'), oprnl_metrcs.modl_cd.alias('ser_146_mdl_cd'), oprnl_metrcs.segmnt_cd.alias('ser_146_sgmnt_cd'), oprnl_metrcs.colr_cd.alias('ser_146_clr_cd'), 'ser_146_kpi_free_service')
    
    #SER-106 & 236 Calculation
    ser_106_kpi_num = complain_metrcs.join(cccf_df , (complain_metrcs.complnt_sorc == cccf_df.complnt_sorc ) ,'left') \
    .filter((cccf_df.escalated_flag =='YES') \
    & (complain_metrcs.delr_stats_prm_flag == 'Y') & (complain_metrcs.delr_clos_val_date_flag == 'Y') \
    & (complain_metrcs.delr_clos_reopn_date_flag == 'Y') & (complain_metrcs.delr_stats_date_flag == 'Y')) \
    .groupBy(complain_metrcs.complnt_date, complain_metrcs.parnt_grop, complain_metrcs.loctn_cd, complain_metrcs.pin_cd, complain_metrcs.varnt_cd, complain_metrcs.modl_cd, complain_metrcs.segmnt_cd, complain_metrcs.colr_cd) \
    .agg(sum(when(((complain_metrcs.complnt_stats.isNull()) | (complain_metrcs.complnt_stats != 'D')) & (cccf_df.src_type =='SRV'),complain_metrcs.complaints_count)).alias('ser_106_numerator')\
    ,sum(when((cccf_df.src_type == 'SAL') & (complain_metrcs.complnt_stats != 'D'), complain_metrcs.complaints_count)).alias('ser_236_esc_sales_cnt')) \
    .select(complain_metrcs.complnt_date.alias('ser_106_complnt_date'), complain_metrcs.parnt_grop.alias('ser_106_prnt_gp'), complain_metrcs.loctn_cd.alias('ser_106_loct_cd'), complain_metrcs.pin_cd.alias('ser_106_pn_cd'), complain_metrcs.varnt_cd.alias('ser_106_vrnt_cd'), complain_metrcs.modl_cd.alias('ser_106_mdl_cd'), complain_metrcs.segmnt_cd.alias('ser_106_sgmnt_cd'), complain_metrcs.colr_cd.alias('ser_106_clr_cd'), 'ser_106_numerator', 'ser_236_esc_sales_cnt')
    
    ser_106_query_1 = oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner') \
    .filter(~oem_mst.servc_catgry.isin('AC','D','T') ) \
    .groupBy(oprnl_metrcs.ro_date.alias('temp1_ro_date'), 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ro_count')).select('ro_count' ,'temp1_ro_date', oprnl_metrcs.parnt_grop ,oprnl_metrcs.loctn_cd ,oprnl_metrcs.pin_cd , oprnl_metrcs.varnt_cd ,oprnl_metrcs.modl_cd ,oprnl_metrcs.segmnt_cd ,oprnl_metrcs.colr_cd)
    
    ser_106_query_2 = oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner') \
    .filter((~oem_mst.servc_catgry.isin('AC','D','T')) & (oprnl_metrcs.ro_stats == 'CAN')) \
    .groupBy(oprnl_metrcs.ro_date.alias('temp2_ro_date'),'ro_cancl_date', 'parnt_grop', 'loctn_cd', 'pin_cd', 'varnt_cd', 'modl_cd', 'segmnt_cd', 'colr_cd') \
    .agg(sum('ro_count').alias('ro_cancl_count')).select('ro_cancl_count','temp2_ro_date' ,'ro_cancl_date', oprnl_metrcs.parnt_grop,oprnl_metrcs.loctn_cd ,oprnl_metrcs.pin_cd , oprnl_metrcs.varnt_cd ,oprnl_metrcs.modl_cd ,oprnl_metrcs.segmnt_cd ,oprnl_metrcs.colr_cd)
    
    ser_106_temp2_in = ser_106_query_2.groupBy(ser_106_query_2.ro_cancl_date, ser_106_query_2.parnt_grop,ser_106_query_2.loctn_cd, ser_106_query_2.pin_cd, ser_106_query_2.varnt_cd, ser_106_query_2.modl_cd, ser_106_query_2.segmnt_cd, ser_106_query_2.colr_cd).agg(sum('ro_cancl_count').alias('ro_cancl_count')).select(ser_106_query_2.ro_cancl_date, ser_106_query_2.parnt_grop,ser_106_query_2.loctn_cd, ser_106_query_2.pin_cd, ser_106_query_2.varnt_cd, ser_106_query_2.modl_cd, ser_106_query_2.segmnt_cd, ser_106_query_2.colr_cd,'ro_cancl_count')
    
    dm_ser106_answer_temp1 = ser_106_query_1.join(ser_106_temp2_in, (ser_106_query_1.temp1_ro_date == ser_106_temp2_in.ro_cancl_date) & (ser_106_query_1.parnt_grop == ser_106_temp2_in.parnt_grop) & (ser_106_query_1.loctn_cd == ser_106_temp2_in.loctn_cd) & (ser_106_query_1.pin_cd == ser_106_temp2_in.pin_cd) & (ser_106_query_1.varnt_cd == ser_106_temp2_in.varnt_cd) & (ser_106_query_1.modl_cd == ser_106_temp2_in.modl_cd) & (ser_106_query_1.segmnt_cd == ser_106_temp2_in.segmnt_cd) & (ser_106_query_1.colr_cd == ser_106_temp2_in.colr_cd), 'left') \
    .groupBy(ser_106_query_1.temp1_ro_date,ser_106_query_1.parnt_grop, ser_106_query_1.loctn_cd, ser_106_query_1.pin_cd, ser_106_query_1.varnt_cd, ser_106_query_1.modl_cd, ser_106_query_1.segmnt_cd, ser_106_query_1.colr_cd) \
    .agg(sum(ser_106_query_1.ro_count).alias('rocount'),(sum(ser_106_temp2_in.ro_cancl_count).alias('rocanclcount'))) \
    .select('rocount','rocanclcount',ser_106_query_1.temp1_ro_date.alias('ro_date'),ser_106_query_1.parnt_grop, ser_106_query_1.loctn_cd.alias('loctn_cd'), ser_106_query_1.pin_cd.alias('pin_cd'), ser_106_query_1.varnt_cd.alias('varnt_cd'), ser_106_query_1.modl_cd.alias('modl_cd'), ser_106_query_1.segmnt_cd.alias('segmnt_cd'), ser_106_query_1.colr_cd.alias('colr_cd'))
    
    dm_ser106_answer_temp2_df = (ser_106_query_2.alias("a") \
    .join(ser_106_query_1.alias("b"), \
    (col("a.ro_cancl_date") == col("b.temp1_ro_date")) & \
    (col("a.parnt_grop") == col("b.parnt_grop")) & \
    (col("a.loctn_cd") == col("b.loctn_cd")) &  \
    (col("a.pin_cd") == col("b.pin_cd")) & \
    (col("a.varnt_cd") == col("b.varnt_cd")) & \
    (col("a.modl_cd") == col("b.modl_cd")) & \
    (col("a.segmnt_cd") == col("b.segmnt_cd")) & \
    (col("a.colr_cd") == col("b.colr_cd")), \
    "leftanti") \
    .groupBy(ser_106_query_2.temp2_ro_date,ser_106_query_2.ro_cancl_date, ser_106_query_2.parnt_grop, ser_106_query_2.loctn_cd, ser_106_query_2.pin_cd, ser_106_query_2.varnt_cd, ser_106_query_2.modl_cd, ser_106_query_2.segmnt_cd, ser_106_query_2.colr_cd) \
    .agg(sum(ser_106_query_2.ro_cancl_count).alias("roleftcnt")))
    
    ser_106_kpi_df = (dm_ser106_answer_temp1.groupBy(dm_ser106_answer_temp1.ro_date,dm_ser106_answer_temp1.parnt_grop, dm_ser106_answer_temp1.loctn_cd, dm_ser106_answer_temp1.pin_cd, dm_ser106_answer_temp1.varnt_cd, dm_ser106_answer_temp1.modl_cd, dm_ser106_answer_temp1.segmnt_cd, dm_ser106_answer_temp1.colr_cd)
    .agg(sum(dm_ser106_answer_temp1.rocount).alias('ser_106_kpi_mechanical_ro'),sum(dm_ser106_answer_temp1.rocanclcount).alias('rocanclcount'))
    .select(dm_ser106_answer_temp1.ro_date.alias('ser_106_ro_dt'), dm_ser106_answer_temp1.parnt_grop.alias('ser_106_prnt_gp'), dm_ser106_answer_temp1.loctn_cd.alias('ser_106_loct_cd'), dm_ser106_answer_temp1.pin_cd.alias('ser_106_pn_cd'), dm_ser106_answer_temp1.varnt_cd.alias('ser_106_vrnt_cd'), dm_ser106_answer_temp1.modl_cd.alias('ser_106_mdl_cd'), dm_ser106_answer_temp1.segmnt_cd.alias('ser_106_sgmnt_cd'), dm_ser106_answer_temp1.colr_cd.alias('ser_106_clr_cd'),'ser_106_kpi_mechanical_ro','rocanclcount',lit(None).alias('roleftcnt'))).unionAll(dm_ser106_answer_temp2_df.groupBy(dm_ser106_answer_temp2_df.ro_cancl_date,dm_ser106_answer_temp2_df.parnt_grop, dm_ser106_answer_temp2_df.loctn_cd, dm_ser106_answer_temp2_df.pin_cd, dm_ser106_answer_temp2_df.varnt_cd, dm_ser106_answer_temp2_df.modl_cd, dm_ser106_answer_temp2_df.segmnt_cd, dm_ser106_answer_temp2_df.colr_cd) \
    .agg(sum(dm_ser106_answer_temp2_df.roleftcnt).alias('roleftcnt'))
    .select(dm_ser106_answer_temp2_df.ro_cancl_date, dm_ser106_answer_temp2_df.parnt_grop, dm_ser106_answer_temp2_df.loctn_cd, dm_ser106_answer_temp2_df.pin_cd, dm_ser106_answer_temp2_df.varnt_cd, dm_ser106_answer_temp2_df.modl_cd, dm_ser106_answer_temp2_df.segmnt_cd, dm_ser106_answer_temp2_df.colr_cd,lit(None).alias('ser_106_kpi_mechanical_ro'),lit(None).alias('rocanclcount'),'roleftcnt'))
    
    ser_106_df_final = ser_106_kpi_df.select(ser_106_kpi_df.ser_106_ro_dt, ser_106_kpi_df.ser_106_prnt_gp,ser_106_kpi_df.ser_106_loct_cd,ser_106_kpi_df.ser_106_pn_cd, ser_106_kpi_df.ser_106_vrnt_cd,ser_106_kpi_df.ser_106_mdl_cd,ser_106_kpi_df.ser_106_sgmnt_cd,ser_106_kpi_df.ser_106_clr_cd,((coalesce(ser_106_kpi_df.ser_106_kpi_mechanical_ro ,lit(0)) - (coalesce(ser_106_kpi_df.rocanclcount, lit(0)) + coalesce(ser_106_kpi_df.roleftcnt,lit(0)))).alias('ser_106_kpi_mechanical_ro')))
    
    ser_106_kpi_dino = ser_106_df_final.groupBy(ser_106_df_final.ser_106_ro_dt, ser_106_df_final.ser_106_prnt_gp,ser_106_df_final.ser_106_loct_cd,ser_106_df_final.ser_106_pn_cd, ser_106_df_final.ser_106_vrnt_cd,ser_106_df_final.ser_106_mdl_cd,ser_106_df_final.ser_106_sgmnt_cd,ser_106_df_final.ser_106_clr_cd)\
    .agg(sum('ser_106_kpi_mechanical_ro').alias('ser_106_kpi_denominator'))\
    .select(ser_106_df_final.ser_106_ro_dt.alias('ser_106_ro_dt'), ser_106_df_final.ser_106_prnt_gp,ser_106_df_final.ser_106_loct_cd,ser_106_df_final.ser_106_pn_cd, ser_106_df_final.ser_106_vrnt_cd,ser_106_df_final.ser_106_mdl_cd,ser_106_df_final.ser_106_sgmnt_cd,ser_106_df_final.ser_106_clr_cd,'ser_106_kpi_denominator')
    
    #SER-24 Calculation
    windowspec_ser_24_19  = Window.partitionBy("complnt_sorc","src_type").orderBy("complnt_sorc")
    cccf_src_map_df1_ser_24_19 = cccf_src_map.withColumn("src_cd_rank",row_number().over(windowspec_ser_24_19))
    cccf_df_ser_24_19 = cccf_src_map_df1_ser_24_19.filter(cccf_src_map_df1_ser_24_19.src_cd_rank==1)
    
    ser_24_kpi = complain_metrcs.join(cccf_df_ser_24_19 , (complain_metrcs.complnt_sorc == cccf_df_ser_24_19.complnt_sorc ) ,'left') \
    .filter((cccf_df_ser_24_19.src_type =='SRV') & ((complain_metrcs.complnt_stats.isNull()) | (complain_metrcs.complnt_stats != 'D')) \
    & ((cccf_df_ser_24_19.escalated_flag =='YES') | (complain_metrcs.complnt_sorc == 'SVSIN')) \
    & (complain_metrcs.delr_stats_prm_flag == 'Y') & (complain_metrcs.delr_clos_val_date_flag == 'Y') \
    & (complain_metrcs.delr_clos_reopn_date_flag == 'Y') & (complain_metrcs.delr_stats_date_flag == 'Y')) \
    .groupBy(complain_metrcs.closd_date, complain_metrcs.parnt_grop, complain_metrcs.loctn_cd, complain_metrcs.pin_cd, complain_metrcs.varnt_cd, complain_metrcs.modl_cd, complain_metrcs.segmnt_cd, complain_metrcs.colr_cd) \
    .agg(sum(complain_metrcs.complaints_count).alias('ser_24_kpi_denominator'),(sum(complain_metrcs.tat).alias('ser_24_kpi_numerator'))) \
    .select(complain_metrcs.closd_date.alias('ser_24_closd_date'), complain_metrcs.parnt_grop.alias('ser_24_prnt_gp'), complain_metrcs.loctn_cd.alias('ser_24_loct_cd'), complain_metrcs.pin_cd.alias('ser_24_pn_cd'), complain_metrcs.varnt_cd.alias('ser_24_vrnt_cd'), complain_metrcs.modl_cd.alias('ser_24_mdl_cd'), complain_metrcs.segmnt_cd.alias('ser_24_sgmnt_cd'), complain_metrcs.colr_cd.alias('ser_24_clr_cd'), 'ser_24_kpi_numerator','ser_24_kpi_denominator')
    
    #SER-19 Calculation
    ser_19_kpi = complain_metrcs.join(cccf_df_ser_24_19 , (complain_metrcs.complnt_sorc == cccf_df_ser_24_19.complnt_sorc ) ,'left') \
    .filter((cccf_df_ser_24_19.src_type =='SRV')) \
    .groupBy(complain_metrcs.closd_date, complain_metrcs.parnt_grop, complain_metrcs.loctn_cd, complain_metrcs.pin_cd, complain_metrcs.varnt_cd, complain_metrcs.modl_cd, complain_metrcs.segmnt_cd, complain_metrcs.colr_cd) \
    .agg(sum(when((complain_metrcs.complnt_stats == 'C') & (complain_metrcs.complaint_flag == 'CS Flag') \
    & ((cccf_df_ser_24_19.escalated_flag =='YES') | (complain_metrcs.complnt_sorc == 'SVSIN')) \
    & (complain_metrcs.delr_stats_prm_flag == 'Y') & (complain_metrcs.delr_clos_val_date_flag == 'Y') \
    & (complain_metrcs.delr_clos_reopn_date_flag == 'Y') & (complain_metrcs.delr_stats_date_flag == 'Y')\
    ,complain_metrcs.complaints_count).otherwise(lit(0))).alias('ser_19_kpi_numerator')\
    ,sum(when((complain_metrcs.complnt_stats == 'C') & (complain_metrcs.complaint_flag.isin('CS Flag','CD Flag','CR Flag','TC Flag')) \
    & ((cccf_df_ser_24_19.escalated_flag =='YES') | (complain_metrcs.complnt_sorc == 'SVSIN')) \
    & (complain_metrcs.delr_stats_prm_flag == 'Y') & (complain_metrcs.delr_clos_val_date_flag == 'Y') \
    & (complain_metrcs.delr_clos_reopn_date_flag == 'Y') & (complain_metrcs.delr_stats_date_flag == 'Y')\
    ,complain_metrcs.complaints_count).otherwise(lit(0))).alias('ser_19_kpi_denominator')) \
    .select(complain_metrcs.closd_date.alias('ser_19_closd_date'), complain_metrcs.parnt_grop.alias('ser_19_prnt_gp'), complain_metrcs.loctn_cd.alias('ser_19_loct_cd'), complain_metrcs.pin_cd.alias('ser_19_pn_cd'), complain_metrcs.varnt_cd.alias('ser_19_vrnt_cd'), complain_metrcs.modl_cd.alias('ser_19_mdl_cd'), complain_metrcs.segmnt_cd.alias('ser_19_sgmnt_cd'), complain_metrcs.colr_cd.alias('ser_19_clr_cd'),'ser_19_kpi_numerator' ,'ser_19_kpi_denominator')
    
    #SER-10 & 203 Calculation
    ser_203_tmp = (oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner')
    .groupBy('ro_date','parnt_grop','loctn_cd','pin_cd','varnt_cd','modl_cd','segmnt_cd','colr_cd')
    .agg(sum(col('ro_count')).alias('total_ro_count'),
    sum(when(oem_mst.servc_catgry == 'A', col('ro_count'))).alias('bdyshp_ro_count'),
    sum(when(~oem_mst.servc_catgry.isin('AC','C','D','E','O','S','T'), col('ro_count'))).alias('totl_bdyshp_ro_count')))
    
    ser_203_tmp_cncl = (oprnl_metrcs.join(oem_mst, oprnl_metrcs.servc_type == oem_mst.servc_type ,'inner')
    .groupBy('ro_cancl_date','parnt_grop','loctn_cd','pin_cd','varnt_cd','modl_cd','segmnt_cd','colr_cd')
    .agg(sum(when((oprnl_metrcs.ro_stats == 'CAN'), col('ro_count'))).alias('ro_cancl_count'),
    sum(when((oem_mst.servc_catgry == 'A') & (oprnl_metrcs.ro_stats == 'CAN'), col('ro_count'))).alias('bdyshp_ro_cncl_count'),
    sum(when((~oem_mst.servc_catgry.isin('AC','C','D','E','O','S','T')) & (oprnl_metrcs.ro_stats == 'CAN'), col('ro_count'))).alias('totl_bdyshp_ro_cncl_count')))
    
    dm_ser_203_answer_temp1 = (ser_203_tmp.join(ser_203_tmp_cncl.withColumnRenamed('ro_cancl_date', 'ro_date'),
    ['ro_date','parnt_grop','loctn_cd','pin_cd','varnt_cd','modl_cd','segmnt_cd','colr_cd'], 'left')
    .select(ser_203_tmp['*'], ser_203_tmp_cncl['ro_cancl_count'], ser_203_tmp_cncl['bdyshp_ro_cncl_count'], ser_203_tmp_cncl['totl_bdyshp_ro_cncl_count']))
    
    dm_ser_203_answer_temp2_df = (ser_203_tmp_cncl.join(ser_203_tmp.withColumnRenamed('ro_date', 'ro_cancl_date'), 
    ['ro_cancl_date','parnt_grop','loctn_cd','pin_cd','varnt_cd','modl_cd','segmnt_cd','colr_cd'], 'leftanti')
    .groupBy('ro_cancl_date', 'parnt_grop','loctn_cd','pin_cd','varnt_cd','modl_cd','segmnt_cd','colr_cd')
    .agg(sum('ro_cancl_count').alias('vcleftcnt_totl'), sum('bdyshp_ro_cncl_count').alias('vcleftcnt_bdyshp'),
    sum('totl_bdyshp_ro_cncl_count').alias('vcleftcnt_bdyshp_tot')))
    
    ser_203_kpi_df = (dm_ser_203_answer_temp1
    .select('ro_date', 'parnt_grop','loctn_cd','pin_cd','varnt_cd','modl_cd','segmnt_cd','colr_cd',
    'total_ro_count','bdyshp_ro_count','totl_bdyshp_ro_count','ro_cancl_count', 'bdyshp_ro_cncl_count', 'totl_bdyshp_ro_cncl_count',
    lit(None).alias('vcleftcnt_totl'),lit(None).alias('vcleftcnt_bdyshp'),lit(None).alias('vcleftcnt_bdyshp_tot'))
    .unionAll(dm_ser_203_answer_temp2_df
    .select('ro_cancl_date', 'parnt_grop','loctn_cd','pin_cd','varnt_cd','modl_cd','segmnt_cd','colr_cd',
    lit(None).alias('total_ro_count'),lit(None).alias('bdyshp_ro_count'),lit(None).alias('totl_bdyshp_ro_count'),
    lit(None).alias('ro_cancl_count'),lit(None).alias('bdyshp_ro_cncl_count'), lit(None).alias('totl_bdyshp_ro_cncl_count'),
    'vcleftcnt_totl', 'vcleftcnt_bdyshp', 'vcleftcnt_bdyshp_tot')))
    
    ser_203_kpi = (ser_203_kpi_df
    .withColumn('ser_10_kpi_total_ro', coalesce(col('total_ro_count'), lit(0)) - (coalesce(col('ro_cancl_count'), lit(0)) + coalesce(col('vcleftcnt_totl'), lit(0))))
    .withColumn('ser_203_kpi_bdyshp_ro', coalesce(col('bdyshp_ro_count'), lit(0)) - (coalesce(col('bdyshp_ro_cncl_count'), lit(0)) + coalesce(col('vcleftcnt_bdyshp'), lit(0))))
    .withColumn('ser_203_kpi_bdyshp_totl_ro', coalesce(col('totl_bdyshp_ro_count'), lit(0)) - (coalesce(col('totl_bdyshp_ro_cncl_count'), lit(0)) + coalesce(col('vcleftcnt_bdyshp_tot'), lit(0))))
    .groupBy('ro_date','parnt_grop','loctn_cd','pin_cd','varnt_cd','modl_cd','segmnt_cd','colr_cd')
    .agg(sum('ser_10_kpi_total_ro').alias('ser_10_kpi_total_ro'),
    sum('ser_203_kpi_bdyshp_ro').alias('ser_203_kpi_bdyshp_ro'),
    sum('ser_203_kpi_bdyshp_totl_ro').alias('ser_203_kpi_bdyshp_totl_ro'))
    .select(col('ro_date').alias('ser_203_ro_dt'),col('parnt_grop').alias('ser_203_prnt_gp'),col('loctn_cd').alias('ser_203_loct_cd')
    ,col('pin_cd').alias('ser_203_pn_cd'),col('varnt_cd').alias('ser_203_vrnt_cd'),col('modl_cd').alias('ser_203_mdl_cd')
    ,col('segmnt_cd').alias('ser_203_sgmnt_cd'),col('colr_cd').alias('ser_203_clr_cd'),
    'ser_10_kpi_total_ro','ser_203_kpi_bdyshp_ro','ser_203_kpi_bdyshp_totl_ro'))
    
    #SER-235 Calculation
    ser_235_kpi = (concern_df.join(cccf_df,(cccf_df.complnt_sorc==concern_df.sorc_cd),'left') \
    .filter((cccf_df.src_type == 'PRE_SAL') & ((concern_df.val_stats.isNull()) | (concern_df.val_stats != 'D')) & (cccf_df.escalated_flag == "YES") \
    & (concern_df.concrn_type == 'PSC') & (concern_df.delr_stats_prm_flag == 'Y') & (concern_df.delr_clos_val_date_flag == 'Y') \
    & (concern_df.delr_clos_reopn_date_flag == 'Y') & (concern_df.delr_stats_date_flag == 'Y'))\
    .groupBy('concrn_date', 'parnt_grop', 'loctn_cd', 'pin_cd','varnt_cd','modl_cd','segmnt_cd','colr_cd') \
    .agg(sum(concern_df.concern_count).alias('ser_235_esc_pre_sales_cnt')) \
    .select(concern_df.concrn_date.alias('ser_235_concrn_dt'), concern_df.parnt_grop.alias('ser_235_prnt_gp'),concern_df.loctn_cd.alias('ser_235_loct_cd'),concern_df.pin_cd.alias('ser_235_pn_cd'),concern_df.varnt_cd.alias('ser_235_vrnt_cd'),concern_df.modl_cd.alias('ser_235_mdl_cd'),concern_df.segmnt_cd.alias('ser_235_sgmnt_cd'),concern_df.colr_cd.alias('ser_235_clr_cd'),'ser_235_esc_pre_sales_cnt'))
    
    #SER-84 Calculation
    RO_HDR = spark.read.format('bigquery').option('table', f'{source}.mdp_ad_slv_bqd_services.dms_sv_ro_hdr').load().filter(col('mdp_activ_ind') == "Y")
    RO_HDR_HIST = spark.read.format('bigquery').option('table', f'{source}.mdp_ad_slv_bqd_services.dms_sv_ro_hdr_hist').load().filter((col('mdp_activ_ind') == "Y"))
    
    #spark.conf.set("spark.sql.legacy.timeParserPolicy","LEGACY")
        # wndw_ro_hst = Window.partitionBy('sv_ro_hdr_sk').orderBy(col('log_date').desc())
        # RO_HDR_HIST = RO_HDR_HIST.withColumn('ro_rank', row_number().over(wndw_ro_hst))
        # RO_HDR_HIST = RO_HDR_HIST.filter(RO_HDR_HIST.ro_rank==1)
    HIST=RO_HDR_HIST 
    SRH = RO_HDR
    hist_ro_df = HIST.alias("HIST").join(SRH.alias("SRH"),(col("HIST.sv_ro_hdr_sk") == col("SRH.sv_ro_hdr_sk")),"left") \
    .filter((HIST.ro_stats != 'BIL')& (HIST.log_date < SRH.closd_date)) \
    .select('HIST.*', row_number().over(Window.partitionBy(col("HIST.sv_ro_hdr_sk")).orderBy(col("HIST.log_date").desc())).alias("hist_cnt"))
    hist_ro_df = hist_ro_df.filter(col("hist_cnt") == 1)
    
    ser_84_stg_df = SRH.join(hist_ro_df, (SRH.sv_ro_hdr_sk == hist_ro_df.sv_ro_hdr_sk),"left") \
    .join(CM_VIN, (SRH.vin == CM_VIN.vin), 'left') \
    .join(ZAPO, ((CM_VIN.modl_cd == ZAPO.value) & (CM_VIN.colr_cd == ZAPO.colr_cd)), 'left') \
    .join(AD_AI_BRANCH, (SRH.parnt_grop == AD_AI_BRANCH.parnt_grop)&(SRH.loctn_cd == AD_AI_BRANCH.loctn_cd) & (ZAPO.division==AD_AI_BRANCH.prodct_divsn), 'left') \
    .withColumn("time_adh", when((SRH.vehcl_redy_date.between((from_unixtime(unix_timestamp(hist_ro_df.promsd_delvry_date) - (30*60), "YYYY-MM-dd HH:mm:ss")), hist_ro_df.promsd_delvry_date)) & ((unix_timestamp(hist_ro_df.log_date) - unix_timestamp(SRH.ro_date)) <= 120*60), lit('Y')).otherwise(lit("N"))) \
    .select(SRH.sv_ro_hdr_sk, SRH.parnt_grop, AD_AI_BRANCH.loctn_pin_cd.alias('pin_cd'),CM_VIN.varnt_cd, ZAPO.value, ZAPO.colr_cd, ZAPO.productsegmentcode.alias('segmnt_cd'), SRH.loctn_cd, SRH.ro_id, SRH.bill_date,SRH.servc_type.alias("service_type"), SRH.promsd_delvry_date.alias("promised_dt_time"), SRH.vehcl_redy_date.alias("ready_dt_time"),hist_ro_df.promsd_delvry_date, hist_ro_df.log_date, "time_adh") \
    .filter((SRH.ro_stats == 'BIL') & (~SRH.servc_type.isin('0','PRSL','ACC','ENR','SAC','SVC','BB','FC','PR','DSS','MHS' )))
    
    ser_84_df = ser_84_stg_df.groupby(ser_84_stg_df.time_adh,ser_84_stg_df.bill_date.cast('date').alias('bill_date'), ser_84_stg_df.parnt_grop, ser_84_stg_df.loctn_cd, ser_84_stg_df.pin_cd, ser_84_stg_df.varnt_cd, ser_84_stg_df.value, ser_84_stg_df.segmnt_cd, ser_84_stg_df.colr_cd) \
    .agg(countDistinct(ser_84_stg_df.sv_ro_hdr_sk).alias("ser_84_num")) \
    .select(ser_84_stg_df.time_adh,col('bill_date'), ser_84_stg_df.parnt_grop, ser_84_stg_df.loctn_cd, ser_84_stg_df.pin_cd, ser_84_stg_df.varnt_cd, ser_84_stg_df.value, ser_84_stg_df.segmnt_cd, ser_84_stg_df.colr_cd, "ser_84_num")
    
    ser_84_kpi = ser_84_df.groupby(ser_84_df.bill_date, ser_84_df.parnt_grop, ser_84_df.loctn_cd, ser_84_df.pin_cd, ser_84_df.varnt_cd, ser_84_df.value, ser_84_df.segmnt_cd, ser_84_df.colr_cd) \
    .agg(sum(when(ser_84_df.time_adh == "Y",ser_84_df.ser_84_num)).alias("ser_84_num"),sum(ser_84_df.ser_84_num).alias("ser_84_dnum")) \
    .select(ser_84_df.bill_date.alias('ser_84_bill_dt'), ser_84_df.parnt_grop.alias('ser_84_prnt_gp'), ser_84_df.loctn_cd.alias('ser_84_loct_cd'), ser_84_df.pin_cd.alias('ser_84_pn_cd'), ser_84_df.varnt_cd.alias('ser_84_vrnt_cd'), ser_84_df.value.alias('ser_84_mdl_cd'), ser_84_df.segmnt_cd.alias('ser_84_sgmnt_cd'), ser_84_df.colr_cd.alias('ser_84_clr_cd'), 'ser_84_num', 'ser_84_dnum')
    
    #ser_84_kpi = ser_84_df.withColumn("ser_84_bill_dt",to_date(col("ser_84_bill_dt")))
    #SER-82 Calculation
    window_spec = Window.partitionBy("HIST.sv_ro_hdr_sk").orderBy(desc("HIST.LOG_DATE"))
    
    hist_df = RO_HDR_HIST
    ro_df = RO_HDR
    srh_df = RO_HDR
    
    hs_df = HIST.alias("HIST").join(SRH.alias("SRH"),(col("HIST.sv_ro_hdr_sk") == col("SRH.sv_ro_hdr_sk")),"left") \
    .filter((HIST.ro_stats != 'BIL')& (HIST.log_date < SRH.closd_date)) \
    .select('HIST.*', row_number().over(Window.partitionBy(col("HIST.sv_ro_hdr_sk")).orderBy(col("HIST.log_date").desc())).alias("hist_cnt"))
    hs_df = hs_df.filter(col("hist_cnt") == 1)
    
    b_df = srh_df.alias("SRH") \
        .join(hs_df.alias("HS"), col("SRH.sv_ro_hdr_sk") == col("HS.sv_ro_hdr_sk"), "left") \
        .filter((col("SRH.RO_STATS") == 'BIL') &
                (~col("SRH.SERVC_TYPE").isin('0', 'PRSL', 'ACC', 'ENR', 'SAC', 'SVC', 'BB', 'FC', 'PR', 'DSS', 'MHS'))) \
        .select(
            "SRH.sv_ro_hdr_sk",
            "SRH.ro_date",
            "SRH.bill_date",
            "HS.LOG_DATE",
            "SRH.parnt_grop",
            "SRH.loctn_cd",
            "SRH.vin",
            when(col("SRH.PRE_INV_TOTL_AMNT_WOT") == 0,
                coalesce(col("SRH.PRE_INV_PART_AMNT_WOT"), lit(0)) +
                coalesce(col("SRH.PRE_INV_LABR_AMNT_WOT"), lit(0))
                ).otherwise(col("SRH.PRE_INV_TOTL_AMNT_WOT")).alias("BILL_AMOUNT"),
            coalesce("HS.REVSD_QUOTN_AMNT", lit(0)).alias("ESTIMATED_AMOUNT"),
            (when(col("SRH.PRE_INV_TOTL_AMNT_WOT") == 0,
                    coalesce(col("SRH.PRE_INV_PART_AMNT_WOT"), lit(0)) +
                    coalesce(col("SRH.PRE_INV_LABR_AMNT_WOT"), lit(0))
                    ).otherwise(col("SRH.PRE_INV_TOTL_AMNT_WOT")) -
            coalesce("HS.REVSD_QUOTN_AMNT", lit(0))).alias("DIFF_AMOUNT")
        )
    
    
    result_df = b_df.withColumn("DATE_DIFF", (unix_timestamp(b_df.LOG_DATE) - unix_timestamp(b_df.ro_date))) \
        .withColumn("ce_adhere",
            when((coalesce(col("BILL_AMOUNT"), lit(0)) > 0) &
                    (coalesce(col("ESTIMATED_AMOUNT"), lit(0)) > 0) &
                    ((col("DIFF_AMOUNT").cast("double")/col("ESTIMATED_AMOUNT").cast("double")*100).cast("decimal(38,10)")).between(-5.00000000,5.00000000) &
                    (col("DATE_DIFF") <= 7200), 'Y')
            .otherwise(when((coalesce(col("BILL_AMOUNT"), lit(0)) == 0) &
                            (coalesce(col("ESTIMATED_AMOUNT"), lit(0)) > 0) &
                            (col("DATE_DIFF") <= 7200), 'N')
            .otherwise(when((coalesce(col("BILL_AMOUNT"), lit(0)) > 0) &
                            (coalesce(col("ESTIMATED_AMOUNT"), lit(0)) == 0) &
                            (col("DATE_DIFF") <= 7200), 'N')
            .otherwise(when((coalesce(col("BILL_AMOUNT"), lit(0)) == 0) &
                            (coalesce(col("ESTIMATED_AMOUNT"), lit(0)) == 0) &
                            (col("DATE_DIFF") <= 7200), 'Y')
            .otherwise('N')))))
    
    ser82_df = result_df.join(CM_VIN, (result_df.vin == CM_VIN.vin), 'left') \
    .join(ZAPO, ((CM_VIN.modl_cd == ZAPO.value) & (CM_VIN.colr_cd == ZAPO.colr_cd)), 'left') \
    .join(AD_AI_BRANCH, (result_df.parnt_grop == AD_AI_BRANCH.parnt_grop)&(result_df.loctn_cd == AD_AI_BRANCH.loctn_cd) & (ZAPO.division==AD_AI_BRANCH.prodct_divsn), 'left') \
    .select(result_df.sv_ro_hdr_sk,result_df.parnt_grop, AD_AI_BRANCH.loctn_pin_cd.alias('pin_cd'),CM_VIN.varnt_cd, ZAPO.value,CM_VIN.modl_cd, ZAPO.colr_cd, ZAPO.productsegmentcode.alias('segmnt_cd'), result_df.loctn_cd,result_df.bill_date, "ce_adhere")
    
    ser82_df = ser82_df.groupBy(ser82_df.parnt_grop, ser82_df.pin_cd,ser82_df.varnt_cd, ser82_df.value, ser82_df.colr_cd, ser82_df.segmnt_cd, ser82_df.loctn_cd,ser82_df.bill_date.cast('date').alias('bill_date'),ser82_df.ce_adhere)\
    .agg(countDistinct(ser82_df.sv_ro_hdr_sk).alias("ser82_val"))
    
    ser_82_kpi = ser82_df.groupby(ser82_df.bill_date, ser82_df.parnt_grop, ser82_df.loctn_cd, ser82_df.pin_cd, ser82_df.varnt_cd, ser82_df.value, ser82_df.segmnt_cd, ser82_df.colr_cd) \
    .agg(sum(when(ser82_df.ce_adhere == "Y",ser82_df.ser82_val)).alias("ser_82_num"),sum(ser82_df.ser82_val).alias("ser_82_dnum")) \
    .select(ser82_df.bill_date.alias('ser82_bill_dt'), ser82_df.parnt_grop.alias('ser82_prnt_gp'), ser82_df.loctn_cd.alias('ser82_loct_cd'), ser82_df.pin_cd.alias('ser82_pn_cd'), ser82_df.varnt_cd.alias('ser82_vrnt_cd'), ser82_df.value.alias('ser82_mdl_cd'), ser82_df.segmnt_cd.alias('ser82_sgmnt_cd'), ser82_df.colr_cd.alias('ser82_clr_cd'), 'ser_82_num', 'ser_82_dnum')
    
    #ser_82_kpi = ser82_df.withColumn("ser82_bill_dt",to_date(col("ser82_bill_dt")))
    #oprnl_metrcs_new = oprnl_metrcs_rocancl.unionAll(oprnl_metrcs_bill).unionAll(oprnl_metrcs_cmplnt).unionAll(oprnl_metrcs_cmplnt_closd).unionAll(bdy_repr_mtrcs_doc).unionAll(labour_revenue_doc).unionAll(parts_revenue_doc).unionAll(concern_df_cncrndt).unionAll(SER_84_stg_billdt).distinct()
    #oprnl_metrcs_new = oprnl_metrcs_rocancl.unionAll(oprnl_metrcs_bill).unionAll(oprnl_metrcs_cmplnt).unionAll(oprnl_metrcs_cmplnt_closd).unionAll(bdy_repr_mtrcs_doc).unionAll(labour_revenue_doc).unionAll(parts_revenue_doc).unionAll(concern_df_cncrndt).distinct()
    ser82_cuts = ser_82_kpi.select(ser_82_kpi.ser82_bill_dt,ser_82_kpi.ser82_prnt_gp,ser_82_kpi.ser82_loct_cd,ser_82_kpi.ser82_pn_cd,ser_82_kpi.ser82_vrnt_cd,ser_82_kpi.ser82_mdl_cd,ser_82_kpi.ser82_sgmnt_cd,ser_82_kpi.ser82_clr_cd)
    ser84_cuts = ser_84_kpi.select(ser_84_kpi.ser_84_bill_dt,ser_84_kpi.ser_84_prnt_gp,ser_84_kpi.ser_84_loct_cd,ser_84_kpi.ser_84_pn_cd,ser_84_kpi.ser_84_vrnt_cd,ser_84_kpi.ser_84_mdl_cd,ser_84_kpi.ser_84_sgmnt_cd,ser_84_kpi.ser_84_clr_cd)
    
    oprnl_metrcs_new = oprnl_metrcs_rocancl.unionAll(oprnl_metrcs_bill).unionAll(oprnl_metrcs_cmplnt).unionAll(oprnl_metrcs_cmplnt_closd).unionAll(concern_df_cncrndt).unionAll(ser82_cuts).unionAll(ser84_cuts).distinct()
    
    # Deriving final df
    final_df = oprnl_metrcs_new.join(ser_64_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_64_kpi.ser_64_ro_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_64_kpi.ser_64_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_64_kpi.ser_64_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_64_kpi.ser_64_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_64_kpi.ser_64_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_64_kpi.ser_64_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_64_kpi.ser_64_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_64_kpi.ser_64_clr_cd, lit('NA'))), 'left') \
    .join(ser_66_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_66_kpi.ser_66_ro_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_66_kpi.ser_66_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_66_kpi.ser_66_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_66_kpi.ser_66_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_66_kpi.ser_66_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_66_kpi.ser_66_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_66_kpi.ser_66_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_66_kpi.ser_66_clr_cd, lit('NA'))), 'left') \
    .join(ser_51_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_51_kpi.ser_51_ro_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_51_kpi.ser_51_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_51_kpi.ser_51_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_51_kpi.ser_51_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_51_kpi.ser_51_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_51_kpi.ser_51_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_51_kpi.ser_51_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_51_kpi.ser_51_clr_cd, lit('NA'))), 'left') \
    .join(ser_123_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_123_kpi.ser_123_bill_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_123_kpi.ser_123_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_123_kpi.ser_123_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_123_kpi.ser_123_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_123_kpi.ser_123_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_123_kpi.ser_123_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_123_kpi.ser_123_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_123_kpi.ser_123_clr_cd, lit('NA'))), 'left') \
    .join(ser_124_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_124_kpi.ser_124_bill_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_124_kpi.ser_124_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_124_kpi.ser_124_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_124_kpi.ser_124_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_124_kpi.ser_124_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_124_kpi.ser_124_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_124_kpi.ser_124_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_124_kpi.ser_124_clr_cd, lit('NA'))), 'left') \
    .join(ser_125_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_125_kpi.ser_125_ro_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_125_kpi.ser_125_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_125_kpi.ser_125_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_125_kpi.ser_125_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_125_kpi.ser_125_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_125_kpi.ser_125_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_125_kpi.ser_125_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_125_kpi.ser_125_clr_cd, lit('NA'))), 'left') \
    .join(ser_126_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_126_kpi.ser_126_ro_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_126_kpi.ser_126_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_126_kpi.ser_126_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_126_kpi.ser_126_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_126_kpi.ser_126_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_126_kpi.ser_126_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_126_kpi.ser_126_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_126_kpi.ser_126_clr_cd, lit('NA'))), 'left') \
    .join(ser_147_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_147_kpi.ser_147_ro_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_147_kpi.ser_147_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_147_kpi.ser_147_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_147_kpi.ser_147_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_147_kpi.ser_147_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_147_kpi.ser_147_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_147_kpi.ser_147_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_147_kpi.ser_147_clr_cd, lit('NA'))), 'left') \
    .join(ser_53_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_53_kpi.ser_53_bill_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_53_kpi.ser_53_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_53_kpi.ser_53_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_53_kpi.ser_53_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_53_kpi.ser_53_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_53_kpi.ser_53_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_53_kpi.ser_53_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_53_kpi.ser_53_clr_cd, lit('NA'))), 'left') \
    .join(ser_47_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_47_kpi.ser_47_bill_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_47_kpi.ser_47_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_47_kpi.ser_47_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_47_kpi.ser_47_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_47_kpi.ser_47_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_47_kpi.ser_47_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_47_kpi.ser_47_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_47_kpi.ser_47_clr_cd, lit('NA'))), 'left') \
    .join(ser_54_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_54_kpi.ser_54_ro_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_54_kpi.ser_54_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_54_kpi.ser_54_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_54_kpi.ser_54_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_54_kpi.ser_54_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_54_kpi.ser_54_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_54_kpi.ser_54_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_54_kpi.ser_54_clr_cd, lit('NA'))), 'left') \
    .join(ser_12_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_12_kpi.ser_12_ro_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_12_kpi.ser_12_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_12_kpi.ser_12_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_12_kpi.ser_12_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_12_kpi.ser_12_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_12_kpi.ser_12_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_12_kpi.ser_12_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_12_kpi.ser_12_clr_cd, lit('NA'))), 'left') \
    .join(ser_133_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_133_kpi.ser_133_bill_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_133_kpi.ser_133_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_133_kpi.ser_133_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_133_kpi.ser_133_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_133_kpi.ser_133_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_133_kpi.ser_133_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_133_kpi.ser_133_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_133_kpi.ser_133_clr_cd, lit('NA'))), 'left') \
    .join(ser_67_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_67_kpi.ser_67_bill_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_67_kpi.ser_67_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_67_kpi.ser_67_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_67_kpi.ser_67_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_67_kpi.ser_67_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_67_kpi.ser_67_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_67_kpi.ser_67_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_67_kpi.ser_67_clr_cd, lit('NA'))), 'left') \
    .join(ser_149_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_149_kpi.ser_149_ro_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_149_kpi.ser_149_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_149_kpi.ser_149_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_149_kpi.ser_149_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_149_kpi.ser_149_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_149_kpi.ser_149_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_149_kpi.ser_149_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_149_kpi.ser_149_clr_cd, lit('NA'))), 'left') \
    .join(ser_146_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_146_kpi.ser_146_ro_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_146_kpi.ser_146_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_146_kpi.ser_146_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_146_kpi.ser_146_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_146_kpi.ser_146_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_146_kpi.ser_146_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_146_kpi.ser_146_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_146_kpi.ser_146_clr_cd, lit('NA'))), 'left') \
    .join(ser_106_kpi_num, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_106_kpi_num.ser_106_complnt_date, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_106_kpi_num.ser_106_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_106_kpi_num.ser_106_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_106_kpi_num.ser_106_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_106_kpi_num.ser_106_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_106_kpi_num.ser_106_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_106_kpi_num.ser_106_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_106_kpi_num.ser_106_clr_cd, lit('NA'))), 'left') \
    .join(ser_106_kpi_dino, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_106_kpi_dino.ser_106_ro_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_106_kpi_dino.ser_106_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_106_kpi_dino.ser_106_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_106_kpi_dino.ser_106_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_106_kpi_dino.ser_106_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_106_kpi_dino.ser_106_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_106_kpi_dino.ser_106_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_106_kpi_dino.ser_106_clr_cd, lit('NA'))), 'left') \
    .join(ser_24_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_24_kpi.ser_24_closd_date, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_24_kpi.ser_24_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_24_kpi.ser_24_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_24_kpi.ser_24_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_24_kpi.ser_24_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_24_kpi.ser_24_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_24_kpi.ser_24_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_24_kpi.ser_24_clr_cd, lit('NA'))), 'left') \
    .join(ser_19_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_19_kpi.ser_19_closd_date, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_19_kpi.ser_19_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_19_kpi.ser_19_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_19_kpi.ser_19_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_19_kpi.ser_19_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_19_kpi.ser_19_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_19_kpi.ser_19_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_19_kpi.ser_19_clr_cd, lit('NA'))), 'left') \
    .join(ser_203_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_203_kpi.ser_203_ro_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_203_kpi.ser_203_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_203_kpi.ser_203_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_203_kpi.ser_203_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_203_kpi.ser_203_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_203_kpi.ser_203_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_203_kpi.ser_203_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_203_kpi.ser_203_clr_cd, lit('NA'))), 'left') \
    .join(ser_235_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_235_kpi.ser_235_concrn_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_235_kpi.ser_235_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_235_kpi.ser_235_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_235_kpi.ser_235_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_235_kpi.ser_235_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_235_kpi.ser_235_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_235_kpi.ser_235_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_235_kpi.ser_235_clr_cd, lit('NA'))), 'left') \
    .join(ser_84_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_84_kpi.ser_84_bill_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_84_kpi.ser_84_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_84_kpi.ser_84_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_84_kpi.ser_84_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_84_kpi.ser_84_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_84_kpi.ser_84_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_84_kpi.ser_84_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_84_kpi.ser_84_clr_cd, lit('NA'))), 'left') \
    .join(ser_82_kpi, (coalesce(oprnl_metrcs_new.ro_date, lit('NA')) == coalesce(ser_82_kpi.ser82_bill_dt, lit('NA'))) & (coalesce(oprnl_metrcs_new.parnt_grop, lit('NA')) == coalesce(ser_82_kpi.ser82_prnt_gp, lit('NA'))) & (coalesce(oprnl_metrcs_new.loctn_cd, lit('NA')) == coalesce(ser_82_kpi.ser82_loct_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.pin_cd, lit('NA')) == coalesce(ser_82_kpi.ser82_pn_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.varnt_cd, lit('NA')) == coalesce(ser_82_kpi.ser82_vrnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.modl_cd, lit('NA')) == coalesce(ser_82_kpi.ser82_mdl_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.segmnt_cd, lit('NA')) == coalesce(ser_82_kpi.ser82_sgmnt_cd, lit('NA'))) & (coalesce(oprnl_metrcs_new.colr_cd, lit('NA')) == coalesce(ser_82_kpi.ser82_clr_cd, lit('NA'))), 'left') \
    .select(oprnl_metrcs_new.ro_date,oprnl_metrcs_new.parnt_grop,oprnl_metrcs_new.loctn_cd,oprnl_metrcs_new.pin_cd ,oprnl_metrcs_new.varnt_cd, oprnl_metrcs_new.modl_cd ,oprnl_metrcs_new.segmnt_cd ,oprnl_metrcs_new.colr_cd, ser_47_kpi.ser_47_kpi_body_repair_ro, ser_123_kpi.ser_123_kpi_free_ser_ro, ser_124_kpi.ser_124_kpi_pd_ser_ro,ser_125_kpi.ser_125_kpi_rpr_ro, ser_126_kpi.ser_126_kpi_pd_ser_ro.alias('ser_126_kpi_free_mnt_serv_ro'),ser_147_kpi.ser_147_kpi_rpr_ro.alias('ser_147_kpi_campn_ro'), ser_53_kpi.ser_53_kpi_rr_ro,ser_54_kpi.ser_54_kpi_ser_actn_ro ,ser_51_kpi.ser_51_kpi_mechanical_ro,ser_64_kpi.ser_64_kpi_workshop_ro, ser_66_kpi.ser_66_kpi_workshop_ro, ser_12_kpi.ser_12_denominator, ser_12_kpi.ser_12_numerator, ser_133_kpi.ser_133_kpi_billed_ro , ser_67_kpi.ser_67_kpi_digital_ro_numerator, ser_67_kpi.ser_67_kpi_digital_ro_denominator, ser_149_kpi.ser_149_kpi_free_maintenance, ser_146_kpi.ser_146_kpi_free_service, ser_106_kpi_num.ser_106_numerator , ser_106_kpi_dino.ser_106_kpi_denominator , ser_24_kpi.ser_24_kpi_numerator , ser_24_kpi.ser_24_kpi_denominator , ser_19_kpi.ser_19_kpi_numerator, ser_19_kpi.ser_19_kpi_denominator, ser_203_kpi.ser_10_kpi_total_ro, ser_203_kpi.ser_203_kpi_bdyshp_ro, ser_203_kpi.ser_203_kpi_bdyshp_totl_ro, ser_235_kpi.ser_235_esc_pre_sales_cnt, ser_106_kpi_num.ser_236_esc_sales_cnt, ser_82_kpi.ser_82_num.alias('ser_82_cea_num'), ser_82_kpi.ser_82_dnum.alias('ser_82_total_ro'), ser_84_kpi.ser_84_num.alias('ser_84_tea_num'), ser_84_kpi.ser_84_dnum.alias('ser_84_total_ro')).distinct()
    
    final_df = final_df.alias('final').join(ZAPO.alias('zapo_cat'), ((trim(col('final.modl_cd')) == trim(col('zapo_cat.value'))) & (col('final.colr_cd') == col('zapo_cat.colr_cd'))), 'left')\
    .join(AD_AI_BRANCH.alias('ai_brnch'), ((col('final.parnt_grop') == col('ai_brnch.parnt_grop')) & (col('final.loctn_cd') == col('ai_brnch.loctn_cd')) & (col('zapo_cat.division')==col('ai_brnch.prodct_divsn'))), 'left')\
    .join(CM_PIN.alias('pin'), (col('ai_brnch.loctn_pin_cd') == col('pin.pin_cd')), 'left')\
    .filter(col('ro_date').isNotNull())\
    .withColumn('segment_classification', when(upper(col('zapo_cat.productsegmentcode')) == 'PERSONAL', 'PV')
    .when(upper(col('zapo_cat.productsegmentcode')).isin('PROSPER', 'COMMERCIAL'), 'CV').otherwise(col('zapo_cat.productsegmentcode')) )\
    .withColumn('engine_classification', when(upper(col('zapo_cat.fuel')) == 'ELECTR', 'EV').otherwise(lit('ICE')))\
    .withColumn('ro_date', to_date(col('ro_date')))\
    .select('ro_date', coalesce(col('ai_brnch.zone_name'),lit("N/A")).alias('zone_office'), coalesce(col('ai_brnch.area_name'),lit("N/A")).alias('area_office'),coalesce(col('ai_brnch.loctn_name'),lit("N/A")).alias('loctn_name'), \
    coalesce(col('ai_brnch.delr_cd'),lit("N/A")).alias('delr_cd'), coalesce(col('ai_brnch.delr_name'),lit("N/A")).alias('delr_name'), coalesce(col('ai_brnch.delr_type'),lit("N/A")).alias('delr_type'), col('pin.stat_desc'), col('pin.city_name'), \
    col('pin.pin_cd'), coalesce(col('ai_brnch.rccm'),lit("N/A")).alias('rccm_cd'),coalesce(col('ai_brnch.rccm_name'),lit("N/A")).alias('rccm_name'), coalesce(col('ai_brnch.srv_engnr'),lit("N/A")).alias('accm_cd'),coalesce(col('ai_brnch.ccm_name'),lit("N/A")).alias('accm_name'), 'segment_classification', 'engine_classification', 'zapo_cat.*', \
    *[col(f'final.{cols}') for cols in final_df.columns if cols not in ('ro_date','pin_cd','varnt_cd','segmnt_cd','colr_cd')])
    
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