# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "828e4ee6-6d11-4ce7-91aa-4c288402cfaf",
# META       "default_lakehouse_name": "Hospital_LH",
# META       "default_lakehouse_workspace_id": "a601ddab-5e9a-486e-98f7-41ee414279f4",
# META       "known_lakehouses": [
# META         {
# META           "id": "828e4ee6-6d11-4ce7-91aa-4c288402cfaf"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql.functions import *
from pyspark.sql.types import *
import notebookutils.notebook
import uuid
import traceback
import re


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_addmin = spark.sql("select *from Hospital_LH.Bronze.admissions")
df_bills = spark.sql("select * from Hospital_LH.Bronze.bills")
df_doctor  = spark.sql("select * from Hospital_LH.Bronze.doctors")
df_patient = spark.sql("SELECT * from Hospital_LH.Bronze.patients")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

run_id = str(uuid.uuid4())
print(f"{run_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql(f"""
CREATE TABLE if NOT EXISTS control.watermark (
    run_id string,
    table_name string,
    last_watermark TIMESTAMP,
    updated_at TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql(f"""
MERGE into control.watermark as t
USING(select '{run_id}' as run_id, 'admission' as table_name, '1900-01-01 00:00:00' as last_watermark, CURRENT_TIMESTAMP() as updated_at
union all 
select '{run_id}', 'bills', '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
union all 
select '{run_id}', 'doctors', '1900-01-01 00:00:00', CURRENT_TIMESTAMP() 
union all 
select '{run_id}', 'patient', '1900-01-01 00:00:00', CURRENT_TIMESTAMP()) as s
on t.table_name  = s.table_name
when not MATCHED THEN
INSERT (run_id, table_name, last_watermark, updated_at) values(s.run_id, s.table_name, s.last_watermark, s.updated_at)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

wt = spark.sql("""
select * from control.watermark
""")
display(wt)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE TABLE if NOT EXISTS control.audit_log(
    run_id string, 
    table_name string,
    load_type string,
    source_count int,
    status string,
    updated_at TIMESTAMP

)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE TABLE if NOT EXISTS control.error_log(
    run_id string,
    table_name string,
    error_type string,
    error_message string,
    error_time TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE TABLE if NOT EXISTS control.notification_log(
    run_id string,
    table_name string,
    notification_type string,
    notification_message string,
    notification_time string 
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE table if NOT EXISTS control.pipeline_log(
    run_id string,
    table_name string,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    status string
    
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE table if NOT EXISTS control.dq_log(
    run_id string,
    table_name string,
    source_count BIGINT,
    valid_count BIGINT,
    invalid_count BIGINT,
    dq_score DECIMAL(12,2),
    invalid_score DECIMAL(12,2),
    status string,
    dq_time TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dq_rules = {
    'admission':(col('admissionid').isNotNull() &
                 col('patientid').isNotNull()),
    'bills': (col('billid').isNotNull() &
                 (col('totalamount')>=0) &
                (col('discount')>=0) &
                (col('insurancepaid')>=0)),
    'doctors' : (col('doctorid').isNotNull()  &
                 (col('fee')>=0)),
    'patient': (col('patientid').isNotNull())

}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

table_config = [
    {
        'table_name':'admission',
        'df':df_addmin,
        'save':'Tables/silver/dim_admission',
        'inc_col':'modifieddate'
    },
    {
        'table_name':'bills',
        'df':df_bills,
        'save':'Tables/silver/fact_bills',
        'inc_col':'modifieddate'
    },
    {
        'table_name':'doctors',
        'df':df_doctor,
        'save':'Tables/silver/dim_doctor',
        'inc_col':'modifieddate'
    },
    {
        'table_name':'patient',
        'df':df_patient,
        'save':'Tables/silver/dim_patient',
        'inc_col':'modifieddate'
    }
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql(f"""
insert into control.pipeline_log values(
    '{run_id}',
    'FUll Load',
    CURRENT_TIMESTAMP(),
    Null,
    'Running'
)
""")


print(f"Loop Starting..")
try:

    for table in table_config:
        table_name = table['table_name']
        df = table['df']
        save = table['save']
        inc_col = table['inc_col']
        print(f"=="*28)
        print(f"Step1: Processing Table: {table_name}")
        clean_df = df.toDF(*[re.sub(r'[^A-Za-z]','',col).lower() for col in df.columns])
        print(f"Step1.1: Extracting the watermark date..")
        wt = spark.sql(f"""
        select last_watermark from control.watermark where table_name = '{table_name}'
        """)
        if wt.count() > 0 :
            last_date = wt.collect()[0][0]
            print(f"Last Watermark date: {last_date}")
            incremental_df = clean_df.filter(col(inc_col)>lit(last_date))
        else:
            print(f"No watermark found for Table Name: {table_name}")
            incremental_df = clean_df
        source_count = incremental_df.count()
        if source_count > 0:
            print(f"New Rows Found..for Table Name: {table_name}")
        else:
            print(f"No Rows Found..for Table Name: {table_name} Skipping..!!")
            continue
    #Data Standardization....
        print(f"Step2:Data Standardization Started.....!")
        if table_name == 'admission':
            incremental_df = incremental_df.withColumn('admitdate', coalesce(to_date(col('admitdate'),"yyyy-MM-dd"),
                                        to_date(col('admitdate'),"yyyy/MM/dd"),
                                        to_date(col('admitdate'),"yyyyMMdd"),
                                        to_date(col('admitdate'),"dd-MM-yyyy")))\
                                .withColumn('dischargedate', coalesce(to_date(col('dischargedate'),"yyyy-MM-dd"),
                                                            to_date(col('dischargedate'),'yyyy/MM/dd'),
                                                            to_date(col('dischargedate'),'yyyyMMdd'),
                                                            to_date(col('dischargedate'),"dd-MM-yyyy"),
                                                            to_date(col('dischargedate'),'dd-MMM-yyyy')))\
                                .withColumn('wardtype', initcap(lower(col('wardtype'))))\
                                .withColumn('diagnosis', initcap(lower(trim(regexp_replace(col('diagnosis'),r"[\{\}\[\]]","")))))\
                                .withColumn('admissionid', col('admissionid').cast(IntegerType()))
        elif table_name == 'bills':
            incremental_df =incremental_df.withColumn('billdate', coalesce(to_date(col('billdate'),"yyyy-MM-dd"),
                                                    to_date(col('billdate'),"yyyy/MM/dd"),
                                                    to_date(col('billdate'),"dd-MMM-yyyy"),
                                                    to_date(col('billdate'),"DD-MM-yyyy"),
                                                    to_date(col('billdate'),"yyyyMMdd"),
                                                    to_date(col('billdate'),"dd/MM/yyyy")))\
                                .withColumn('totalamount', col('totalamount').cast(DecimalType()))\
                                .withColumn('discount', regexp_replace(col('discount'),r"[^0-9.]","").cast(DecimalType(18,2)))\
                                .withColumn('paystatus', initcap(lower(col('paystatus'))))  
        elif table_name == 'doctors':
            incremental_df = incremental_df.withColumn('doctorname', regexp_replace(col('doctorname'),' ',''))\
                                .withColumn('speciality', initcap(lower(col('speciality'))))\
                                .withColumn('fee', regexp_replace(col('fee'),f'[^0-9. ]','').cast(DecimalType(18,2)))\
                                .withColumn('doctorid', col('doctorid').cast(IntegerType()))
        elif table_name == 'patient':
            incremental_df = incremental_df.withColumn('patientname', initcap(regexp_replace(col('patientname'),f'[^A-Za-z]','')))\
                                .withColumn('dob', coalesce(to_date(col('dob'),'yyyy-MM-dd'),
                                                            to_date(col('dob'),'yyyy-MMM-dd'),
                                                            to_date(col('dob'),'dd/MMM/yyyy'),
                                                            to_date(col('dob'),'yyyyMMdd'),
                                                            to_date(col('dob'),'dd-MM-yyyy'),
                                                            to_date(col('dob'),'dd/MM/yyyy')))\
                                .withColumn('gender', when(lower(trim(col('gender')))=='f','Female')
                                                        .when(lower(trim(col('gender')))=='m','Male').otherwise(initcap(col('gender'))))\
                                .withColumn('city', initcap(lower(col('city'))))\
                                .withColumn('insurer',initcap(regexp_replace(col('insurer'),r'[^A-Za-z]','')) )
        print(f"Data Standardization successfully Completed....")
        #DQ Profiling
        print(f"Step3: Data Profiling and D-Score Initiated...")
        dq_conditions = dq_rules.get(table_name)
        valid_df = incremental_df.filter(dq_conditions)
        invalid_df = incremental_df.filter(~dq_conditions)
        valid_count = valid_df.count()
        invalid_count = invalid_df.count()
        dq_score =  float("{:.2f}".format((valid_count/source_count)*100))
        invalid_score = float("{:.2f}".format((invalid_count/source_count)*100))
        print(f"Valid Rows: {valid_count}")
        print(f"Invalid Rows: {invalid_count}")
        print(f"DQ Score: {dq_score}")
        print(f"Invalid Score: {invalid_score}")
        print(f"Step3.1: Data Profilling Successfully Completed.. for :{table_name}")
        #Sending Valid and invalid Df to their locations
        quarantine_df = invalid_df.withColumn('table_name', lit(table_name))\
                            .withColumn('reason', lit('DQ_Rules_Not_Met'))\
                            .withColumn('quarantine_time', current_timestamp())\
                            .withColumn('invalid_rows', lit(invalid_count))
        print(f"Step4: Quarantine Table Created Successfully....!")
        quarantine_df.write.format('delta').mode('append').option('mergeSchema','true').save('Tables/control/quarantine_df')
        print(f"Step4.1: Quarantine Table Save Successfully...!")
        print(f"Step5: Notification table Initiated...")
        spark.sql(f"""
        insert into control.notification_log values(
            '{run_id}',
            '{table_name}',
            'Warning',
            '{table_name}:Quarantine Check once',
            current_timestamp()
        )

        """)
        print(f"Notification table sent for Quarantine rows...")
        print(f"Step6: DQ Table Initiated...")
        spark.sql(f"""
        insert into control.dq_log values(
            '{run_id}',
            '{table_name}',
            {source_count},
            {valid_count},
            {invalid_count},
            {dq_score},
            {invalid_score},
            'Success',
            CURRENT_TIMESTAMP()
        )
        """)
        print(f"DQ Table completed Successfully...!")
        print(f"Valid DF inititated...")
        valid_df.write.format('delta').mode('append').option('mergeSchema','true').save(save)
        print(f"Step:7 Valid DF Save Successfully....")
        spark.sql(f"""
        insert into control.audit_log values(
            '{run_id}',
            '{table_name}',
            'FUll Load',
            {source_count},
            'Success',
            CURRENT_TIMESTAMP()
        )
        """)
        print(f"Audit Logs Completed for :{table_name} Successfully...")
        print(f'Current Watermark Date Extraction Initiated...')
        c_wt = incremental_df.agg(max(col(inc_col)))
        c_wtt = c_wt.collect()[0][0]
        print(f"Current Watermark Column : {c_wtt}")
        print(f"Watermark Table Initiated..for: {table_name}: updating latest Date")
        spark.sql(f"""
            update control.watermark
            set last_watermark = TIMESTAMP('{c_wtt}')
            where table_name = '{table_name}'
        """)
        print(f"WaterMark table Updated Successfully...")
except Exception as e:
    print("=" * 28)
    print("Error Occurred..")

    import traceback
    traceback.print_exc()

    error_message = str(e).replace("'", "''").replace("\n", " ")
    error_type = type(e).__name__

    print(f"Error message: {error_message}")
    print(f"Error Message Type: {error_type}")
    print(f"Audit Log Initiated for Error Table: {table_name}")

    spark.sql(f"""
        INSERT INTO control.audit_log VALUES(
            '{run_id}',
            '{table_name}',
            'Full Load',
            0,
            'Failed',
            CURRENT_TIMESTAMP()
        )
        """)

    print("Audit Log Completed Successfully..")
    print("Error Logs Initiated...")

    spark.sql(f"""
         INSERT INTO control.error_log VALUES(
                '{run_id}',
                '{table_name}',
                '{error_type}',
                '{error_message}',
                CURRENT_TIMESTAMP()
            )
    """)
    print("Error Log Completed Successfully..")
    



spark.sql(f"""
update control.pipeline_log 
set end_time = CURRENT_TIMESTAMP(),
    status = 'Success'
    where run_id = '{run_id}'
""")
print(f"Pipeline Completed Successfully...Thank you...!!!")








# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": false,
# META   "editable": true
# META }

# CELL ********************

import re
from pyspark.sql.functions import (
    col, lit, coalesce, to_date, initcap, lower, trim,
    regexp_replace, when, current_timestamp, max as spark_max
)
from pyspark.sql.types import IntegerType, DecimalType

print("Loop Starting..")

try:
    for table in table_config:

        # =========================================================
        # STEP 1: TABLE CONFIGURATION
        # =========================================================
        table_name = table['table_name']
        df = table['df']
        save = table['save']
        inc_col = table['inc_col']

        print("=" * 56)
        print(f"Processing Table: {table_name}")

        clean_df = df.toDF(
            *[re.sub(r'[^A-Za-z]', '', c).lower() for c in df.columns]
        )

        # =========================================================
        # STEP 2: WATERMARK EXTRACTION
        # =========================================================
        print("Extracting the watermark date..")

        wt = spark.sql(f"""
            SELECT last_watermark
            FROM control.watermark
            WHERE table_name = '{table_name}'
        """)

        watermark_row = wt.first()

        if watermark_row is not None and watermark_row[0] is not None:

            last_date = watermark_row[0]
            print(f"Last Watermark Date: {last_date}")

            incremental_df = clean_df.filter(
                col(inc_col) > lit(last_date)
            )

        else:
            print(f"No watermark found for Table Name: {table_name}")
            incremental_df = clean_df

        source_count = incremental_df.count()

        if source_count > 0:
            print(f"New Rows Found: {source_count} for Table Name: {table_name}")
        else:
            print(f"No Rows Found for Table Name: {table_name}. Skipping..!!")
            continue

        # =========================================================
        # STEP 3: DATA STANDARDIZATION
        # =========================================================
        print("Data Standardization Started.....!")

        if table_name == 'admission':

            incremental_df = (
                incremental_df
                .withColumn(
                    'admitdate',
                    coalesce(
                        to_date(col('admitdate'), 'yyyy-MM-dd'),
                        to_date(col('admitdate'), 'yyyy/MM/dd'),
                        to_date(col('admitdate'), 'yyyyMMdd'),
                        to_date(col('admitdate'), 'dd-MM-yyyy')
                    )
                )
                .withColumn(
                    'dischargedate',
                    coalesce(
                        to_date(col('dischargedate'), 'yyyy-MM-dd'),
                        to_date(col('dischargedate'), 'yyyy/MM/dd'),
                        to_date(col('dischargedate'), 'yyyyMMdd'),
                        to_date(col('dischargedate'), 'dd-MM-yyyy'),
                        to_date(col('dischargedate'), 'dd-MMM-yyyy')
                    )
                )
                .withColumn('wardtype', initcap(lower(trim(col('wardtype')))))
                .withColumn(
                    'diagnosis',
                    initcap(
                        lower(
                            trim(
                                regexp_replace(
                                    col('diagnosis'),
                                    r'[\{\}\[\]]',
                                    ''
                                )
                            )
                        )
                    )
                )
                .withColumn('admissionid', col('admissionid').cast(IntegerType()))
            )

        elif table_name == 'bills':

            incremental_df = (
                incremental_df
                .withColumn(
                    'billdate',
                    coalesce(
                        to_date(col('billdate'), 'yyyy-MM-dd'),
                        to_date(col('billdate'), 'yyyy/MM/dd'),
                        to_date(col('billdate'), 'dd-MMM-yyyy'),
                        to_date(col('billdate'), 'dd-MM-yyyy'),
                        to_date(col('billdate'), 'yyyyMMdd'),
                        to_date(col('billdate'), 'dd/MM/yyyy')
                    )
                )
                .withColumn(
                    'totalamount',
                    col('totalamount').cast(DecimalType(18, 2))
                )
                .withColumn(
                    'discount',
                    regexp_replace(
                        col('discount'),
                        r'[^0-9.]',
                        ''
                    ).cast(DecimalType(18, 2))
                )
                .withColumn('paystatus', initcap(lower(trim(col('paystatus')))))
            )

        elif table_name == 'doctors':

            incremental_df = (
                incremental_df
                .withColumn(
                    'doctorname',
                    initcap(trim(col('doctorname')))
                )
                .withColumn(
                    'speciality',
                    initcap(lower(trim(col('speciality'))))
                )
                .withColumn(
                    'fee',
                    regexp_replace(
                        col('fee'),
                        r'[^0-9.]',
                        ''
                    ).cast(DecimalType(18, 2))
                )
                .withColumn(
                    'doctorid',
                    col('doctorid').cast(IntegerType())
                )
            )

        elif table_name == 'patient':

            incremental_df = (
                incremental_df
                .withColumn(
                    'patientname',
                    initcap(
                        regexp_replace(
                            col('patientname'),
                            r'[^A-Za-z ]',
                            ''
                        )
                    )
                )
                .withColumn(
                    'dob',
                    coalesce(
                        to_date(col('dob'), 'yyyy-MM-dd'),
                        to_date(col('dob'), 'yyyy-MMM-dd'),
                        to_date(col('dob'), 'dd/MMM/yyyy'),
                        to_date(col('dob'), 'yyyyMMdd'),
                        to_date(col('dob'), 'dd-MM-yyyy'),
                        to_date(col('dob'), 'dd/MM/yyyy')
                    )
                )
                .withColumn(
                    'gender',
                    when(lower(trim(col('gender'))) == 'f', 'Female')
                    .when(lower(trim(col('gender'))) == 'm', 'Male')
                    .otherwise(initcap(lower(trim(col('gender')))))
                )
                .withColumn('city', initcap(lower(trim(col('city')))))
                .withColumn(
                    'insurer',
                    initcap(
                        regexp_replace(
                            col('insurer'),
                            r'[^A-Za-z ]',
                            ''
                        )
                    )
                )
            )

        print("Data Standardization Successfully Completed....")

        # =========================================================
        # STEP 4: DATA QUALITY PROFILING
        # =========================================================
        print("Data Profiling and DQ Score Initiated...")

        dq_conditions = dq_rules.get(table_name)

        if dq_conditions is None:
            raise ValueError(
                f"No DQ rules configured for table: {table_name}"
            )

        valid_df = incremental_df.filter(dq_conditions)

        invalid_df = incremental_df.filter(
            ~dq_conditions | dq_conditions.isNull()
        )

        valid_count = valid_df.count()
        invalid_count = invalid_df.count()

        dq_score = round((valid_count / source_count) * 100, 2)
        invalid_score = round((invalid_count / source_count) * 100, 2)

        print(f"Source Rows: {source_count}")
        print(f"Valid Rows: {valid_count}")
        print(f"Invalid Rows: {invalid_count}")
        print(f"DQ Score: {dq_score}%")
        print(f"Invalid Score: {invalid_score}%")
        print(f"Data Profiling Successfully Completed for: {table_name}")

        # =========================================================
        # STEP 5: QUARANTINE INVALID RECORDS
        # =========================================================
        print("Quarantine Table Initiated...")

        if invalid_count > 0:

            quarantine_df = (
                invalid_df
                .withColumn('table_name', lit(table_name))
                .withColumn('reason', lit('DQ_Rules_Not_Met'))
                .withColumn('quarantine_time', current_timestamp())
                .withColumn('invalid_rows', lit(invalid_count))
            )

            quarantine_df.write \
                .format('delta') \
                .mode('append') \
                .option('mergeSchema', 'true') \
                .save('Tables/control/quarantine_df')

            print("Quarantine Table Saved Successfully...!")

            # =====================================================
            # STEP 6: NOTIFICATION LOG
            # =====================================================
            print("Notification Table Initiated...")

            spark.sql(f"""
                INSERT INTO control.notification_log
                VALUES (
                    '{run_id}',
                    '{table_name}',
                    'Warning',
                    '{table_name}: Quarantine Check once',
                    CURRENT_TIMESTAMP()
                )
            """)

            print("Notification Log Inserted Successfully...!")

        else:
            print(f"No Invalid Records for: {table_name}")

        # =========================================================
        # STEP 7: DATA QUALITY LOG
        # =========================================================
        print("DQ Log Initiated...")

        spark.sql(f"""
            INSERT INTO control.dq_log
            VALUES (
                '{run_id}',
                '{table_name}',
                {source_count},
                {valid_count},
                {invalid_count},
                {dq_score},
                {invalid_score},
                'Success',
                CURRENT_TIMESTAMP()
            )
        """)

        print("DQ Log Completed Successfully...!")

        # =========================================================
        # STEP 8: LOAD VALID RECORDS
        # =========================================================
        print("Valid DataFrame Load Initiated...")

        if valid_count > 0:

            valid_df.write \
                .format('delta') \
                .mode('append') \
                .option('mergeSchema', 'true') \
                .save(save)

            print("Valid DataFrame Saved Successfully...!")

        else:
            print(f"No Valid Records to Load for: {table_name}")

        # =========================================================
        # STEP 9: AUDIT LOG
        # =========================================================
        print("Audit Log Initiated...")

        load_type = 'Incremental Load' if watermark_row is not None else 'Full Load'

        spark.sql(f"""
            INSERT INTO control.audit_log
            VALUES (
                '{run_id}',
                '{table_name}',
                '{load_type}',
                {source_count},
                'Success',
                CURRENT_TIMESTAMP()
            )
        """)

        print(f"Audit Log Completed for: {table_name}")

        # =========================================================
        # STEP 10: UPDATE WATERMARK
        # =========================================================
        print("Current Watermark Extraction Initiated...")

        c_wt = incremental_df.agg(
            spark_max(col(inc_col)).alias('max_watermark')
        )

        c_wtt = c_wt.first()['max_watermark']

        print(f"Current Watermark: {c_wtt}")

        if c_wtt is not None:

            spark.sql(f"""
                UPDATE control.watermark
                SET last_watermark = TIMESTAMP('{c_wtt}')
                WHERE table_name = '{table_name}'
            """)

            print(f"Watermark Updated Successfully for: {table_name}")

        else:
            print(f"No Watermark Value Available for: {table_name}")

        print(f"Processing Completed for Table: {table_name}")
        print("=" * 56)

    print("All Tables Processed Successfully!")

except Exception as e:

    print(f"="*28)

    print(f"Error Occur..")
    import traceback
    error_message =( str(e).replace("'","' '").replace("\n"," "))
    traceback.print_exc()
    error_type = type(e).__name__
    print(f"Error message: {error_message}")
    print(f"Error Message Type: {error_type}")
    print(f"Audit Log Initiated for Error Table: {table_name}")
    spark.sql(f"""
    insert into control.audit_log values(
        '{run_id}',
        '{table_name}',
        'Full Load',
        0,
        'Failed',
        CURRENT_TIMESTAMP()

    )

    """)
    print(f"Audit logs Completed for Error Table Successfully completed..")
    print(f"Error Logs Initiated...")
    spark.sql(f"""
    insert into control.error_log values(
        '{run_id}',
        '{table_name}',
        '{error_type}',
        '{error_message}',
        current_timestamp()
    )
    """)
    print(f"Error Log Completed successfully...")
    
    

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
