with source as (
    select * from read_parquet('s3://{{ var("s3_bucket") }}/silver/events/*.parquet')
),

renamed as (
    select
        safetyreportid,
        receive_date,
        is_serious,
        is_serious_death,
        is_serious_hospitalization,
        is_serious_lifethreatening,
        is_serious_disabling,
        sex,
        age,
        age_unit,
        country,
        report_type
    from source
)

select * from renamed
