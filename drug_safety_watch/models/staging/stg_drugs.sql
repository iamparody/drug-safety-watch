with source as (
    select * from read_parquet('s3://{{ var("s3_bucket") }}/silver/drugs/*.parquet')
),

renamed as (
    select
        safetyreportid,
        generic_name,
        drug_characterization,
        indication,
        route
    from source
)

select * from renamed
