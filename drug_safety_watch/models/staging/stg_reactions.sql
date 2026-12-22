with source as (
    select * from read_parquet('s3://{{ var("s3_bucket") }}/silver/reactions/*.parquet')
),

renamed as (
    select
        safetyreportid,
        reaction_term,
        outcome
    from source
)

select * from renamed
