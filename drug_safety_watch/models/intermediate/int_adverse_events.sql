with events as (
    select * from {{ ref('stg_events') }}
),

drugs as (
    select * from {{ ref('stg_drugs') }}
),

reactions as (
    select * from {{ ref('stg_reactions') }}
),

joined as (
    select
        e.safetyreportid,
        e.receive_date,
        e.is_serious,
        e.is_serious_death,
        e.is_serious_hospitalization,
        e.is_serious_lifethreatening,
        e.is_serious_disabling,
        e.sex,
        e.age,
        e.age_unit,
        e.country,
        d.generic_name,
        d.drug_characterization,
        d.indication,
        d.route,
        r.reaction_term,
        r.outcome
    from events e
    inner join drugs d on e.safetyreportid = d.safetyreportid
    inner join reactions r on e.safetyreportid = r.safetyreportid
)

select * from joined
