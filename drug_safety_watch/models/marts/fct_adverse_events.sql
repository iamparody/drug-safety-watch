with base as (
    select * from {{ ref('int_adverse_events') }}
)

select
    safetyreportid,
    receive_date,
    date_trunc('quarter', receive_date) as report_quarter,
    is_serious,
    is_serious_death,
    is_serious_hospitalization,
    is_serious_lifethreatening,
    is_serious_disabling,
    sex,
    age,
    age_unit,
    country,
    generic_name                                as drug_name,
    generic_name is not null                    as is_identified_drug,
    drug_characterization,
    indication                                  as drug_indication,
    route                                       as drug_route,
    reaction_term,
    outcome                                     as reaction_outcome
from base
