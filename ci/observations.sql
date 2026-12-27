drop schema if exists bronze, silver, gold, error cascade;

create schema bronze;

create table bronze.raw_worldbank_countries as
select iso3 as country_iso3, iso2 as country_iso2, country as country_name,
       'EAS'::text as region_id, 'Z4'::text as region_iso2, 'East Asia'::text as region_name,
       ''::text as admin_region_id, ''::text as admin_region_name,
       'LMC'::text as income_level_id, 'Lower middle'::text as income_level_name,
       ''::text as lending_type_id, ''::text as lending_type_name, ''::text as capital_city,
       ''::text as longitude, ''::text as latitude, 'a'::text as ingestion_run_id,
       now() as extracted_at, now() as ingested_at
from (values ('VNM','VN','Vietnam'), ('PHL','PH','Philippines')) as c(iso3, iso2, country);

create table bronze.raw_worldbank_indicator_metadata as
select code as indicator_code, label as indicator_name, ''::text as unit,
       '2'::text as source_id, 'wdi'::text as source_name, ''::text as source_note,
       ''::text as source_organization, ''::text as topics, '{}'::jsonb as raw_payload,
       'a'::text as ingestion_run_id, now() as extracted_at, now() as ingested_at
from (values ('NY.GDP.MKTP.CN','GDP (current LCU)'),
             ('NY.GDP.MKTP.CD','GDP (current US$)')) as m(code, label);

create table bronze.raw_worldbank_indicators as
select m.indicator_code, c.country_iso3, c.country_iso2, c.country_name, y.year,
       (case when c.country_iso3 = 'VNM' then 100 else 50 end + y.year - 2012)::float as value,
       2 as "decimal", '2'::text as source_id, current_date as last_updated,
       'a'::text as ingestion_run_id, now() as extracted_at, now() as ingested_at
from bronze.raw_worldbank_countries c
cross join bronze.raw_worldbank_indicator_metadata m
cross join (values (2012), (2013), (2017), (2022)) as y(year);
