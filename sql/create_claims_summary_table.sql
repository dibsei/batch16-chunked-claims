create table if not exists stg_claims_territory_summary (
    territory varchar(20) not null,
    drug_code varchar(20) not null,
    claim_count int not null,
    total_vials int not null,
    gross_sales_usd numeric(14, 2) not null,
    net_sales_usd numeric(14, 2) not null,
    loaded_at timestamp not null default current_timestamp,
    primary key (territory, drug_code)
);