-- AML platform - data model, PostgreSQL edition for generating an ERD
-- Import into dbdiagram.io (Import > PostgreSQL), DBeaver (ERD) or any tool that reads DDL.
-- One source catalog is flattened into the schemas silver / features / gold / ml.
-- The labels schema here exists only for the ERD: on Unity Catalog the label tables live in their own catalog, aml_labels.
-- The other source catalog has the same shape, minus the tables suffixed _amlgentex.
-- The four control columns (source_system, run_id, loaded_at, schema_version) are omitted here for readability.

CREATE SCHEMA IF NOT EXISTS bronze_amlgentex;
CREATE SCHEMA IF NOT EXISTS bronze_ibm;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS labels;
CREATE SCHEMA IF NOT EXISTS features;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ml;
CREATE SCHEMA IF NOT EXISTS shared;
CREATE SCHEMA IF NOT EXISTS analysis;
CREATE SCHEMA IF NOT EXISTS dq;

CREATE TABLE bronze_amlgentex.tx_log (
    step                               integer          NOT NULL,
    type                               text             NOT NULL,
    amount                             double precision NOT NULL,
    name_orig                          integer          NOT NULL,
    name_dest                          integer          NOT NULL,
    bank_orig                          text             NOT NULL,
    bank_dest                          text             NOT NULL,
    days_in_bank_orig                  integer         ,
    days_in_bank_dest                  integer         ,
    phone_changes_orig                 integer         ,
    phone_changes_dest                 integer         ,
    oldbalance_orig                    double precision,
    newbalance_orig                    double precision,
    oldbalance_dest                    double precision,
    newbalance_dest                    double precision,
    is_sar                             integer          NOT NULL,
    pattern_id                         integer         ,
    model_type                         integer         ,
    shard_id                           varchar(16)      NOT NULL,
    source_file                        text             NOT NULL,
    run_id                             text             NOT NULL,
    loaded_at                          timestamp        NOT NULL,
    ingest_date                        date             NOT NULL
);
COMMENT ON TABLE bronze_amlgentex.tx_log IS 'The raw AMLGentex transaction log, columns exactly as in the Parquet file. GRAIN: one raw transaction. PARTITION: ingest_date';
COMMENT ON COLUMN bronze_amlgentex.tx_log.step IS 'Day index, counted from 0';
COMMENT ON COLUMN bronze_amlgentex.tx_log.type IS 'TRANSFER, CASH, income, spending, opening balance';
COMMENT ON COLUMN bronze_amlgentex.tx_log.amount IS 'Amount';
COMMENT ON COLUMN bronze_amlgentex.tx_log.name_orig IS 'Sending account id';
COMMENT ON COLUMN bronze_amlgentex.tx_log.name_dest IS 'Receiving account id';
COMMENT ON COLUMN bronze_amlgentex.tx_log.bank_orig IS 'The sending bank; the value source means outside the system';
COMMENT ON COLUMN bronze_amlgentex.tx_log.bank_dest IS 'The receiving bank; the value sink means outside the system';
COMMENT ON COLUMN bronze_amlgentex.tx_log.days_in_bank_orig IS 'Age of the sending account';
COMMENT ON COLUMN bronze_amlgentex.tx_log.days_in_bank_dest IS 'Age of the receiving account';
COMMENT ON COLUMN bronze_amlgentex.tx_log.phone_changes_orig IS 'How many times the sender changed phone number';
COMMENT ON COLUMN bronze_amlgentex.tx_log.phone_changes_dest IS 'How many times the receiver changed phone number';
COMMENT ON COLUMN bronze_amlgentex.tx_log.oldbalance_orig IS 'Balance of the sender before the transaction';
COMMENT ON COLUMN bronze_amlgentex.tx_log.newbalance_orig IS 'Balance of the sender after the transaction';
COMMENT ON COLUMN bronze_amlgentex.tx_log.oldbalance_dest IS 'Balance of the receiver before the transaction';
COMMENT ON COLUMN bronze_amlgentex.tx_log.newbalance_dest IS 'Balance of the receiver after the transaction';
COMMENT ON COLUMN bronze_amlgentex.tx_log.is_sar IS 'LABEL';
COMMENT ON COLUMN bronze_amlgentex.tx_log.pattern_id IS 'LABEL: laundering case id';
COMMENT ON COLUMN bronze_amlgentex.tx_log.model_type IS 'LABEL: 1-8 laundering, 10-15 legitimate';
COMMENT ON COLUMN bronze_amlgentex.tx_log.shard_id IS 'The shard that generated this row';
COMMENT ON COLUMN bronze_amlgentex.tx_log.source_file IS 'Path to the source file';
COMMENT ON COLUMN bronze_amlgentex.tx_log.run_id IS 'Id of the Airflow run that wrote this row';
COMMENT ON COLUMN bronze_amlgentex.tx_log.loaded_at IS 'When the row was written';
COMMENT ON COLUMN bronze_amlgentex.tx_log.ingest_date IS 'Ingest date';

CREATE TABLE bronze_amlgentex.accounts (
    shard_id                           varchar(16)      NOT NULL,
    account_id                         bigint           NOT NULL,
    customer_id                        text            ,
    init_balance                       double precision,
    salary                             double precision,
    age                                bigint          ,
    city                               text            ,
    is_sar                             boolean         ,
    bank_id                            text             NOT NULL,
    source_file                        text             NOT NULL,
    run_id                             text             NOT NULL,
    loaded_at                          timestamp        NOT NULL,
    ingest_date                        date             NOT NULL,
    PRIMARY KEY (account_id, shard_id)
);
COMMENT ON TABLE bronze_amlgentex.accounts IS 'AMLGentex accounts with their raw KYC data. GRAIN: one raw account';
COMMENT ON COLUMN bronze_amlgentex.accounts.shard_id IS 'Shard';
COMMENT ON COLUMN bronze_amlgentex.accounts.account_id IS 'Account id within the shard';
COMMENT ON COLUMN bronze_amlgentex.accounts.customer_id IS 'Customer id';
COMMENT ON COLUMN bronze_amlgentex.accounts.init_balance IS 'Opening balance';
COMMENT ON COLUMN bronze_amlgentex.accounts.salary IS 'Income';
COMMENT ON COLUMN bronze_amlgentex.accounts.age IS 'Age';
COMMENT ON COLUMN bronze_amlgentex.accounts.city IS 'A synthetic city, not a country';
COMMENT ON COLUMN bronze_amlgentex.accounts.is_sar IS 'LABEL';
COMMENT ON COLUMN bronze_amlgentex.accounts.bank_id IS 'Bank';
COMMENT ON COLUMN bronze_amlgentex.accounts.source_file IS 'Path to the source file';
COMMENT ON COLUMN bronze_amlgentex.accounts.run_id IS 'Id of the Airflow run that wrote this row';
COMMENT ON COLUMN bronze_amlgentex.accounts.loaded_at IS 'When the row was written';
COMMENT ON COLUMN bronze_amlgentex.accounts.ingest_date IS 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)';

CREATE TABLE bronze_amlgentex.alert_models (
    shard_id                           varchar(16)      NOT NULL,
    model_id                           bigint           NOT NULL,
    type                               text             NOT NULL,
    account_id                         bigint           NOT NULL,
    is_main                            boolean         ,
    source_type                        text            ,
    phase                              bigint          ,
    source_file                        text             NOT NULL,
    run_id                             text             NOT NULL,
    loaded_at                          timestamp        NOT NULL,
    ingest_date                        date             NOT NULL,
    PRIMARY KEY (model_id, account_id, shard_id)
);
COMMENT ON TABLE bronze_amlgentex.alert_models IS 'AMLGentex case-level ground truth, with role and phase. GRAIN: one account inside one laundering case';
COMMENT ON COLUMN bronze_amlgentex.alert_models.shard_id IS 'Shard';
COMMENT ON COLUMN bronze_amlgentex.alert_models.model_id IS 'Case id';
COMMENT ON COLUMN bronze_amlgentex.alert_models.type IS 'Pattern type';
COMMENT ON COLUMN bronze_amlgentex.alert_models.account_id IS 'Account';
COMMENT ON COLUMN bronze_amlgentex.alert_models.is_main IS 'The ringleader of the case';
COMMENT ON COLUMN bronze_amlgentex.alert_models.source_type IS 'Transaction type';
COMMENT ON COLUMN bronze_amlgentex.alert_models.phase IS 'Laundering phase';
COMMENT ON COLUMN bronze_amlgentex.alert_models.source_file IS 'Path to the source file';
COMMENT ON COLUMN bronze_amlgentex.alert_models.run_id IS 'Id of the Airflow run that wrote this row';
COMMENT ON COLUMN bronze_amlgentex.alert_models.loaded_at IS 'When the row was written';
COMMENT ON COLUMN bronze_amlgentex.alert_models.ingest_date IS 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)';

CREATE TABLE bronze_amlgentex.normal_models (
    shard_id                           varchar(16)      NOT NULL,
    model_id                           bigint           NOT NULL,
    type                               text             NOT NULL,
    account_id                         bigint           NOT NULL,
    is_main                            boolean         ,
    source_file                        text             NOT NULL,
    run_id                             text             NOT NULL,
    loaded_at                          timestamp        NOT NULL,
    ingest_date                        date             NOT NULL,
    PRIMARY KEY (model_id, account_id, shard_id)
);
COMMENT ON TABLE bronze_amlgentex.normal_models IS 'LEGITIMATE behaviour labels; IBM has no equivalent table. GRAIN: one account inside one legitimate pattern';
COMMENT ON COLUMN bronze_amlgentex.normal_models.shard_id IS 'Shard';
COMMENT ON COLUMN bronze_amlgentex.normal_models.model_id IS 'Pattern id';
COMMENT ON COLUMN bronze_amlgentex.normal_models.type IS 'single, fan_out, periodical...';
COMMENT ON COLUMN bronze_amlgentex.normal_models.account_id IS 'Account';
COMMENT ON COLUMN bronze_amlgentex.normal_models.is_main IS 'Ringleader';
COMMENT ON COLUMN bronze_amlgentex.normal_models.source_file IS 'Path to the source file';
COMMENT ON COLUMN bronze_amlgentex.normal_models.run_id IS 'Id of the Airflow run that wrote this row';
COMMENT ON COLUMN bronze_amlgentex.normal_models.loaded_at IS 'When the row was written';
COMMENT ON COLUMN bronze_amlgentex.normal_models.ingest_date IS 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)';

CREATE TABLE bronze_amlgentex.customer_name_seed (
    shard_id                           varchar(16)      NOT NULL,
    account_id                         bigint           NOT NULL,
    customer_name                      text             NOT NULL,
    planted_entity_id                  text            ,
    planted_snapshot_date              text            ,
    perturbation_type                  text            ,
    source_file                        text             NOT NULL,
    run_id                             text             NOT NULL,
    loaded_at                          timestamp        NOT NULL,
    ingest_date                        date             NOT NULL,
    PRIMARY KEY (account_id, shard_id)
);
COMMENT ON TABLE bronze_amlgentex.customer_name_seed IS 'Names generated with Faker, with OpenSanctions names planted so UC2 has an answer key. GRAIN: one account and its generated name';
COMMENT ON COLUMN bronze_amlgentex.customer_name_seed.shard_id IS 'Shard';
COMMENT ON COLUMN bronze_amlgentex.customer_name_seed.account_id IS 'Account';
COMMENT ON COLUMN bronze_amlgentex.customer_name_seed.customer_name IS 'The generated name';
COMMENT ON COLUMN bronze_amlgentex.customer_name_seed.planted_entity_id IS 'Id of the planted OpenSanctions entity, NULL if nothing was planted';
COMMENT ON COLUMN bronze_amlgentex.customer_name_seed.planted_snapshot_date IS 'The OpenSanctions snapshot the planted name was taken from (S0); NULL if nothing was planted';
COMMENT ON COLUMN bronze_amlgentex.customer_name_seed.perturbation_type IS 'How the planted name was altered: EXACT, TYPO, TOKEN_SWAP, INITIAL, TRANSLITERATION, ALIAS; NULL if nothing was planted';
COMMENT ON COLUMN bronze_amlgentex.customer_name_seed.source_file IS 'Path to the source file';
COMMENT ON COLUMN bronze_amlgentex.customer_name_seed.run_id IS 'Id of the Airflow run that wrote this row';
COMMENT ON COLUMN bronze_amlgentex.customer_name_seed.loaded_at IS 'When the row was written';
COMMENT ON COLUMN bronze_amlgentex.customer_name_seed.ingest_date IS 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)';

CREATE TABLE bronze_amlgentex.run_config (
    shard_id                           varchar(16)      NOT NULL,
    random_seed                        bigint           NOT NULL,
    total_steps                        bigint           NOT NULL,
    start_date                         text             NOT NULL,
    n_accounts                         bigint          ,
    amlgentex_commit                   text            ,
    config_json                        text             NOT NULL,
    source_file                        text             NOT NULL,
    run_id                             text             NOT NULL,
    loaded_at                          timestamp        NOT NULL,
    ingest_date                        date             NOT NULL,
    PRIMARY KEY (shard_id)
);
COMMENT ON TABLE bronze_amlgentex.run_config IS 'Generation parameters, so the data can be reproduced. GRAIN: one generation run';
COMMENT ON COLUMN bronze_amlgentex.run_config.shard_id IS 'Shard';
COMMENT ON COLUMN bronze_amlgentex.run_config.random_seed IS 'Seed';
COMMENT ON COLUMN bronze_amlgentex.run_config.total_steps IS 'Number of days';
COMMENT ON COLUMN bronze_amlgentex.run_config.start_date IS 'The first business day, written as text (the base date that step 0 maps to)';
COMMENT ON COLUMN bronze_amlgentex.run_config.n_accounts IS 'The number of accounts of the shard';
COMMENT ON COLUMN bronze_amlgentex.run_config.amlgentex_commit IS 'The commit of AMLGentex that generated the data';
COMMENT ON COLUMN bronze_amlgentex.run_config.config_json IS 'The whole config, as JSON';
COMMENT ON COLUMN bronze_amlgentex.run_config.source_file IS 'Path to the source file';
COMMENT ON COLUMN bronze_amlgentex.run_config.run_id IS 'Id of the Airflow run that wrote this row';
COMMENT ON COLUMN bronze_amlgentex.run_config.loaded_at IS 'When the row was written';
COMMENT ON COLUMN bronze_amlgentex.run_config.ingest_date IS 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)';

CREATE TABLE bronze_ibm.trans (
    variant                            text             NOT NULL,
    ts                                 timestamp        NOT NULL,
    from_bank                          text             NOT NULL,
    from_account_raw                   text             NOT NULL,
    to_bank                            text             NOT NULL,
    to_account_raw                     text             NOT NULL,
    amount_received                    double precision,
    receiving_currency                 text            ,
    amount_paid                        double precision NOT NULL,
    payment_currency                   text             NOT NULL,
    payment_format                     text             NOT NULL,
    is_laundering                      integer          NOT NULL,
    source_file                        text             NOT NULL,
    run_id                             text             NOT NULL,
    loaded_at                          timestamp        NOT NULL,
    ingest_date                        date             NOT NULL
);
COMMENT ON TABLE bronze_ibm.trans IS '<rate>-<size>_Trans.csv. The two columns both named Account are renamed at read time. Variants loaded: HI-Large, LI-Large, HI-Small. GRAIN: one raw transaction. PARTITION: ingest_date';
COMMENT ON COLUMN bronze_ibm.trans.variant IS 'Which IBM variant the row came from, such as HI-Large. Rows of different variants are different universes';
COMMENT ON COLUMN bronze_ibm.trans.ts IS 'The original timestamp, accurate to the minute';
COMMENT ON COLUMN bronze_ibm.trans.from_bank IS 'The sending bank';
COMMENT ON COLUMN bronze_ibm.trans.from_account_raw IS 'The sending account';
COMMENT ON COLUMN bronze_ibm.trans.to_bank IS 'The receiving bank';
COMMENT ON COLUMN bronze_ibm.trans.to_account_raw IS 'The receiving account';
COMMENT ON COLUMN bronze_ibm.trans.amount_received IS 'Amount on the receiving side';
COMMENT ON COLUMN bronze_ibm.trans.receiving_currency IS 'Currency on the receiving side';
COMMENT ON COLUMN bronze_ibm.trans.amount_paid IS 'Amount on the sending side';
COMMENT ON COLUMN bronze_ibm.trans.payment_currency IS 'Currency on the sending side';
COMMENT ON COLUMN bronze_ibm.trans.payment_format IS 'ACH, Cheque, Credit Card, Cash, Wire, Reinvestment, Bitcoin';
COMMENT ON COLUMN bronze_ibm.trans.is_laundering IS 'LABEL, transitive';
COMMENT ON COLUMN bronze_ibm.trans.source_file IS 'Source file';
COMMENT ON COLUMN bronze_ibm.trans.run_id IS 'Id of the Airflow run that wrote this row';
COMMENT ON COLUMN bronze_ibm.trans.loaded_at IS 'When the row was written';
COMMENT ON COLUMN bronze_ibm.trans.ingest_date IS 'Ingest date';

CREATE TABLE bronze_ibm.patterns (
    variant                            text             NOT NULL,
    attempt_id                         integer          NOT NULL,
    pattern_type                       text             NOT NULL,
    pattern_detail                     text            ,
    row_number                         integer          NOT NULL,
    ts                                 timestamp        NOT NULL,
    from_bank                          text             NOT NULL,
    from_account_raw                   text             NOT NULL,
    to_bank                            text             NOT NULL,
    to_account_raw                     text             NOT NULL,
    amount_received                    double precision,
    receiving_currency                 text            ,
    amount_paid                        double precision NOT NULL,
    payment_currency                   text             NOT NULL,
    payment_format                     text             NOT NULL,
    is_laundering                      integer          NOT NULL,
    source_file                        text             NOT NULL,
    run_id                             text             NOT NULL,
    loaded_at                          timestamp        NOT NULL,
    ingest_date                        date             NOT NULL,
    PRIMARY KEY (variant, attempt_id, row_number)
);
COMMENT ON TABLE bronze_ibm.patterns IS 'Parsed from <rate>-<size>_Patterns.txt. The BEGIN line carries the pattern type and a parameter such as Max 16-degree Fan-Out. GRAIN: one transaction inside one laundering case';
COMMENT ON COLUMN bronze_ibm.patterns.variant IS 'Which IBM variant the case came from, such as HI-Large';
COMMENT ON COLUMN bronze_ibm.patterns.attempt_id IS 'Case id';
COMMENT ON COLUMN bronze_ibm.patterns.pattern_type IS 'One of the eight types the file uses. GATHER-SCATTER and SCATTER-GATHER are two different types';
COMMENT ON COLUMN bronze_ibm.patterns.pattern_detail IS 'The line after the pattern name, such as Max 16-degree Fan-Out or Max 12 hops; NULL when the line carries no parameter (RANDOM)';
COMMENT ON COLUMN bronze_ibm.patterns.row_number IS 'Number of the transaction within its case';
COMMENT ON COLUMN bronze_ibm.patterns.ts IS 'Transaction time';
COMMENT ON COLUMN bronze_ibm.patterns.from_bank IS 'The sending bank';
COMMENT ON COLUMN bronze_ibm.patterns.from_account_raw IS 'The sending account';
COMMENT ON COLUMN bronze_ibm.patterns.to_bank IS 'The receiving bank';
COMMENT ON COLUMN bronze_ibm.patterns.to_account_raw IS 'The receiving account';
COMMENT ON COLUMN bronze_ibm.patterns.amount_received IS 'Amount on the receiving side';
COMMENT ON COLUMN bronze_ibm.patterns.receiving_currency IS 'Currency on the receiving side';
COMMENT ON COLUMN bronze_ibm.patterns.amount_paid IS 'Amount';
COMMENT ON COLUMN bronze_ibm.patterns.payment_currency IS 'Currency on the sending side';
COMMENT ON COLUMN bronze_ibm.patterns.payment_format IS 'ACH, Cheque, Credit Card, Cash, Wire, Reinvestment, Bitcoin';
COMMENT ON COLUMN bronze_ibm.patterns.is_laundering IS 'LABEL';
COMMENT ON COLUMN bronze_ibm.patterns.source_file IS 'Path to the source file';
COMMENT ON COLUMN bronze_ibm.patterns.run_id IS 'Id of the Airflow run that wrote this row';
COMMENT ON COLUMN bronze_ibm.patterns.loaded_at IS 'When the row was written';
COMMENT ON COLUMN bronze_ibm.patterns.ingest_date IS 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)';

CREATE TABLE bronze_ibm.accounts (
    variant                            text             NOT NULL,
    bank_name                          text             NOT NULL,
    bank_id                            bigint           NOT NULL,
    account_number                     text             NOT NULL,
    entity_id                          text             NOT NULL,
    entity_name                        text             NOT NULL,
    source_file                        text             NOT NULL,
    run_id                             text             NOT NULL,
    loaded_at                          timestamp        NOT NULL,
    ingest_date                        date             NOT NULL,
    PRIMARY KEY (variant, bank_id, account_number)
);
COMMENT ON TABLE bronze_ibm.accounts IS '<rate>-<size>_accounts.csv. HI-Large holds 2,126,855 accounts, 670,231 entities and 122,333 banks under 80,180 distinct names. GRAIN: one raw account. PARTITION: ingest_date';
COMMENT ON COLUMN bronze_ibm.accounts.variant IS 'Which IBM variant the row came from, such as HI-Large. The same bank id and account number in two variants are two different accounts';
COMMENT ON COLUMN bronze_ibm.accounts.bank_name IS 'Bank name; a non-US bank names its country, e.g. Portugal Bank #500';
COMMENT ON COLUMN bronze_ibm.accounts.bank_id IS 'Numeric bank id; joins From Bank and To Bank in the transaction file';
COMMENT ON COLUMN bronze_ibm.accounts.account_number IS 'Account number; joins the two Account columns in the transaction file';
COMMENT ON COLUMN bronze_ibm.accounts.entity_id IS 'Id of the entity that owns the account; one entity holds about 3 accounts on average';
COMMENT ON COLUMN bronze_ibm.accounts.entity_name IS 'Entity name, of the form <legal type> #<n>, e.g. Corporation #82502';
COMMENT ON COLUMN bronze_ibm.accounts.source_file IS 'Path to the source file';
COMMENT ON COLUMN bronze_ibm.accounts.run_id IS 'Id of the Airflow run that wrote this row';
COMMENT ON COLUMN bronze_ibm.accounts.loaded_at IS 'When the row was written';
COMMENT ON COLUMN bronze_ibm.accounts.ingest_date IS 'Ingest date';

CREATE TABLE bronze_ibm.entity_name_seed (
    variant                            text             NOT NULL,
    entity_id                          text             NOT NULL,
    entity_name                        text             NOT NULL,
    planted_entity_id                  text             NOT NULL,
    planted_snapshot_date              text             NOT NULL,
    perturbation_type                  text             NOT NULL,
    source_file                        text             NOT NULL,
    run_id                             text             NOT NULL,
    loaded_at                          timestamp        NOT NULL,
    ingest_date                        date             NOT NULL,
    PRIMARY KEY (variant, entity_id)
);
COMMENT ON TABLE bronze_ibm.entity_name_seed IS 'Generated once with a fixed seed: about 500 entities per source get a name from OpenSanctions, slightly altered, replacing Entity Name at the silver step; Person entries go to Individual entities, organisations to the other legal types. GRAIN: one IBM entity whose name was replaced by a planted sanctions name';
COMMENT ON COLUMN bronze_ibm.entity_name_seed.variant IS 'IBM variant, such as HI-Large';
COMMENT ON COLUMN bronze_ibm.entity_name_seed.entity_id IS 'The IBM entity whose name is replaced';
COMMENT ON COLUMN bronze_ibm.entity_name_seed.entity_name IS 'The planted name, after alteration';
COMMENT ON COLUMN bronze_ibm.entity_name_seed.planted_entity_id IS 'Id of the planted OpenSanctions entity';
COMMENT ON COLUMN bronze_ibm.entity_name_seed.planted_snapshot_date IS 'The OpenSanctions snapshot the name was taken from (S0)';
COMMENT ON COLUMN bronze_ibm.entity_name_seed.perturbation_type IS 'How the name was altered: EXACT, TYPO, TOKEN_SWAP, INITIAL, TRANSLITERATION, ALIAS';
COMMENT ON COLUMN bronze_ibm.entity_name_seed.source_file IS 'Path to the source file';
COMMENT ON COLUMN bronze_ibm.entity_name_seed.run_id IS 'Id of the Airflow run that wrote this row';
COMMENT ON COLUMN bronze_ibm.entity_name_seed.loaded_at IS 'When the row was written';
COMMENT ON COLUMN bronze_ibm.entity_name_seed.ingest_date IS 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)';

CREATE TABLE silver.account (
    account_key                        text             NOT NULL,
    shard_id                           varchar(16)      NOT NULL,
    source_partition                   text             NOT NULL,
    bank                               text             NOT NULL,
    account_id_raw                     text             NOT NULL,
    customer_key                       text            ,
    first_seen_date                    date             NOT NULL,
    last_seen_date                     date             NOT NULL,
    PRIMARY KEY (account_key)
);
COMMENT ON TABLE silver.account IS 'The directory of accounts inside the system. A core table, with the same schema in every source. GRAIN: one account';
COMMENT ON COLUMN silver.account.account_key IS '<src>|<partition>|<bank>|<account_id>, where partition is the shard for AMLGentex and the variant for IBM';
COMMENT ON COLUMN silver.account.shard_id IS 'The shard holding the account, as the source names it (s00, s01, ... for AMLGentex); 0 for IBM, which has no shards';
COMMENT ON COLUMN silver.account.source_partition IS 'The sub-universe the account belongs to: the generator shard for AMLGentex, the dataset variant for IBM. Never join two rows whose values differ';
COMMENT ON COLUMN silver.account.bank IS 'Bank code';
COMMENT ON COLUMN silver.account.account_id_raw IS 'The account id as it appears in the source file';
COMMENT ON COLUMN silver.account.customer_key IS 'Customer id; one customer may hold several accounts. Both sources carry it: CUSTOMER_ID in AMLGentex, Entity ID in IBM. Unique only inside one source_partition';
COMMENT ON COLUMN silver.account.first_seen_date IS 'The first day it appears';
COMMENT ON COLUMN silver.account.last_seen_date IS 'The most recent day with a transaction';

CREATE TABLE silver.transaction (
    txn_id                             text             NOT NULL,
    business_date                      date             NOT NULL,
    txn_ts                             timestamp        NOT NULL,
    ts_granularity                     text             NOT NULL,
    shard_id                           varchar(16)      NOT NULL,
    source_partition                   text             NOT NULL,
    from_account_key                   text            ,
    to_account_key                     text            ,
    from_bank                          text            ,
    to_bank                            text            ,
    is_external                        boolean          NOT NULL,
    is_cross_bank                      boolean          NOT NULL,
    is_self_transfer                   boolean          NOT NULL,
    amount                             numeric(18,4)    NOT NULL,
    currency                           text             NOT NULL,
    amount_base                        numeric(18,4)    NOT NULL,
    payment_type                       text             NOT NULL,
    payment_type_raw                   text            ,
    PRIMARY KEY (txn_id)
);
COMMENT ON TABLE silver.transaction IS 'The central table. Holds no balance, no KYC and no label. GRAIN: one transaction. PARTITION: business_date';
COMMENT ON COLUMN silver.transaction.txn_id IS 'Hash of the columns that identify the transaction';
COMMENT ON COLUMN silver.transaction.business_date IS 'Business day, the partition key';
COMMENT ON COLUMN silver.transaction.txn_ts IS 'Transaction time';
COMMENT ON COLUMN silver.transaction.ts_granularity IS 'DAY or MINUTE';
COMMENT ON COLUMN silver.transaction.shard_id IS 'The shard of the transaction, as the source names it (s00, s01, ... for AMLGentex); 0 for IBM, which has no shards';
COMMENT ON COLUMN silver.transaction.source_partition IS 'The sub-universe the row belongs to: the generator shard for AMLGentex, the dataset variant for IBM such as HI-Large. Never join two rows whose values differ';
COMMENT ON COLUMN silver.transaction.from_account_key IS 'The sending account; NULL when outside the system';
COMMENT ON COLUMN silver.transaction.to_account_key IS 'The receiving account; NULL when outside the system';
COMMENT ON COLUMN silver.transaction.from_bank IS 'The sending bank';
COMMENT ON COLUMN silver.transaction.to_bank IS 'The receiving bank';
COMMENT ON COLUMN silver.transaction.is_external IS 'One side is outside the system';
COMMENT ON COLUMN silver.transaction.is_cross_bank IS 'The two sides belong to different banks';
COMMENT ON COLUMN silver.transaction.is_self_transfer IS 'Both sides are the same account. Always true for IBM payment format Reinvestment, and true for about 2 percent of the other formats. The graph edge table drops these rows';
COMMENT ON COLUMN silver.transaction.amount IS 'The amount in the original currency of the transaction';
COMMENT ON COLUMN silver.transaction.currency IS 'Base currency';
COMMENT ON COLUMN silver.transaction.amount_base IS 'The amount converted into one currency; every rule threshold is applied to this column';
COMMENT ON COLUMN silver.transaction.payment_type IS 'The normalised category';
COMMENT ON COLUMN silver.transaction.payment_type_raw IS 'The original value before normalisation';

CREATE TABLE silver.account_edge_daily (
    business_date                      date             NOT NULL,
    src_account_key                    text             NOT NULL,
    dst_account_key                    text             NOT NULL,
    n_tx                               integer          NOT NULL,
    amount_base_sum                    numeric(18,4)    NOT NULL,
    first_ts                           timestamp        NOT NULL,
    last_ts                            timestamp        NOT NULL,
    is_cross_bank                      boolean          NOT NULL,
    PRIMARY KEY (business_date, src_account_key, dst_account_key)
);
COMMENT ON TABLE silver.account_edge_daily IS 'Transfers between each pair of accounts totalled per day; the input for the graph algorithms. A transfer from an account to itself (IBM Reinvestment) is kept; a transfer with an end outside the system has no edge. GRAIN: one pair of accounts on one day. PARTITION: business_date';
COMMENT ON COLUMN silver.account_edge_daily.business_date IS 'Business day';
COMMENT ON COLUMN silver.account_edge_daily.src_account_key IS 'The sending account';
COMMENT ON COLUMN silver.account_edge_daily.dst_account_key IS 'The receiving account';
COMMENT ON COLUMN silver.account_edge_daily.n_tx IS 'Transactions of the pair that day (at least one)';
COMMENT ON COLUMN silver.account_edge_daily.amount_base_sum IS 'Total converted amount';
COMMENT ON COLUMN silver.account_edge_daily.first_ts IS 'The first transaction';
COMMENT ON COLUMN silver.account_edge_daily.last_ts IS 'The last transaction; used to check time order when searching for cycles';
COMMENT ON COLUMN silver.account_edge_daily.is_cross_bank IS 'Whether this pair spans two different banks';

CREATE TABLE silver.transaction_ext_amlgentex (
    txn_id                             text             NOT NULL,
    business_date                      date             NOT NULL,
    from_balance_before                numeric(18,4)   ,
    from_balance_after                 numeric(18,4)   ,
    to_balance_before                  numeric(18,4)   ,
    to_balance_after                   numeric(18,4)   ,
    from_days_in_bank                  integer         ,
    to_days_in_bank                    integer         ,
    from_phone_changes                 integer         ,
    to_phone_changes                   integer         ,
    flow_kind                          text             NOT NULL,
    PRIMARY KEY (txn_id)
);
COMMENT ON TABLE silver.transaction_ext_amlgentex IS 'EXTENSION TABLE, AMLGentex only. Balance columns and account age. GRAIN: one transaction (1-1 with transaction). PARTITION: business_date';
COMMENT ON COLUMN silver.transaction_ext_amlgentex.txn_id IS 'The 1-1 join key';
COMMENT ON COLUMN silver.transaction_ext_amlgentex.business_date IS 'Repeated so the join stays inside one partition';
COMMENT ON COLUMN silver.transaction_ext_amlgentex.from_balance_before IS 'Balance of the sender before the transaction';
COMMENT ON COLUMN silver.transaction_ext_amlgentex.from_balance_after IS 'Balance of the sender after the transaction';
COMMENT ON COLUMN silver.transaction_ext_amlgentex.to_balance_before IS 'Balance of the receiver before; use it only for features of the receiving account itself';
COMMENT ON COLUMN silver.transaction_ext_amlgentex.to_balance_after IS 'Balance of the receiver after; never use it as a feature for the sender';
COMMENT ON COLUMN silver.transaction_ext_amlgentex.from_days_in_bank IS 'Age of the sending account';
COMMENT ON COLUMN silver.transaction_ext_amlgentex.to_days_in_bank IS 'Age of the receiving account';
COMMENT ON COLUMN silver.transaction_ext_amlgentex.from_phone_changes IS 'How many times the sender changed phone number';
COMMENT ON COLUMN silver.transaction_ext_amlgentex.to_phone_changes IS 'How many times the receiver changed phone number';
COMMENT ON COLUMN silver.transaction_ext_amlgentex.flow_kind IS 'TRANSFER, CASH, INCOME, SPENDING, OPENING_BALANCE';

CREATE TABLE silver.account_ext_amlgentex (
    account_key                        text             NOT NULL,
    age                                integer         ,
    salary                             numeric(18,4)   ,
    init_balance                       numeric(18,4)   ,
    city                               text            ,
    customer_name                      text            ,
    PRIMARY KEY (account_key)
);
COMMENT ON TABLE silver.account_ext_amlgentex IS 'EXTENSION TABLE, AMLGentex only. Customer KYC data. GRAIN: one account (1-1 with account)';
COMMENT ON COLUMN silver.account_ext_amlgentex.account_key IS 'The 1-1 join key';
COMMENT ON COLUMN silver.account_ext_amlgentex.age IS 'Customer age';
COMMENT ON COLUMN silver.account_ext_amlgentex.salary IS 'Declared income';
COMMENT ON COLUMN silver.account_ext_amlgentex.init_balance IS 'Opening balance';
COMMENT ON COLUMN silver.account_ext_amlgentex.city IS 'A synthetic city; not a country, so it cannot be used for rule R4';
COMMENT ON COLUMN silver.account_ext_amlgentex.customer_name IS 'The generated name, used by UC2';

CREATE TABLE silver.account_ext_ibm (
    account_key                        text             NOT NULL,
    entity_name                        text             NOT NULL,
    entity_type                        text             NOT NULL,
    PRIMARY KEY (account_key)
);
COMMENT ON TABLE silver.account_ext_ibm IS 'EXTENSION TABLE, IBM only. The entity that owns the account, read from HI-Large_accounts.csv. GRAIN: one account (1-1 with account)';
COMMENT ON COLUMN silver.account_ext_ibm.account_key IS 'The 1-1 join key';
COMMENT ON COLUMN silver.account_ext_ibm.entity_name IS 'Entity name as it appears in the file, e.g. Corporation #82502';
COMMENT ON COLUMN silver.account_ext_ibm.entity_type IS 'Parsed from the entity name. The file uses six: CORPORATION, PARTNERSHIP, SOLE_PROPRIETORSHIP, INDIVIDUAL, DIRECT and COUNTRY. INDIVIDUAL is the only natural person';

CREATE TABLE silver.bank_ibm (
    variant                            text             NOT NULL,
    bank_id                            text             NOT NULL,
    bank_name                          text             NOT NULL,
    bank_country                       text            ,
    bank_country_source                text             NOT NULL,
    bank_category                      text             NOT NULL,
    PRIMARY KEY (variant, bank_id)
);
COMMENT ON TABLE silver.bank_ibm IS 'IBM only. The bank dimension read from the accounts file: 122,333 banks in HI-Large under 80,180 distinct names, so a name does not identify a bank. GRAIN: one bank';
COMMENT ON COLUMN silver.bank_ibm.variant IS 'Which IBM variant the bank belongs to, such as HI-Large';
COMMENT ON COLUMN silver.bank_ibm.bank_id IS 'Numeric bank id, the value from_bank and to_bank carry';
COMMENT ON COLUMN silver.bank_ibm.bank_name IS 'Bank name, e.g. Portugal Bank #500, Savings Bank of Seattle or Crytpo Bank #228';
COMMENT ON COLUMN silver.bank_ibm.bank_country IS 'The jurisdiction. NULL when none could be established';
COMMENT ON COLUMN silver.bank_ibm.bank_country_source IS 'How bank_country was obtained. EXPLICIT: the name names the country, 59.9 percent of accounts. INFERRED_US: a US naming style such as Savings Bank of Seattle or Acme Federal Bank, 37.8 percent. NONE: neither';
COMMENT ON COLUMN silver.bank_ibm.bank_category IS 'BANK, or CRYPTO_EXCHANGE for the 220,335 accounts whose bank is named Crytpo Bank. Note the spelling Crytpo, which is how the source file writes it';

CREATE TABLE silver.transaction_ext_ibm (
    txn_id                             text             NOT NULL,
    business_date                      date             NOT NULL,
    amount_received                    numeric(18,4)   ,
    receiving_currency                 text            ,
    is_fx                              boolean          NOT NULL,
    PRIMARY KEY (txn_id)
);
COMMENT ON TABLE silver.transaction_ext_ibm IS 'EXTENSION TABLE, IBM only. Currency-exchange columns. GRAIN: one transaction (1-1 with transaction). PARTITION: business_date';
COMMENT ON COLUMN silver.transaction_ext_ibm.txn_id IS 'The 1-1 join key';
COMMENT ON COLUMN silver.transaction_ext_ibm.business_date IS 'Repeated so the join stays inside one partition';
COMMENT ON COLUMN silver.transaction_ext_ibm.amount_received IS 'The amount the receiving side actually received';
COMMENT ON COLUMN silver.transaction_ext_ibm.receiving_currency IS 'Currency on the receiving side';
COMMENT ON COLUMN silver.transaction_ext_ibm.is_fx IS 'The sending currency differs from the receiving currency';

CREATE TABLE labels.laundering_pattern (
    pattern_id                         text             NOT NULL,
    account_key                        text             NOT NULL,
    pattern_type                       text             NOT NULL,
    is_main                            boolean         ,
    phase                              integer         ,
    first_date                         date             NOT NULL,
    last_date                          date             NOT NULL,
    PRIMARY KEY (pattern_id, account_key)
);
COMMENT ON TABLE labels.laundering_pattern IS 'Case-level ground truth, used to measure the recall of UC4. GRAIN: one account inside one laundering case';
COMMENT ON COLUMN labels.laundering_pattern.pattern_id IS 'Laundering case id';
COMMENT ON COLUMN labels.laundering_pattern.account_key IS 'A participating account';
COMMENT ON COLUMN labels.laundering_pattern.pattern_type IS 'fan_in, fan_out, cycle, scatter_gather...';
COMMENT ON COLUMN labels.laundering_pattern.is_main IS 'The ringleader of the case; NULL for IBM';
COMMENT ON COLUMN labels.laundering_pattern.phase IS 'Laundering phase; NULL for IBM';
COMMENT ON COLUMN labels.laundering_pattern.first_date IS 'The first day of the case';
COMMENT ON COLUMN labels.laundering_pattern.last_date IS 'The last day of the case';

CREATE TABLE labels.txn_label (
    txn_id                             text             NOT NULL,
    business_date                      date             NOT NULL,
    is_sar                             boolean          NOT NULL,
    typology                           text            ,
    pattern_id                         text            ,
    label_semantics                    text             NOT NULL,
    PRIMARY KEY (txn_id)
);
COMMENT ON TABLE labels.txn_label IS 'The raw transaction-level label. Only the UC5 simulator and UC6 may read this schema. GRAIN: one transaction and its label. PARTITION: business_date';
COMMENT ON COLUMN labels.txn_label.txn_id IS 'Join key to the transaction';
COMMENT ON COLUMN labels.txn_label.business_date IS 'Business day';
COMMENT ON COLUMN labels.txn_label.is_sar IS 'The transaction belongs to a laundering case';
COMMENT ON COLUMN labels.txn_label.typology IS 'The laundering typology; UNKNOWN when IBM cannot attach the row to any case';
COMMENT ON COLUMN labels.txn_label.pattern_id IS 'Laundering case id';
COMMENT ON COLUMN labels.txn_label.label_semantics IS 'IN_PATTERN (AMLGentex) or TRANSITIVE (IBM)';

CREATE TABLE labels.normal_pattern (
    pattern_id                         text             NOT NULL,
    account_key                        text             NOT NULL,
    pattern_type                       text             NOT NULL,
    is_main                            boolean         ,
    PRIMARY KEY (pattern_id, account_key)
);
COMMENT ON TABLE labels.normal_pattern IS 'LEGITIMATE behaviour labels, AMLGentex only. Lets UC6 break false alerts down by kind of normal behaviour. GRAIN: one account inside one legitimate pattern';
COMMENT ON COLUMN labels.normal_pattern.pattern_id IS 'Legitimate pattern id';
COMMENT ON COLUMN labels.normal_pattern.account_key IS 'A participating account';
COMMENT ON COLUMN labels.normal_pattern.pattern_type IS 'single, fan_out payroll, periodical...';
COMMENT ON COLUMN labels.normal_pattern.is_main IS 'Ringleader';

CREATE TABLE labels.account_label_daily (
    account_key                        text             NOT NULL,
    business_date                      date             NOT NULL,
    is_sar_day                         boolean          NOT NULL,
    typologies                         text[]          ,
    n_sar_tx                           integer          NOT NULL,
    PRIMARY KEY (account_key, business_date)
);
COMMENT ON TABLE labels.account_label_daily IS 'The label at the grain the account-day model needs. Only the days on which the account took part in a labelled transaction have a row; a day without a row is a day without a label. GRAIN: one account on one day. PARTITION: business_date';
COMMENT ON COLUMN labels.account_label_daily.account_key IS 'Account';
COMMENT ON COLUMN labels.account_label_daily.business_date IS 'Business day';
COMMENT ON COLUMN labels.account_label_daily.is_sar_day IS 'Took part in at least one labelled transaction that day, as sender or receiver; the table holds only such days, so every row is true';
COMMENT ON COLUMN labels.account_label_daily.typologies IS 'The typologies that appeared that day';
COMMENT ON COLUMN labels.account_label_daily.n_sar_tx IS 'Labelled transactions of the account that day, a transfer to itself counted once';

CREATE TABLE labels.screening_truth (
    account_key                        text             NOT NULL,
    planted_entity_id                  text             NOT NULL,
    planted_snapshot_date              date             NOT NULL,
    perturbation_type                  text             NOT NULL,
    PRIMARY KEY (account_key)
);
COMMENT ON TABLE labels.screening_truth IS 'Answer key for UC2, one per source. For IBM the planting is by entity, so every account of a planted entity has a row. GRAIN: one account with a planted sanctions name';
COMMENT ON COLUMN labels.screening_truth.account_key IS 'Account';
COMMENT ON COLUMN labels.screening_truth.planted_entity_id IS 'Id of the planted OpenSanctions entity';
COMMENT ON COLUMN labels.screening_truth.planted_snapshot_date IS 'The OpenSanctions snapshot the name was taken from (S0); screening is scored against this snapshot';
COMMENT ON COLUMN labels.screening_truth.perturbation_type IS 'How the planted name was altered, so UC6 can measure recall per alteration type';

CREATE TABLE features.account_daily_agg (
    account_key                        text             NOT NULL,
    business_date                      date             NOT NULL,
    n_in                               integer          NOT NULL,
    n_out                              integer          NOT NULL,
    amt_in                             numeric(18,4)    NOT NULL,
    amt_out                            numeric(18,4)    NOT NULL,
    n_cash_in                          integer          NOT NULL,
    n_cash_out                         integer          NOT NULL,
    amt_cash_in                        numeric(18,4)    NOT NULL,
    amt_cash_out                       numeric(18,4)    NOT NULL,
    n_cross_bank_in                    integer          NOT NULL,
    n_cross_bank_out                   integer          NOT NULL,
    n_cpty_in                          integer          NOT NULL,
    n_cpty_out                         integer          NOT NULL,
    n_new_cpty_in                      integer          NOT NULL,
    n_new_cpty_out                     integer          NOT NULL,
    PRIMARY KEY (account_key, business_date)
);
COMMENT ON TABLE features.account_daily_agg IS 'Intermediate table: transactions totalled per account per day. The window features roll up from here. GRAIN: one account on one day. PARTITION: business_date';
COMMENT ON COLUMN features.account_daily_agg.account_key IS 'Account';
COMMENT ON COLUMN features.account_daily_agg.business_date IS 'Business day';
COMMENT ON COLUMN features.account_daily_agg.n_in IS 'Incoming transactions';
COMMENT ON COLUMN features.account_daily_agg.n_out IS 'Outgoing transactions';
COMMENT ON COLUMN features.account_daily_agg.amt_in IS 'Total money in';
COMMENT ON COLUMN features.account_daily_agg.amt_out IS 'Total money out';
COMMENT ON COLUMN features.account_daily_agg.n_cash_in IS 'Incoming cash transactions';
COMMENT ON COLUMN features.account_daily_agg.n_cash_out IS 'Outgoing cash transactions';
COMMENT ON COLUMN features.account_daily_agg.amt_cash_in IS 'Total cash in';
COMMENT ON COLUMN features.account_daily_agg.amt_cash_out IS 'Total cash out';
COMMENT ON COLUMN features.account_daily_agg.n_cross_bank_in IS 'Incoming cross-bank transactions';
COMMENT ON COLUMN features.account_daily_agg.n_cross_bank_out IS 'Outgoing cross-bank transactions';
COMMENT ON COLUMN features.account_daily_agg.n_cpty_in IS 'Distinct counterparties on the incoming side';
COMMENT ON COLUMN features.account_daily_agg.n_cpty_out IS 'Distinct counterparties on the outgoing side';
COMMENT ON COLUMN features.account_daily_agg.n_new_cpty_in IS 'Counterparties transacted with for the first time, incoming';
COMMENT ON COLUMN features.account_daily_agg.n_new_cpty_out IS 'Counterparties transacted with for the first time, outgoing';

CREATE TABLE features.account_daily_agg_ext_amlgentex (
    account_key                        text             NOT NULL,
    business_date                      date             NOT NULL,
    balance_open                       numeric(18,4)   ,
    balance_close                      numeric(18,4)   ,
    balance_min                        numeric(18,4)   ,
    amt_income                         numeric(18,4)   ,
    amt_spending                       numeric(18,4)   ,
    days_in_bank                       integer         ,
    phone_changes                      integer         ,
    PRIMARY KEY (account_key, business_date)
);
COMMENT ON TABLE features.account_daily_agg_ext_amlgentex IS 'EXTENSION TABLE, AMLGentex only. The part of the aggregation that needs balances. GRAIN: one account on one day. PARTITION: business_date';
COMMENT ON COLUMN features.account_daily_agg_ext_amlgentex.account_key IS 'Account';
COMMENT ON COLUMN features.account_daily_agg_ext_amlgentex.business_date IS 'Business day';
COMMENT ON COLUMN features.account_daily_agg_ext_amlgentex.balance_open IS 'Opening balance of the day';
COMMENT ON COLUMN features.account_daily_agg_ext_amlgentex.balance_close IS 'Closing balance';
COMMENT ON COLUMN features.account_daily_agg_ext_amlgentex.balance_min IS 'Lowest balance during the day';
COMMENT ON COLUMN features.account_daily_agg_ext_amlgentex.amt_income IS 'Income during the day';
COMMENT ON COLUMN features.account_daily_agg_ext_amlgentex.amt_spending IS 'Money spent outside the system that day';
COMMENT ON COLUMN features.account_daily_agg_ext_amlgentex.days_in_bank IS 'Account age as of this day';
COMMENT ON COLUMN features.account_daily_agg_ext_amlgentex.phone_changes IS 'Phone changes up to this day';

CREATE TABLE features.account_counterparty_daily (
    account_key                        text             NOT NULL,
    cpty_account_key                   text             NOT NULL,
    direction                          text             NOT NULL,
    business_date                      date             NOT NULL,
    n_tx                               integer          NOT NULL,
    amt_base                           numeric(18,4)    NOT NULL,
    PRIMARY KEY (account_key, cpty_account_key, direction, business_date)
);
COMMENT ON TABLE features.account_counterparty_daily IS 'Used to count distinct counterparties over a window, which cannot be summed from account_daily_agg. GRAIN: one pair of accounts and one direction of money on one day. PARTITION: business_date';
COMMENT ON COLUMN features.account_counterparty_daily.account_key IS 'Account';
COMMENT ON COLUMN features.account_counterparty_daily.cpty_account_key IS 'Counterparty';
COMMENT ON COLUMN features.account_counterparty_daily.direction IS 'IN or OUT';
COMMENT ON COLUMN features.account_counterparty_daily.business_date IS 'Business day';
COMMENT ON COLUMN features.account_counterparty_daily.n_tx IS 'Transactions that day';
COMMENT ON COLUMN features.account_counterparty_daily.amt_base IS 'Total converted amount';

CREATE TABLE features.account_counterparty (
    account_key                        text             NOT NULL,
    cpty_account_key                   text             NOT NULL,
    direction                          text             NOT NULL,
    first_date                         date             NOT NULL,
    last_date                          date             NOT NULL,
    n_tx_total                         integer          NOT NULL,
    amt_total                          numeric(18,4)    NOT NULL,
    PRIMARY KEY (account_key, cpty_account_key, direction)
);
COMMENT ON TABLE features.account_counterparty IS 'State table saying which counterparty is new. Re-running an old day must rebuild it from account_counterparty_daily. GRAIN: one pair of accounts and one direction of money (current state)';
COMMENT ON COLUMN features.account_counterparty.account_key IS 'Account';
COMMENT ON COLUMN features.account_counterparty.cpty_account_key IS 'Counterparty';
COMMENT ON COLUMN features.account_counterparty.direction IS 'IN or OUT';
COMMENT ON COLUMN features.account_counterparty.first_date IS 'The first day this counterparty was transacted with';
COMMENT ON COLUMN features.account_counterparty.last_date IS 'Most recent day';
COMMENT ON COLUMN features.account_counterparty.n_tx_total IS 'Total transactions';
COMMENT ON COLUMN features.account_counterparty.amt_total IS 'Total amount';

CREATE TABLE features.account_txn_window_daily (
    account_key                        text             NOT NULL,
    business_date                      date             NOT NULL,
    n_in_1d                            integer          NOT NULL,
    n_out_1d                           integer          NOT NULL,
    n_cash_1d                          integer          NOT NULL,
    amt_in_7d                          numeric(18,4)    NOT NULL,
    amt_out_7d                         numeric(18,4)    NOT NULL,
    pass_through_7d                    double precision NOT NULL,
    uniq_cpty_in_7d                    integer          NOT NULL,
    uniq_cpty_out_7d                   integer          NOT NULL,
    new_cpty_in_7d                     integer          NOT NULL,
    new_cpty_out_7d                    integer          NOT NULL,
    cross_bank_share_7d                double precision NOT NULL,
    amt_in_30d                         numeric(18,4)    NOT NULL,
    amt_out_30d                        numeric(18,4)    NOT NULL,
    uniq_cpty_out_30d                  integer          NOT NULL,
    cash_share_30d                     double precision NOT NULL,
    window_complete_30d                boolean          NOT NULL,
    feature_version                    text             NOT NULL,
    PRIMARY KEY (account_key, business_date)
);
COMMENT ON TABLE features.account_txn_window_daily IS 'The main feature table: 1, 7 and 30-day windows. Uses only data up to the end of business_date (point-in-time). GRAIN: one account on one day. PARTITION: business_date';
COMMENT ON COLUMN features.account_txn_window_daily.account_key IS 'Account';
COMMENT ON COLUMN features.account_txn_window_daily.business_date IS 'The day the feature is cut off';
COMMENT ON COLUMN features.account_txn_window_daily.n_in_1d IS 'Incoming transactions in 1 day';
COMMENT ON COLUMN features.account_txn_window_daily.n_out_1d IS 'Outgoing transactions in 1 day';
COMMENT ON COLUMN features.account_txn_window_daily.n_cash_1d IS 'Cash transactions in 1 day; the input for rule R1';
COMMENT ON COLUMN features.account_txn_window_daily.amt_in_7d IS 'Total money in over 7 days';
COMMENT ON COLUMN features.account_txn_window_daily.amt_out_7d IS 'Total money out over 7 days';
COMMENT ON COLUMN features.account_txn_window_daily.pass_through_7d IS 'Money out over money in; the main signal behind the IBM variant of rule R2';
COMMENT ON COLUMN features.account_txn_window_daily.uniq_cpty_in_7d IS 'Distinct incoming counterparties, 7 days';
COMMENT ON COLUMN features.account_txn_window_daily.uniq_cpty_out_7d IS 'Distinct outgoing counterparties, 7 days';
COMMENT ON COLUMN features.account_txn_window_daily.new_cpty_in_7d IS 'New incoming counterparties, 7 days';
COMMENT ON COLUMN features.account_txn_window_daily.new_cpty_out_7d IS 'New outgoing counterparties, 7 days';
COMMENT ON COLUMN features.account_txn_window_daily.cross_bank_share_7d IS 'Share of cross-bank transactions, 7 days';
COMMENT ON COLUMN features.account_txn_window_daily.amt_in_30d IS 'Total money in over 30 days';
COMMENT ON COLUMN features.account_txn_window_daily.amt_out_30d IS 'Total money out over 30 days';
COMMENT ON COLUMN features.account_txn_window_daily.uniq_cpty_out_30d IS 'Distinct outgoing counterparties, 30 days';
COMMENT ON COLUMN features.account_txn_window_daily.cash_share_30d IS 'Share of cash transactions, 30 days';
COMMENT ON COLUMN features.account_txn_window_daily.window_complete_30d IS 'false when there is less than 30 days of history; such rows are excluded from the training set';
COMMENT ON COLUMN features.account_txn_window_daily.feature_version IS 'Version of the feature formulas';

CREATE TABLE features.account_graph_daily (
    account_key                        text             NOT NULL,
    business_date                      date             NOT NULL,
    in_deg_7d                          integer          NOT NULL,
    out_deg_7d                         integer          NOT NULL,
    two_hop_out_7d                     integer          NOT NULL,
    in_cycle_7d                        boolean          NOT NULL,
    n_pattern_hits_7d                  integer          NOT NULL,
    feature_version                    text             NOT NULL,
    PRIMARY KEY (account_key, business_date)
);
COMMENT ON TABLE features.account_graph_daily IS 'Graph features over a 7-day window. GRAIN: one account on one day. PARTITION: business_date';
COMMENT ON COLUMN features.account_graph_daily.account_key IS 'Account';
COMMENT ON COLUMN features.account_graph_daily.business_date IS 'The day the feature is cut off';
COMMENT ON COLUMN features.account_graph_daily.in_deg_7d IS 'In-degree';
COMMENT ON COLUMN features.account_graph_daily.out_deg_7d IS 'Out-degree';
COMMENT ON COLUMN features.account_graph_daily.two_hop_out_7d IS 'Accounts two hops away along the outgoing direction';
COMMENT ON COLUMN features.account_graph_daily.in_cycle_7d IS 'Sits on a cycle of at most 5 edges';
COMMENT ON COLUMN features.account_graph_daily.n_pattern_hits_7d IS 'Graph patterns found by UC4 that contain this account';
COMMENT ON COLUMN features.account_graph_daily.feature_version IS 'Formula version';

CREATE TABLE features.account_profile_daily_ext_amlgentex (
    account_key                        text             NOT NULL,
    business_date                      date             NOT NULL,
    age                                integer         ,
    salary                             numeric(18,4)   ,
    days_in_bank                       integer         ,
    phone_changes_30d                  integer         ,
    avg_balance_30d                    numeric(18,4)   ,
    min_balance_7d                     numeric(18,4)   ,
    balance_after_ratio_1d             double precision,
    spend_income_ratio_30d             double precision,
    feature_version                    text             NOT NULL,
    PRIMARY KEY (account_key, business_date)
);
COMMENT ON TABLE features.account_profile_daily_ext_amlgentex IS 'EXTENSION TABLE, AMLGentex only. Features from KYC and balances; the strongest feature group this source offers. GRAIN: one account on one day. PARTITION: business_date';
COMMENT ON COLUMN features.account_profile_daily_ext_amlgentex.account_key IS 'Account';
COMMENT ON COLUMN features.account_profile_daily_ext_amlgentex.business_date IS 'The day the feature is cut off';
COMMENT ON COLUMN features.account_profile_daily_ext_amlgentex.age IS 'Customer age';
COMMENT ON COLUMN features.account_profile_daily_ext_amlgentex.salary IS 'Income';
COMMENT ON COLUMN features.account_profile_daily_ext_amlgentex.days_in_bank IS 'Account age';
COMMENT ON COLUMN features.account_profile_daily_ext_amlgentex.phone_changes_30d IS 'Phone changes within 30 days';
COMMENT ON COLUMN features.account_profile_daily_ext_amlgentex.avg_balance_30d IS 'Average balance over 30 days';
COMMENT ON COLUMN features.account_profile_daily_ext_amlgentex.min_balance_7d IS 'Lowest balance over 7 days';
COMMENT ON COLUMN features.account_profile_daily_ext_amlgentex.balance_after_ratio_1d IS 'Closing balance over money in; the main signal behind the AMLGentex variant of rule R2';
COMMENT ON COLUMN features.account_profile_daily_ext_amlgentex.spend_income_ratio_30d IS 'Spending over income, 30 days';
COMMENT ON COLUMN features.account_profile_daily_ext_amlgentex.feature_version IS 'Formula version';

CREATE TABLE features.alert_features (
    alert_id                           text             NOT NULL,
    account_key                        text             NOT NULL,
    business_date                      date             NOT NULL,
    rule_id                            text             NOT NULL,
    n_rules_distinct_7d                integer          NOT NULL,
    n_typology_rules_7d                integer          NOT NULL,
    amount_total                       numeric(18,4)    NOT NULL,
    risk_tier                          text            ,
    feature_version                    text             NOT NULL,
    PRIMARY KEY (alert_id)
);
COMMENT ON TABLE features.alert_features IS 'Alert-level features for the ranking model. Does not copy account features but joins them on (account_key, business_date). GRAIN: one alert. PARTITION: business_date';
COMMENT ON COLUMN features.alert_features.alert_id IS 'The alert being scored';
COMMENT ON COLUMN features.alert_features.account_key IS 'The account that was alerted on';
COMMENT ON COLUMN features.alert_features.business_date IS 'The day the alert was raised';
COMMENT ON COLUMN features.alert_features.rule_id IS 'The rule that raised the alert';
COMMENT ON COLUMN features.alert_features.n_rules_distinct_7d IS 'Distinct rules that fired on this account within 7 days';
COMMENT ON COLUMN features.alert_features.n_typology_rules_7d IS 'How many different rule groups fired, counted from rule_id and not from the label, so the label does not leak';
COMMENT ON COLUMN features.alert_features.amount_total IS 'Total amount of the transactions that triggered the alert';
COMMENT ON COLUMN features.alert_features.risk_tier IS 'Risk tier of the customer; NULL for IBM, which does not run UC1';
COMMENT ON COLUMN features.alert_features.feature_version IS 'Formula version';

CREATE TABLE features.feature_stats_daily (
    feature_name                       text             NOT NULL,
    business_date                      date             NOT NULL,
    n_rows                             bigint           NOT NULL,
    null_rate                          double precision NOT NULL,
    mean                               double precision,
    p01                                double precision,
    p50                                double precision,
    p99                                double precision,
    histogram                          text[]          ,
    feature_version                    text             NOT NULL,
    PRIMARY KEY (feature_name, business_date)
);
COMMENT ON TABLE features.feature_stats_daily IS 'The distribution of each feature per day; the input for the PSI calculation. GRAIN: one feature on one day. PARTITION: business_date';
COMMENT ON COLUMN features.feature_stats_daily.feature_name IS 'Feature name';
COMMENT ON COLUMN features.feature_stats_daily.business_date IS 'Date';
COMMENT ON COLUMN features.feature_stats_daily.n_rows IS 'Row count';
COMMENT ON COLUMN features.feature_stats_daily.null_rate IS 'Null rate';
COMMENT ON COLUMN features.feature_stats_daily.mean IS 'Mean';
COMMENT ON COLUMN features.feature_stats_daily.p01 IS '1st percentile';
COMMENT ON COLUMN features.feature_stats_daily.p50 IS 'Median';
COMMENT ON COLUMN features.feature_stats_daily.p99 IS '99th percentile';
COMMENT ON COLUMN features.feature_stats_daily.histogram IS 'Histogram used to compute PSI';
COMMENT ON COLUMN features.feature_stats_daily.feature_version IS 'Formula version';

CREATE TABLE gold.customer_risk_daily (
    account_key                        text             NOT NULL,
    business_date                      date             NOT NULL,
    score_profile                      double precision NOT NULL,
    score_channel                      double precision NOT NULL,
    score_behavior                     double precision NOT NULL,
    risk_score                         double precision NOT NULL,
    risk_tier                          text             NOT NULL,
    scorecard_version                  text             NOT NULL,
    PRIMARY KEY (account_key, business_date)
);
COMMENT ON TABLE gold.customer_risk_daily IS 'UC1, AMLGentex only. Risk tier of the customer plus the component scores that explain it. GRAIN: one account on one day. PARTITION: business_date';
COMMENT ON COLUMN gold.customer_risk_daily.account_key IS 'Account';
COMMENT ON COLUMN gold.customer_risk_daily.business_date IS 'Cut-off date';
COMMENT ON COLUMN gold.customer_risk_daily.score_profile IS 'Score from the customer profile';
COMMENT ON COLUMN gold.customer_risk_daily.score_channel IS 'Channel score: cash, cross-bank';
COMMENT ON COLUMN gold.customer_risk_daily.score_behavior IS 'Behaviour score: counterparty count, volume';
COMMENT ON COLUMN gold.customer_risk_daily.risk_score IS 'The sum of the three component scores';
COMMENT ON COLUMN gold.customer_risk_daily.risk_tier IS 'LOW, MEDIUM, HIGH';
COMMENT ON COLUMN gold.customer_risk_daily.scorecard_version IS 'Scorecard version';

CREATE TABLE gold.screening_hit (
    hit_id                             text             NOT NULL,
    business_date                      date             NOT NULL,
    account_key                        text             NOT NULL,
    entity_id                          text             NOT NULL,
    name_matched                       text             NOT NULL,
    match_score                        double precision NOT NULL,
    list_snapshot_date                 date             NOT NULL,
    status                             text             NOT NULL,
    PRIMARY KEY (hit_id)
);
COMMENT ON TABLE gold.screening_hit IS 'UC2, both sources. Fuzzy name matches against OpenSanctions. GRAIN: one match between an account and an entity on a list. PARTITION: business_date';
COMMENT ON COLUMN gold.screening_hit.hit_id IS 'UUID';
COMMENT ON COLUMN gold.screening_hit.business_date IS 'Screening date';
COMMENT ON COLUMN gold.screening_hit.account_key IS 'Account';
COMMENT ON COLUMN gold.screening_hit.entity_id IS 'The entity on the list';
COMMENT ON COLUMN gold.screening_hit.name_matched IS 'The matched name';
COMMENT ON COLUMN gold.screening_hit.match_score IS 'Similarity score';
COMMENT ON COLUMN gold.screening_hit.list_snapshot_date IS 'The list version that was used';
COMMENT ON COLUMN gold.screening_hit.status IS 'PENDING, CONFIRMED, DISMISSED';

CREATE TABLE gold.alert_raw (
    alert_id                           text             NOT NULL,
    business_date                      date             NOT NULL,
    account_key                        text             NOT NULL,
    detector                           text             NOT NULL,
    rule_id                            text             NOT NULL,
    rule_version                       text             NOT NULL,
    variant                            text            ,
    observed_value                     jsonb            NOT NULL,
    threshold                          jsonb            NOT NULL,
    txn_ids                            text[]           NOT NULL,
    is_shadow                          boolean          NOT NULL,
    PRIMARY KEY (alert_id)
);
COMMENT ON TABLE gold.alert_raw IS 'Raw alerts, append only. Holds enough to explain an alert to an auditor without re-running the pipeline. GRAIN: one alert: one rule matching one account on one day. PARTITION: business_date';
COMMENT ON COLUMN gold.alert_raw.alert_id IS 'UUID';
COMMENT ON COLUMN gold.alert_raw.business_date IS 'The day the alert was raised';
COMMENT ON COLUMN gold.alert_raw.account_key IS 'The account that was alerted on';
COMMENT ON COLUMN gold.alert_raw.detector IS 'SCREENING, RULE, GRAPH or ML';
COMMENT ON COLUMN gold.alert_raw.rule_id IS 'Rule or pattern type';
COMMENT ON COLUMN gold.alert_raw.rule_version IS 'The parameter version in force when the alert was raised';
COMMENT ON COLUMN gold.alert_raw.variant IS 'Which variant computes it, e.g. balance or flow';
COMMENT ON COLUMN gold.alert_raw.observed_value IS 'The value actually observed';
COMMENT ON COLUMN gold.alert_raw.threshold IS 'The threshold applied';
COMMENT ON COLUMN gold.alert_raw.txn_ids IS 'The transactions that triggered the alert, as evidence';
COMMENT ON COLUMN gold.alert_raw.is_shadow IS 'true when raised by a rule version on trial; such alerts never enter the UC5 queue';

CREATE TABLE gold.graph_pattern_hit (
    hit_id                             text             NOT NULL,
    business_date                      date             NOT NULL,
    pattern_type                       text             NOT NULL,
    pattern_version                    text             NOT NULL,
    account_key                        text             NOT NULL,
    account_keys                       text[]           NOT NULL,
    first_day                          date             NOT NULL,
    amount_sent                        numeric(18,4)    NOT NULL,
    amount_arrived                     numeric(18,4)    NOT NULL,
    txn_ids                            text[]           NOT NULL,
    is_shadow                          boolean          NOT NULL,
    PRIMARY KEY (hit_id)
);
COMMENT ON TABLE gold.graph_pattern_hit IS 'UC4. A suspicious network: the accounts and transactions, as evidence for the investigator. GRAIN: one graph pattern on the day of its last transfer';
COMMENT ON COLUMN gold.graph_pattern_hit.hit_id IS 'Made from the pattern, its version, the accounts and the day';
COMMENT ON COLUMN gold.graph_pattern_hit.business_date IS 'The day of the last transfer, when the pattern is complete';
COMMENT ON COLUMN gold.graph_pattern_hit.pattern_type IS 'CYCLE or SCATTER_GATHER';
COMMENT ON COLUMN gold.graph_pattern_hit.pattern_version IS 'The version of its thresholds';
COMMENT ON COLUMN gold.graph_pattern_hit.account_key IS 'The account the money started from';
COMMENT ON COLUMN gold.graph_pattern_hit.account_keys IS 'All the accounts, in the order of the money';
COMMENT ON COLUMN gold.graph_pattern_hit.first_day IS 'The day of the first transfer';
COMMENT ON COLUMN gold.graph_pattern_hit.amount_sent IS 'What the starting account sent into the pattern';
COMMENT ON COLUMN gold.graph_pattern_hit.amount_arrived IS 'What came out at the end';
COMMENT ON COLUMN gold.graph_pattern_hit.txn_ids IS 'The transactions of the pattern';
COMMENT ON COLUMN gold.graph_pattern_hit.is_shadow IS 'Found by a version on trial';

CREATE TABLE gold.aml_case (
    case_id                            text             NOT NULL,
    opened_date                        date             NOT NULL,
    account_keys                       text[]           NOT NULL,
    n_alerts                           integer          NOT NULL,
    rule_score                         double precision NOT NULL,
    ml_score                           double precision,
    model_version                      text            ,
    priority_rank                      integer          NOT NULL,
    status                             text             NOT NULL,
    sla_due_date                       date            ,
    PRIMARY KEY (case_id)
);
COMMENT ON TABLE gold.aml_case IS 'UC5, AMLGentex only. Groups several alerts from the same network. GRAIN: one investigation case. PARTITION: opened_date';
COMMENT ON COLUMN gold.aml_case.case_id IS 'UUID';
COMMENT ON COLUMN gold.aml_case.opened_date IS 'The day the case was opened';
COMMENT ON COLUMN gold.aml_case.account_keys IS 'The accounts in the network';
COMMENT ON COLUMN gold.aml_case.n_alerts IS 'Alerts merged in';
COMMENT ON COLUMN gold.aml_case.rule_score IS 'Score from a weighted formula over the rules that fired';
COMMENT ON COLUMN gold.aml_case.ml_score IS 'The probability that the case is real, scored by model M1';
COMMENT ON COLUMN gold.aml_case.model_version IS 'Model version resolved by the champion alias';
COMMENT ON COLUMN gold.aml_case.priority_rank IS 'Position in the investigation queue of that day';
COMMENT ON COLUMN gold.aml_case.status IS 'NEW, IN_REVIEW, CLOSED, STR_FILED';
COMMENT ON COLUMN gold.aml_case.sla_due_date IS 'Handling deadline';

CREATE TABLE gold.case_alert (
    case_id                            text             NOT NULL,
    alert_id                           text             NOT NULL,
    PRIMARY KEY (case_id, alert_id)
);
COMMENT ON TABLE gold.case_alert IS 'The link table between cases and alerts. GRAIN: one alert belonging to one case';
COMMENT ON COLUMN gold.case_alert.case_id IS 'Case';
COMMENT ON COLUMN gold.case_alert.alert_id IS 'Alert';

CREATE TABLE gold.case_decision (
    case_id                            text             NOT NULL,
    decision                           text             NOT NULL,
    reason                             text            ,
    decided_at                         timestamp        NOT NULL,
    decided_by                         text            ,
    decision_source                    text             NOT NULL,
    PRIMARY KEY (case_id)
);
COMMENT ON TABLE gold.case_decision IS 'UC5. The outcome and its reason; loaded back from Postgres into the lakehouse. GRAIN: one investigation outcome for one case';
COMMENT ON COLUMN gold.case_decision.case_id IS 'Case';
COMMENT ON COLUMN gold.case_decision.decision IS 'STR_FILED or CLOSED_NO_ACTION';
COMMENT ON COLUMN gold.case_decision.reason IS 'The reason for the outcome';
COMMENT ON COLUMN gold.case_decision.decided_at IS 'When the case was closed';
COMMENT ON COLUMN gold.case_decision.decided_by IS 'Who closed the case';
COMMENT ON COLUMN gold.case_decision.decision_source IS 'SIMULATOR or HUMAN';

CREATE TABLE gold.rule_performance (
    rule_id                            text             NOT NULL,
    rule_version                       text             NOT NULL,
    period_start                       date             NOT NULL,
    period_end                         date             NOT NULL,
    level                              text             NOT NULL,
    n_alerts                           bigint           NOT NULL,
    tp                                 bigint           NOT NULL,
    fp                                 bigint           NOT NULL,
    precision                          double precision NOT NULL,
    unique_tp                          bigint           NOT NULL,
    PRIMARY KEY (rule_id, rule_version, period_start, level)
);
COMMENT ON TABLE gold.rule_performance IS 'UC6. The level column separates transaction-level from account-level measurement; without it the two numbers overwrite each other. GRAIN: one rule version in one period, at one level';
COMMENT ON COLUMN gold.rule_performance.rule_id IS 'Rule';
COMMENT ON COLUMN gold.rule_performance.rule_version IS 'Parameter version';
COMMENT ON COLUMN gold.rule_performance.period_start IS 'Start of the measured period';
COMMENT ON COLUMN gold.rule_performance.period_end IS 'End of the measured period';
COMMENT ON COLUMN gold.rule_performance.level IS 'TXN or ACCOUNT';
COMMENT ON COLUMN gold.rule_performance.n_alerts IS 'Alert count';
COMMENT ON COLUMN gold.rule_performance.tp IS 'Correctly fired';
COMMENT ON COLUMN gold.rule_performance.fp IS 'Wrongly fired';
COMMENT ON COLUMN gold.rule_performance.precision IS 'tp over (tp + fp)';
COMMENT ON COLUMN gold.rule_performance.unique_tp IS 'True positives only this rule caught; a rule near 0 here is a candidate for retirement';

CREATE TABLE gold.typology_coverage (
    period_start                       date             NOT NULL,
    typology                           text             NOT NULL,
    period_end                         date             NOT NULL,
    n_true                             bigint           NOT NULL,
    n_detected                         bigint           NOT NULL,
    recall                             double precision NOT NULL,
    detected_by                        text[]          ,
    PRIMARY KEY (period_start, typology)
);
COMMENT ON TABLE gold.typology_coverage IS 'UC6. Recall per laundering typology, and which rule caught each one. GRAIN: one typology in one period';
COMMENT ON COLUMN gold.typology_coverage.period_start IS 'Start of the measured period';
COMMENT ON COLUMN gold.typology_coverage.typology IS 'Laundering typology';
COMMENT ON COLUMN gold.typology_coverage.period_end IS 'End of the measured period';
COMMENT ON COLUMN gold.typology_coverage.n_true IS 'True cases in the period';
COMMENT ON COLUMN gold.typology_coverage.n_detected IS 'Cases detected';
COMMENT ON COLUMN gold.typology_coverage.recall IS 'n_detected over n_true';
COMMENT ON COLUMN gold.typology_coverage.detected_by IS 'The rules that caught this typology';

CREATE TABLE gold.threshold_experiment (
    experiment_id                      text             NOT NULL,
    param_set_id                       text             NOT NULL,
    rule_id                            text             NOT NULL,
    variant                            text            ,
    params                             text             NOT NULL,
    eval_start                         date             NOT NULL,
    eval_end                           date             NOT NULL,
    alerts_per_day                     double precision NOT NULL,
    tp                                 bigint           NOT NULL,
    precision                          double precision NOT NULL,
    recall                             double precision NOT NULL,
    unique_tp                          bigint           NOT NULL,
    mlflow_run_id                      text            ,
    PRIMARY KEY (experiment_id, param_set_id)
);
COMMENT ON TABLE gold.threshold_experiment IS 'UC6. Backtest results over a parameter grid; the evidence attached to any proposal for a new rule version. GRAIN: one parameter set inside one experiment';
COMMENT ON COLUMN gold.threshold_experiment.experiment_id IS 'Experiment id';
COMMENT ON COLUMN gold.threshold_experiment.param_set_id IS 'Id of the parameter set within the grid';
COMMENT ON COLUMN gold.threshold_experiment.rule_id IS 'The rule under test';
COMMENT ON COLUMN gold.threshold_experiment.variant IS 'Computation variant';
COMMENT ON COLUMN gold.threshold_experiment.params IS 'The parameter set, as JSON';
COMMENT ON COLUMN gold.threshold_experiment.eval_start IS 'Start of validation';
COMMENT ON COLUMN gold.threshold_experiment.eval_end IS 'End of validation';
COMMENT ON COLUMN gold.threshold_experiment.alerts_per_day IS 'Alerts per day';
COMMENT ON COLUMN gold.threshold_experiment.tp IS 'Correctly fired';
COMMENT ON COLUMN gold.threshold_experiment.precision IS 'Precision';
COMMENT ON COLUMN gold.threshold_experiment.recall IS 'Coverage';
COMMENT ON COLUMN gold.threshold_experiment.unique_tp IS 'True positives only this rule caught';
COMMENT ON COLUMN gold.threshold_experiment.mlflow_run_id IS 'The matching MLflow run';

CREATE TABLE gold.fp_by_normal_pattern (
    period_start                       date             NOT NULL,
    rule_id                            text             NOT NULL,
    normal_pattern_type                text             NOT NULL,
    n_fp                               bigint           NOT NULL,
    share_of_fp                        double precision NOT NULL,
    PRIMARY KEY (period_start, rule_id, normal_pattern_type)
);
COMMENT ON TABLE gold.fp_by_normal_pattern IS 'UC6, AMLGentex only. Which kind of legitimate behaviour the false alerts land on. GRAIN: one rule and one legitimate behaviour type in one period';
COMMENT ON COLUMN gold.fp_by_normal_pattern.period_start IS 'Start of the measured period';
COMMENT ON COLUMN gold.fp_by_normal_pattern.rule_id IS 'Rule';
COMMENT ON COLUMN gold.fp_by_normal_pattern.normal_pattern_type IS 'Legitimate behaviour type, e.g. fan_out payroll';
COMMENT ON COLUMN gold.fp_by_normal_pattern.n_fp IS 'False alert count';
COMMENT ON COLUMN gold.fp_by_normal_pattern.share_of_fp IS 'Share of the total false alerts of this rule';

CREATE TABLE gold.model_monitoring (
    model_name                         text             NOT NULL,
    model_version                      text             NOT NULL,
    business_date                      date             NOT NULL,
    n_scored                           bigint           NOT NULL,
    psi_score                          double precision,
    top_drift_features                 text[]          ,
    precision_at_k                     double precision,
    PRIMARY KEY (model_name, model_version, business_date)
);
COMMENT ON TABLE gold.model_monitoring IS 'UC6. PSI and real performance once the labels arrive. GRAIN: one model version on one day. PARTITION: business_date';
COMMENT ON COLUMN gold.model_monitoring.model_name IS 'Model name, e.g. aml_alert_rank';
COMMENT ON COLUMN gold.model_monitoring.model_version IS 'Version in the MLflow registry';
COMMENT ON COLUMN gold.model_monitoring.business_date IS 'Scoring date';
COMMENT ON COLUMN gold.model_monitoring.n_scored IS 'Objects scored';
COMMENT ON COLUMN gold.model_monitoring.psi_score IS 'PSI of the score distribution against training time';
COMMENT ON COLUMN gold.model_monitoring.top_drift_features IS 'The features that drifted most';
COMMENT ON COLUMN gold.model_monitoring.precision_at_k IS 'Backfilled once the labels arrive';

CREATE TABLE ml.trainset_manifest (
    trainset_name                      text             NOT NULL,
    model_name                         text             NOT NULL,
    source_system                      text             NOT NULL,
    feature_set                        text             NOT NULL,
    feature_versions                   text             NOT NULL,
    label_table                        text             NOT NULL,
    train_start                        date             NOT NULL,
    train_end                          date             NOT NULL,
    val_start                          date             NOT NULL,
    val_end                            date             NOT NULL,
    test_start                         date             NOT NULL,
    test_end                           date             NOT NULL,
    gap_days                           integer          NOT NULL,
    input_table_versions               text             NOT NULL,
    created_at                         timestamp        NOT NULL,
    PRIMARY KEY (trainset_name)
);
COMMENT ON TABLE ml.trainset_manifest IS 'Records everything needed to rebuild the exact training set with Delta time travel. GRAIN: one training set that was used';
COMMENT ON COLUMN ml.trainset_manifest.trainset_name IS 'Dataset name';
COMMENT ON COLUMN ml.trainset_manifest.model_name IS 'The model used';
COMMENT ON COLUMN ml.trainset_manifest.source_system IS 'Data source';
COMMENT ON COLUMN ml.trainset_manifest.feature_set IS 'full or common (the shared feature set for cross-domain work)';
COMMENT ON COLUMN ml.trainset_manifest.feature_versions IS 'The version of each feature, as JSON';
COMMENT ON COLUMN ml.trainset_manifest.label_table IS 'The label table that was used';
COMMENT ON COLUMN ml.trainset_manifest.train_start IS 'Start of the training period';
COMMENT ON COLUMN ml.trainset_manifest.train_end IS 'End of the training period';
COMMENT ON COLUMN ml.trainset_manifest.val_start IS 'Start of validation';
COMMENT ON COLUMN ml.trainset_manifest.val_end IS 'End of validation';
COMMENT ON COLUMN ml.trainset_manifest.test_start IS 'Start of test';
COMMENT ON COLUMN ml.trainset_manifest.test_end IS 'End of test';
COMMENT ON COLUMN ml.trainset_manifest.gap_days IS 'Gap between the splits, so a laundering case is not cut in half';
COMMENT ON COLUMN ml.trainset_manifest.input_table_versions IS 'The Delta version of each input table, as JSON';
COMMENT ON COLUMN ml.trainset_manifest.created_at IS 'When the set was frozen';

CREATE TABLE shared.source_registry (
    source_system                      text             NOT NULL,
    catalog_prefix                     text             NOT NULL,
    ts_granularity                     text             NOT NULL,
    has_balance                        boolean          NOT NULL,
    has_kyc                            boolean          NOT NULL,
    label_semantics                    text             NOT NULL,
    base_currency                      text             NOT NULL,
    enabled                            boolean          NOT NULL,
    PRIMARY KEY (source_system)
);
COMMENT ON TABLE shared.source_registry IS 'Source declarations; the tbl() helper and the compatibility check both read this table. GRAIN: one data source';
COMMENT ON COLUMN shared.source_registry.source_system IS 'AMLGENTEX or IBM';
COMMENT ON COLUMN shared.source_registry.catalog_prefix IS 'amlgentex or ibm';
COMMENT ON COLUMN shared.source_registry.ts_granularity IS 'DAY or MINUTE';
COMMENT ON COLUMN shared.source_registry.has_balance IS 'Whether the source has account balances';
COMMENT ON COLUMN shared.source_registry.has_kyc IS 'Whether the source has KYC data';
COMMENT ON COLUMN shared.source_registry.label_semantics IS 'IN_PATTERN or TRANSITIVE';
COMMENT ON COLUMN shared.source_registry.base_currency IS 'The base currency to convert into';
COMMENT ON COLUMN shared.source_registry.enabled IS 'Whether the source is currently active';

CREATE TABLE shared.rule_definition (
    rule_id                            text             NOT NULL,
    name                               text             NOT NULL,
    target_typology                    text            ,
    variants                           text[]           NOT NULL,
    required_tables                    text[]           NOT NULL,
    required_columns                   text[]           NOT NULL,
    PRIMARY KEY (rule_id)
);
COMMENT ON TABLE shared.rule_definition IS 'The rule definition and its data requirements; used to block enabling a rule on a source that lacks the data. GRAIN: one rule (the part that does not vary by source)';
COMMENT ON COLUMN shared.rule_definition.rule_id IS 'Rule id, e.g. R2';
COMMENT ON COLUMN shared.rule_definition.name IS 'Rule name';
COMMENT ON COLUMN shared.rule_definition.target_typology IS 'The typology it targets';
COMMENT ON COLUMN shared.rule_definition.variants IS 'The available variants, e.g. balance and flow';
COMMENT ON COLUMN shared.rule_definition.required_tables IS 'Tables the rule requires';
COMMENT ON COLUMN shared.rule_definition.required_columns IS 'Columns the rule requires';

CREATE TABLE shared.rule_config (
    rule_id                            text             NOT NULL,
    source_system                      text             NOT NULL,
    version                            text             NOT NULL,
    variant                            text             NOT NULL,
    enabled                            boolean          NOT NULL,
    params                             text             NOT NULL,
    status                             text             NOT NULL,
    valid_from                         date             NOT NULL,
    valid_to                           date            ,
    approved_by                        text            ,
    approved_at                        timestamp       ,
    evidence_experiment_id             text            ,
    reason                             text            ,
    PRIMARY KEY (rule_id, source_system, version)
);
COMMENT ON TABLE shared.rule_config IS 'The hand-off point between UC6 and UC3. UC3 running for day D reads the version in force on day D. GRAIN: one parameter version of one rule, for one source';
COMMENT ON COLUMN shared.rule_config.rule_id IS 'Rule id';
COMMENT ON COLUMN shared.rule_config.source_system IS 'The source it applies to; the same rule has different thresholds on the two sources';
COMMENT ON COLUMN shared.rule_config.version IS 'Parameter version';
COMMENT ON COLUMN shared.rule_config.variant IS 'Computation variant';
COMMENT ON COLUMN shared.rule_config.enabled IS 'Whether the rule runs on this source';
COMMENT ON COLUMN shared.rule_config.params IS 'Parameters, as JSON';
COMMENT ON COLUMN shared.rule_config.status IS 'PROPOSED, SHADOW, ACTIVE, RETIRED';
COMMENT ON COLUMN shared.rule_config.valid_from IS 'The date the version takes effect';
COMMENT ON COLUMN shared.rule_config.valid_to IS 'The date it stops applying; NULL means still in force';
COMMENT ON COLUMN shared.rule_config.approved_by IS 'Approver';
COMMENT ON COLUMN shared.rule_config.approved_at IS 'When it was approved';
COMMENT ON COLUMN shared.rule_config.evidence_experiment_id IS 'The backtest experiment that is the evidence';
COMMENT ON COLUMN shared.rule_config.reason IS 'Why the threshold changed';

CREATE TABLE shared.feature_registry (
    feature_name                       text             NOT NULL,
    version                            text             NOT NULL,
    table_name                         text             NOT NULL,
    entity                             text             NOT NULL,
    window_days                        integer         ,
    sources                            text[]           NOT NULL,
    description                        text            ,
    PRIMARY KEY (feature_name, version)
);
COMMENT ON TABLE shared.feature_registry IS 'The feature catalogue. The sources column decides which features may be used in cross-domain evaluation. GRAIN: one feature at one version';
COMMENT ON COLUMN shared.feature_registry.feature_name IS 'Feature name';
COMMENT ON COLUMN shared.feature_registry.version IS 'Version';
COMMENT ON COLUMN shared.feature_registry.table_name IS 'The table the feature lives in';
COMMENT ON COLUMN shared.feature_registry.entity IS 'Entity, e.g. account_key';
COMMENT ON COLUMN shared.feature_registry.window_days IS 'Window length in days';
COMMENT ON COLUMN shared.feature_registry.sources IS 'Which sources have this feature';
COMMENT ON COLUMN shared.feature_registry.description IS 'Description';

CREATE TABLE shared.fx_rate (
    currency                           text             NOT NULL,
    valid_from                         date             NOT NULL,
    base_currency                      text             NOT NULL,
    rate                               numeric(18,8)    NOT NULL,
    PRIMARY KEY (currency, valid_from)
);
COMMENT ON TABLE shared.fx_rate IS 'Self-declared exchange rates, used to convert IBM amounts into one base currency. GRAIN: one currency from one effective date';
COMMENT ON COLUMN shared.fx_rate.currency IS 'Currency';
COMMENT ON COLUMN shared.fx_rate.valid_from IS 'The date the version takes effect';
COMMENT ON COLUMN shared.fx_rate.base_currency IS 'Base currency';
COMMENT ON COLUMN shared.fx_rate.rate IS 'Exchange rate';

CREATE TABLE shared.watchlist_entity (
    entity_id                          text             NOT NULL,
    snapshot_date                      date             NOT NULL,
    entity_type                        text             NOT NULL,
    name                               text             NOT NULL,
    name_norm                          text             NOT NULL,
    aliases                            text[]          ,
    countries                          text[]          ,
    topics                             text[]          ,
    PRIMARY KEY (entity_id, snapshot_date)
);
COMMENT ON TABLE shared.watchlist_entity IS 'Normalised sanctions and PEP list, stored per snapshot so you can tell which version produced a match. GRAIN: one normalised entity in one download. PARTITION: snapshot_date';
COMMENT ON COLUMN shared.watchlist_entity.entity_id IS 'Entity id';
COMMENT ON COLUMN shared.watchlist_entity.snapshot_date IS 'List version';
COMMENT ON COLUMN shared.watchlist_entity.entity_type IS 'A person or an organisation';
COMMENT ON COLUMN shared.watchlist_entity.name IS 'Original name';
COMMENT ON COLUMN shared.watchlist_entity.name_norm IS 'The normalised name: diacritics stripped, lowercased, words sorted';
COMMENT ON COLUMN shared.watchlist_entity.aliases IS 'Alias';
COMMENT ON COLUMN shared.watchlist_entity.countries IS 'Related country';
COMMENT ON COLUMN shared.watchlist_entity.topics IS 'sanction, pep...';

CREATE TABLE shared.opensanctions_raw (
    entity_id                          text             NOT NULL,
    snapshot_date                      date             NOT NULL,
    payload                            text             NOT NULL,
    PRIMARY KEY (entity_id, snapshot_date)
);
COMMENT ON TABLE shared.opensanctions_raw IS 'The OpenSanctions bulk download, kept as-is. GRAIN: one entity in one download. PARTITION: snapshot_date';
COMMENT ON COLUMN shared.opensanctions_raw.entity_id IS 'Entity id';
COMMENT ON COLUMN shared.opensanctions_raw.snapshot_date IS 'Download date';
COMMENT ON COLUMN shared.opensanctions_raw.payload IS 'The original record, as JSON';

CREATE TABLE analysis.cross_domain_eval (
    model_name                         text             NOT NULL,
    train_source                       text             NOT NULL,
    test_source                        text             NOT NULL,
    feature_set                        text             NOT NULL,
    eval_start                         date             NOT NULL,
    eval_end                           date             NOT NULL,
    pr_auc                             double precision NOT NULL,
    k                                  integer          NOT NULL,
    precision_at_k                     double precision NOT NULL,
    mlflow_run_id                      text             NOT NULL,
    PRIMARY KEY (model_name, train_source, test_source, feature_set)
);
COMMENT ON TABLE analysis.cross_domain_eval IS 'The 2x2 matrix: M1 and M2 in-domain, M3 and M4 cross-domain. The only table where a single row needs both sources. GRAIN: one model evaluated on one pair of train and test sources';
COMMENT ON COLUMN analysis.cross_domain_eval.model_name IS 'M1, M2, M3 or M4';
COMMENT ON COLUMN analysis.cross_domain_eval.train_source IS 'The source used for training';
COMMENT ON COLUMN analysis.cross_domain_eval.test_source IS 'The source used for testing';
COMMENT ON COLUMN analysis.cross_domain_eval.feature_set IS 'full or common';
COMMENT ON COLUMN analysis.cross_domain_eval.eval_start IS 'Start of the test period';
COMMENT ON COLUMN analysis.cross_domain_eval.eval_end IS 'End of the test period';
COMMENT ON COLUMN analysis.cross_domain_eval.pr_auc IS 'Area under the precision-recall curve';
COMMENT ON COLUMN analysis.cross_domain_eval.k IS 'Cases handled per day';
COMMENT ON COLUMN analysis.cross_domain_eval.precision_at_k IS 'Precision within the first k cases in the queue';
COMMENT ON COLUMN analysis.cross_domain_eval.mlflow_run_id IS 'MLflow run';

CREATE TABLE shared.ingest_watermark (
    source_object                      text             NOT NULL,
    target_table                       text             NOT NULL,
    watermark_column                   text             NOT NULL,
    watermark_value                    timestamp        NOT NULL,
    last_run_id                        text             NOT NULL,
    rows_loaded                        bigint          ,
    updated_at                         timestamp        NOT NULL,
    PRIMARY KEY (source_object, target_table)
);
COMMENT ON TABLE shared.ingest_watermark IS 'High-water mark for incremental extracts; the Postgres case_mgmt to gold extract reads it and advances it only after the MERGE succeeds. GRAIN: one incremental extract (one source object into one target table)';
COMMENT ON COLUMN shared.ingest_watermark.source_object IS 'The source, e.g. postgres:case_mgmt.aml_case';
COMMENT ON COLUMN shared.ingest_watermark.target_table IS 'Target table, catalog.schema.table';
COMMENT ON COLUMN shared.ingest_watermark.watermark_column IS 'The column used as the watermark, e.g. updated_at';
COMMENT ON COLUMN shared.ingest_watermark.watermark_value IS 'The largest value already loaded';
COMMENT ON COLUMN shared.ingest_watermark.last_run_id IS 'The Airflow run that last advanced the watermark';
COMMENT ON COLUMN shared.ingest_watermark.rows_loaded IS 'Rows loaded by that run';
COMMENT ON COLUMN shared.ingest_watermark.updated_at IS 'When the watermark was advanced';

CREATE TABLE dq.dq_result (
    table_name                         text             NOT NULL,
    business_date                      date             NOT NULL,
    run_id                             text             NOT NULL,
    rule_id                            text             NOT NULL,
    source_system                      text            ,
    contract_id                        text             NOT NULL,
    contract_version                   text             NOT NULL,
    check_type                         text             NOT NULL,
    engine                             text             NOT NULL,
    level                              text             NOT NULL,
    success                            boolean          NOT NULL,
    observed_value                     text            ,
    expected                           text            ,
    unexpected_count                   bigint          ,
    published                          boolean          NOT NULL,
    checked_at                         timestamp        NOT NULL,
    PRIMARY KEY (table_name, business_date, run_id, rule_id)
);
COMMENT ON TABLE dq.dq_result IS 'Data quality results from the GX gate and the project-specific checks; feeds the quality dashboard and DataHub assertions. GRAIN: one check on one table in one run. PARTITION: none (auto compaction)';
COMMENT ON COLUMN dq.dq_result.table_name IS 'Full name of the checked table, catalog.schema.table';
COMMENT ON COLUMN dq.dq_result.business_date IS 'The business day that was checked';
COMMENT ON COLUMN dq.dq_result.run_id IS 'Id of the Airflow run that ran the check';
COMMENT ON COLUMN dq.dq_result.rule_id IS 'Id of the quality rule in the ODCS contract';
COMMENT ON COLUMN dq.dq_result.source_system IS 'AMLGENTEX or IBM; NULL for shared tables';
COMMENT ON COLUMN dq.dq_result.contract_id IS 'Id of the ODCS contract';
COMMENT ON COLUMN dq.dq_result.contract_version IS 'The contract version that was used';
COMMENT ON COLUMN dq.dq_result.check_type IS 'schema, completeness, uniqueness, validity, referential, reconciliation, volume, freshness or label_leak';
COMMENT ON COLUMN dq.dq_result.engine IS 'gx, or aml for a project-specific check';
COMMENT ON COLUMN dq.dq_result.level IS 'BLOCK or WARN';
COMMENT ON COLUMN dq.dq_result.success IS 'Whether the check passed';
COMMENT ON COLUMN dq.dq_result.observed_value IS 'What was measured, as text';
COMMENT ON COLUMN dq.dq_result.expected IS 'The expected value or range, as text';
COMMENT ON COLUMN dq.dq_result.unexpected_count IS 'Number of failing rows, when the check counts rows';
COMMENT ON COLUMN dq.dq_result.published IS 'Whether the partition was written after the gate';
COMMENT ON COLUMN dq.dq_result.checked_at IS 'When the check ran';

-- Foreign keys (informational, so tools draw the lines between tables)
ALTER TABLE silver.transaction ADD CONSTRAINT fk_silver_transaction_from_account_key FOREIGN KEY (from_account_key) REFERENCES silver.account (account_key);
ALTER TABLE silver.transaction ADD CONSTRAINT fk_silver_transaction_to_account_key FOREIGN KEY (to_account_key) REFERENCES silver.account (account_key);
ALTER TABLE silver.account_edge_daily ADD CONSTRAINT fk_silver_account_edge_daily_src_account_key FOREIGN KEY (src_account_key) REFERENCES silver.account (account_key);
ALTER TABLE silver.account_edge_daily ADD CONSTRAINT fk_silver_account_edge_daily_dst_account_key FOREIGN KEY (dst_account_key) REFERENCES silver.account (account_key);
ALTER TABLE silver.transaction_ext_amlgentex ADD CONSTRAINT fk_silver_transaction_ext_amlgentex_txn_id FOREIGN KEY (txn_id) REFERENCES silver.transaction (txn_id);
ALTER TABLE silver.account_ext_amlgentex ADD CONSTRAINT fk_silver_account_ext_amlgentex_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE silver.account_ext_ibm ADD CONSTRAINT fk_silver_account_ext_ibm_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE silver.transaction_ext_ibm ADD CONSTRAINT fk_silver_transaction_ext_ibm_txn_id FOREIGN KEY (txn_id) REFERENCES silver.transaction (txn_id);
ALTER TABLE labels.laundering_pattern ADD CONSTRAINT fk_labels_laundering_pattern_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE labels.txn_label ADD CONSTRAINT fk_labels_txn_label_txn_id FOREIGN KEY (txn_id) REFERENCES silver.transaction (txn_id);
ALTER TABLE labels.normal_pattern ADD CONSTRAINT fk_labels_normal_pattern_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE labels.account_label_daily ADD CONSTRAINT fk_labels_account_label_daily_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE labels.screening_truth ADD CONSTRAINT fk_labels_screening_truth_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE features.account_daily_agg ADD CONSTRAINT fk_features_account_daily_agg_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE features.account_daily_agg_ext_amlgentex ADD CONSTRAINT fk_features_account_daily_agg_ext_amlgentex_account_key FOREIGN KEY (account_key, business_date) REFERENCES features.account_daily_agg (account_key, business_date);
ALTER TABLE features.account_counterparty_daily ADD CONSTRAINT fk_features_account_counterparty_daily_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE features.account_counterparty_daily ADD CONSTRAINT fk_features_account_counterparty_daily_cpty_account_key FOREIGN KEY (cpty_account_key) REFERENCES silver.account (account_key);
ALTER TABLE features.account_counterparty ADD CONSTRAINT fk_features_account_counterparty_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE features.account_counterparty ADD CONSTRAINT fk_features_account_counterparty_cpty_account_key FOREIGN KEY (cpty_account_key) REFERENCES silver.account (account_key);
ALTER TABLE features.account_txn_window_daily ADD CONSTRAINT fk_features_account_txn_window_daily_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE features.account_graph_daily ADD CONSTRAINT fk_features_account_graph_daily_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE features.account_profile_daily_ext_amlgentex ADD CONSTRAINT fk_features_account_profile_daily_ext_amlgentex_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE features.alert_features ADD CONSTRAINT fk_features_alert_features_alert_id FOREIGN KEY (alert_id) REFERENCES gold.alert_raw (alert_id);
ALTER TABLE features.alert_features ADD CONSTRAINT fk_features_alert_features_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE features.alert_features ADD CONSTRAINT fk_features_alert_features_rule_id FOREIGN KEY (rule_id) REFERENCES shared.rule_definition (rule_id);
ALTER TABLE features.feature_stats_daily ADD CONSTRAINT fk_features_feature_stats_daily_feature_name FOREIGN KEY (feature_name, feature_version) REFERENCES shared.feature_registry (feature_name, version);
ALTER TABLE gold.customer_risk_daily ADD CONSTRAINT fk_gold_customer_risk_daily_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE gold.screening_hit ADD CONSTRAINT fk_gold_screening_hit_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE gold.screening_hit ADD CONSTRAINT fk_gold_screening_hit_entity_id FOREIGN KEY (entity_id, list_snapshot_date) REFERENCES shared.watchlist_entity (entity_id, snapshot_date);
ALTER TABLE gold.alert_raw ADD CONSTRAINT fk_gold_alert_raw_account_key FOREIGN KEY (account_key) REFERENCES silver.account (account_key);
ALTER TABLE gold.alert_raw ADD CONSTRAINT fk_gold_alert_raw_rule_id FOREIGN KEY (rule_id) REFERENCES shared.rule_definition (rule_id);
ALTER TABLE gold.case_alert ADD CONSTRAINT fk_gold_case_alert_case_id FOREIGN KEY (case_id) REFERENCES gold.aml_case (case_id);
ALTER TABLE gold.case_alert ADD CONSTRAINT fk_gold_case_alert_alert_id FOREIGN KEY (alert_id) REFERENCES gold.alert_raw (alert_id);
ALTER TABLE gold.case_decision ADD CONSTRAINT fk_gold_case_decision_case_id FOREIGN KEY (case_id) REFERENCES gold.aml_case (case_id);
ALTER TABLE gold.rule_performance ADD CONSTRAINT fk_gold_rule_performance_rule_id FOREIGN KEY (rule_id) REFERENCES shared.rule_definition (rule_id);
ALTER TABLE gold.threshold_experiment ADD CONSTRAINT fk_gold_threshold_experiment_rule_id FOREIGN KEY (rule_id) REFERENCES shared.rule_definition (rule_id);
ALTER TABLE gold.fp_by_normal_pattern ADD CONSTRAINT fk_gold_fp_by_normal_pattern_rule_id FOREIGN KEY (rule_id) REFERENCES shared.rule_definition (rule_id);
ALTER TABLE shared.rule_config ADD CONSTRAINT fk_shared_rule_config_rule_id FOREIGN KEY (rule_id) REFERENCES shared.rule_definition (rule_id);
ALTER TABLE shared.rule_config ADD CONSTRAINT fk_shared_rule_config_source_system FOREIGN KEY (source_system) REFERENCES shared.source_registry (source_system);
