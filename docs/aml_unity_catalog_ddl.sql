-- AML platform - DDL for Unity Catalog (Databricks SQL / Spark SQL)
-- Run once per source: replace the ${src} placeholder with amlgentex or ibm.
-- Tables that exist in one source only name their catalog outright (aml_amlgentex / aml_labels.amlgentex),
-- so running the file with src=ibm creates no empty tables; running it twice is safe (IF NOT EXISTS).
-- The label tables live in their own catalog, aml_labels, with the source as the schema: aml_labels.${src}.
-- One REVOKE USE CATALOG ON aml_labels then locks the ground truth for every source at once.
-- PRIMARY KEY and FOREIGN KEY in Unity Catalog are INFORMATIONAL constraints: they are not enforced,
-- but they show up in the catalog and are used by lineage / ERD tools.

CREATE CATALOG IF NOT EXISTS aml_amlgentex;
CREATE CATALOG IF NOT EXISTS aml_ibm;
CREATE CATALOG IF NOT EXISTS aml_labels;
CREATE CATALOG IF NOT EXISTS aml_shared;
CREATE CATALOG IF NOT EXISTS aml_analysis;

CREATE SCHEMA IF NOT EXISTS aml_${src}.bronze;
CREATE SCHEMA IF NOT EXISTS aml_${src}.silver;
CREATE SCHEMA IF NOT EXISTS aml_${src}.features;
CREATE SCHEMA IF NOT EXISTS aml_${src}.gold;
CREATE SCHEMA IF NOT EXISTS aml_${src}.ml;
CREATE SCHEMA IF NOT EXISTS aml_labels.${src};
CREATE SCHEMA IF NOT EXISTS aml_shared.config;
CREATE SCHEMA IF NOT EXISTS aml_shared.reference;
CREATE SCHEMA IF NOT EXISTS aml_analysis.reporting;
CREATE SCHEMA IF NOT EXISTS aml_analysis.evaluation;
CREATE SCHEMA IF NOT EXISTS aml_analysis.dq;

CREATE TABLE IF NOT EXISTS aml_amlgentex.bronze.tx_log (
    step                               INT                   NOT NULL COMMENT 'Day index, counted from 0',
    type                               STRING                NOT NULL COMMENT 'TRANSFER, CASH, income, spending, opening balance',
    amount                             DOUBLE                NOT NULL COMMENT 'Amount',
    name_orig                          INT                   NOT NULL COMMENT 'Sending account id',
    name_dest                          INT                   NOT NULL COMMENT 'Receiving account id',
    bank_orig                          STRING                NOT NULL COMMENT 'The sending bank; the value source means outside the system',
    bank_dest                          STRING                NOT NULL COMMENT 'The receiving bank; the value sink means outside the system',
    days_in_bank_orig                  INT                   COMMENT 'Age of the sending account',
    days_in_bank_dest                  INT                   COMMENT 'Age of the receiving account',
    phone_changes_orig                 INT                   COMMENT 'How many times the sender changed phone number',
    phone_changes_dest                 INT                   COMMENT 'How many times the receiver changed phone number',
    oldbalance_orig                    DOUBLE                COMMENT 'Balance of the sender before the transaction',
    newbalance_orig                    DOUBLE                COMMENT 'Balance of the sender after the transaction',
    oldbalance_dest                    DOUBLE                COMMENT 'Balance of the receiver before the transaction',
    newbalance_dest                    DOUBLE                COMMENT 'Balance of the receiver after the transaction',
    is_sar                             INT                   NOT NULL COMMENT 'LABEL',
    pattern_id                         INT                   COMMENT 'LABEL: laundering case id',
    model_type                         INT                   COMMENT 'LABEL: 1-8 laundering, 10-15 legitimate',
    shard_id                           STRING                NOT NULL COMMENT 'The shard that generated this row',
    source_file                        STRING                NOT NULL COMMENT 'Path to the source file',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    ingest_date                        DATE                  NOT NULL COMMENT 'Ingest date'
)
USING DELTA
PARTITIONED BY (ingest_date)
COMMENT 'The raw AMLGentex transaction log, columns exactly as in the Parquet file. GRAIN: one raw transaction';

CREATE TABLE IF NOT EXISTS aml_amlgentex.bronze.accounts (
    shard_id                           STRING                NOT NULL COMMENT 'Shard',
    account_id                         BIGINT                NOT NULL COMMENT 'Account id within the shard',
    customer_id                        STRING                COMMENT 'Customer id',
    init_balance                       DOUBLE                COMMENT 'Opening balance',
    salary                             DOUBLE                COMMENT 'Income',
    age                                BIGINT                COMMENT 'Age',
    city                               STRING                COMMENT 'A synthetic city, not a country',
    is_sar                             BOOLEAN               COMMENT 'LABEL',
    bank_id                            STRING                NOT NULL COMMENT 'Bank',
    source_file                        STRING                NOT NULL COMMENT 'Path to the source file',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    ingest_date                        DATE                  NOT NULL COMMENT 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)',
    CONSTRAINT pk_accounts PRIMARY KEY (account_id, shard_id)
)
USING DELTA
COMMENT 'AMLGentex accounts with their raw KYC data. GRAIN: one raw account';

CREATE TABLE IF NOT EXISTS aml_amlgentex.bronze.alert_models (
    shard_id                           STRING                NOT NULL COMMENT 'Shard',
    model_id                           BIGINT                NOT NULL COMMENT 'Case id',
    type                               STRING                NOT NULL COMMENT 'Pattern type',
    account_id                         BIGINT                NOT NULL COMMENT 'Account',
    is_main                            BOOLEAN               COMMENT 'The ringleader of the case',
    source_type                        STRING                COMMENT 'Transaction type',
    phase                              BIGINT                COMMENT 'Laundering phase',
    source_file                        STRING                NOT NULL COMMENT 'Path to the source file',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    ingest_date                        DATE                  NOT NULL COMMENT 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)',
    CONSTRAINT pk_alert_models PRIMARY KEY (model_id, account_id, shard_id)
)
USING DELTA
COMMENT 'AMLGentex case-level ground truth, with role and phase. GRAIN: one account inside one laundering case';

CREATE TABLE IF NOT EXISTS aml_amlgentex.bronze.normal_models (
    shard_id                           STRING                NOT NULL COMMENT 'Shard',
    model_id                           BIGINT                NOT NULL COMMENT 'Pattern id',
    type                               STRING                NOT NULL COMMENT 'single, fan_out, periodical...',
    account_id                         BIGINT                NOT NULL COMMENT 'Account',
    is_main                            BOOLEAN               COMMENT 'Ringleader',
    source_file                        STRING                NOT NULL COMMENT 'Path to the source file',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    ingest_date                        DATE                  NOT NULL COMMENT 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)',
    CONSTRAINT pk_normal_models PRIMARY KEY (model_id, account_id, shard_id)
)
USING DELTA
COMMENT 'LEGITIMATE behaviour labels; IBM has no equivalent table. GRAIN: one account inside one legitimate pattern';

CREATE TABLE IF NOT EXISTS aml_amlgentex.bronze.customer_name_seed (
    shard_id                           STRING                NOT NULL COMMENT 'Shard',
    account_id                         BIGINT                NOT NULL COMMENT 'Account',
    customer_name                      STRING                NOT NULL COMMENT 'The generated name',
    planted_entity_id                  STRING                COMMENT 'Id of the planted OpenSanctions entity, NULL if nothing was planted',
    planted_snapshot_date              STRING                COMMENT 'The OpenSanctions snapshot the planted name was taken from (S0); NULL if nothing was planted',
    perturbation_type                  STRING                COMMENT 'How the planted name was altered: EXACT, TYPO, TOKEN_SWAP, INITIAL, TRANSLITERATION, ALIAS; NULL if nothing was planted',
    source_file                        STRING                NOT NULL COMMENT 'Path to the source file',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    ingest_date                        DATE                  NOT NULL COMMENT 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)',
    CONSTRAINT pk_customer_name_seed PRIMARY KEY (account_id, shard_id)
)
USING DELTA
COMMENT 'Names generated with Faker, with OpenSanctions names planted so UC2 has an answer key. GRAIN: one account and its generated name';

CREATE TABLE IF NOT EXISTS aml_amlgentex.bronze.run_config (
    shard_id                           STRING                NOT NULL COMMENT 'Shard',
    random_seed                        BIGINT                NOT NULL COMMENT 'Seed',
    total_steps                        BIGINT                NOT NULL COMMENT 'Number of days',
    start_date                         STRING                NOT NULL COMMENT 'The first business day, written as text (the base date that step 0 maps to)',
    n_accounts                         BIGINT                COMMENT 'The number of accounts of the shard',
    amlgentex_commit                   STRING                COMMENT 'The commit of AMLGentex that generated the data',
    config_json                        STRING                NOT NULL COMMENT 'The whole config, as JSON',
    source_file                        STRING                NOT NULL COMMENT 'Path to the source file',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    ingest_date                        DATE                  NOT NULL COMMENT 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)',
    CONSTRAINT pk_run_config PRIMARY KEY (shard_id)
)
USING DELTA
COMMENT 'Generation parameters, so the data can be reproduced. GRAIN: one generation run';

CREATE TABLE IF NOT EXISTS aml_ibm.bronze.trans (
    variant                            STRING                NOT NULL COMMENT 'Which IBM variant the row came from, such as HI-Large. Rows of different variants are different universes',
    ts                                 TIMESTAMP             NOT NULL COMMENT 'The original timestamp, accurate to the minute',
    from_bank                          STRING                NOT NULL COMMENT 'The sending bank',
    from_account_raw                   STRING                NOT NULL COMMENT 'The sending account',
    to_bank                            STRING                NOT NULL COMMENT 'The receiving bank',
    to_account_raw                     STRING                NOT NULL COMMENT 'The receiving account',
    amount_received                    DOUBLE                COMMENT 'Amount on the receiving side',
    receiving_currency                 STRING                COMMENT 'Currency on the receiving side',
    amount_paid                        DOUBLE                NOT NULL COMMENT 'Amount on the sending side',
    payment_currency                   STRING                NOT NULL COMMENT 'Currency on the sending side',
    payment_format                     STRING                NOT NULL COMMENT 'ACH, Cheque, Credit Card, Cash, Wire, Reinvestment, Bitcoin',
    is_laundering                      INT                   NOT NULL COMMENT 'LABEL, transitive',
    source_file                        STRING                NOT NULL COMMENT 'Source file',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    ingest_date                        DATE                  NOT NULL COMMENT 'Ingest date'
)
USING DELTA
PARTITIONED BY (ingest_date, variant)
COMMENT '<rate>-<size>_Trans.csv. The two columns both named Account are renamed at read time. Variants loaded: HI-Large, LI-Large, HI-Small. GRAIN: one raw transaction';

CREATE TABLE IF NOT EXISTS aml_ibm.bronze.patterns (
    variant                            STRING                NOT NULL COMMENT 'Which IBM variant the case came from, such as HI-Large',
    attempt_id                         INT                   NOT NULL COMMENT 'Case id',
    pattern_type                       STRING                NOT NULL COMMENT 'One of the eight types the file uses. GATHER_SCATTER and SCATTER_GATHER are two different types',
    pattern_detail                     STRING                COMMENT 'The line after the pattern name, such as Max 16-degree Fan-Out or Max 12 hops; NULL when the line carries no parameter (RANDOM)',
    row_number                         INT                   NOT NULL COMMENT 'Number of the transaction within its case',
    ts                                 TIMESTAMP             NOT NULL COMMENT 'Transaction time',
    from_bank                          STRING                NOT NULL COMMENT 'The sending bank',
    from_account_raw                   STRING                NOT NULL COMMENT 'The sending account',
    to_bank                            STRING                NOT NULL COMMENT 'The receiving bank',
    to_account_raw                     STRING                NOT NULL COMMENT 'The receiving account',
    amount_received                    DOUBLE                COMMENT 'Amount on the receiving side',
    receiving_currency                 STRING                COMMENT 'Currency on the receiving side',
    amount_paid                        DOUBLE                NOT NULL COMMENT 'Amount',
    payment_currency                   STRING                NOT NULL COMMENT 'Currency on the sending side',
    payment_format                     STRING                NOT NULL COMMENT 'ACH, Cheque, Credit Card, Cash, Wire, Reinvestment, Bitcoin',
    is_laundering                      INT                   NOT NULL COMMENT 'LABEL',
    source_file                        STRING                NOT NULL COMMENT 'Path to the source file',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    ingest_date                        DATE                  NOT NULL COMMENT 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)',
    CONSTRAINT pk_patterns PRIMARY KEY (variant, attempt_id, row_number)
)
USING DELTA
COMMENT 'Parsed from <rate>-<size>_Patterns.txt. The BEGIN line carries the pattern type and a parameter such as Max 16-degree Fan-Out. GRAIN: one transaction inside one laundering case';

CREATE TABLE IF NOT EXISTS aml_ibm.bronze.accounts (
    variant                            STRING                NOT NULL COMMENT 'Which IBM variant the row came from, such as HI-Large. The same bank id and account number in two variants are two different accounts',
    bank_name                          STRING                NOT NULL COMMENT 'Bank name; a non-US bank names its country, e.g. Portugal Bank #500',
    bank_id                            BIGINT                NOT NULL COMMENT 'Numeric bank id; joins From Bank and To Bank in the transaction file',
    account_number                     STRING                NOT NULL COMMENT 'Account number; joins the two Account columns in the transaction file',
    entity_id                          STRING                NOT NULL COMMENT 'Id of the entity that owns the account; one entity holds about 3 accounts on average',
    entity_name                        STRING                NOT NULL COMMENT 'Entity name, of the form <legal type> #<n>, e.g. Corporation #82502',
    source_file                        STRING                NOT NULL COMMENT 'Path to the source file',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    ingest_date                        DATE                  NOT NULL COMMENT 'Ingest date',
    CONSTRAINT pk_accounts PRIMARY KEY (variant, bank_id, account_number)
)
USING DELTA
COMMENT '<rate>-<size>_accounts.csv. HI-Large holds 2,126,855 accounts, 670,231 entities and 122,333 banks under 80,180 distinct names. GRAIN: one raw account';

CREATE TABLE IF NOT EXISTS aml_ibm.bronze.entity_name_seed (
    variant                            STRING                NOT NULL COMMENT 'IBM variant, such as HI-Large',
    entity_id                          STRING                NOT NULL COMMENT 'The IBM entity whose name is replaced',
    entity_name                        STRING                NOT NULL COMMENT 'The planted name, after alteration',
    planted_entity_id                  STRING                NOT NULL COMMENT 'Id of the planted OpenSanctions entity',
    planted_snapshot_date              STRING                NOT NULL COMMENT 'The OpenSanctions snapshot the name was taken from (S0)',
    perturbation_type                  STRING                NOT NULL COMMENT 'How the name was altered: EXACT, TYPO, TOKEN_SWAP, INITIAL, TRANSLITERATION, ALIAS',
    source_file                        STRING                NOT NULL COMMENT 'Path to the source file',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    ingest_date                        DATE                  NOT NULL COMMENT 'The business day of the drop that the row came from; not a partition (a static set is one file of one day)',
    CONSTRAINT pk_entity_name_seed PRIMARY KEY (variant, entity_id)
)
USING DELTA
COMMENT 'Generated once with a fixed seed: about 500 entities per source get a name from OpenSanctions, slightly altered, replacing Entity Name at the silver step; Person entries go to Individual entities, organisations to the other legal types. GRAIN: one IBM entity whose name was replaced by a planted sanctions name';

CREATE TABLE IF NOT EXISTS aml_${src}.silver.account (
    account_key                        STRING                NOT NULL COMMENT '<src>|<partition>|<bank>|<account_id>, where partition is the shard for AMLGentex and the variant for IBM',
    shard_id                           STRING                NOT NULL COMMENT 'The shard holding the account, as the source names it (s00, s01, ... for AMLGentex); 0 for IBM, which has no shards',
    source_partition                   STRING                NOT NULL COMMENT 'The sub-universe the account belongs to: the generator shard for AMLGentex, the dataset variant for IBM. Never join two rows whose values differ',
    bank                               STRING                NOT NULL COMMENT 'Bank code',
    account_id_raw                     STRING                NOT NULL COMMENT 'The account id as it appears in the source file',
    customer_key                       STRING                COMMENT 'Customer id; one customer may hold several accounts. Both sources carry it: CUSTOMER_ID in AMLGentex, Entity ID in IBM. Unique only inside one source_partition',
    first_seen_date                    DATE                  NOT NULL COMMENT 'The first day it appears',
    last_seen_date                     DATE                  NOT NULL COMMENT 'The most recent day with a transaction',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account PRIMARY KEY (account_key)
)
USING DELTA
COMMENT 'The directory of accounts inside the system. A core table, with the same schema in every source. GRAIN: one account';

CREATE TABLE IF NOT EXISTS aml_${src}.silver.transaction (
    txn_id                             STRING                NOT NULL COMMENT 'Hash of the columns that identify the transaction',
    business_date                      DATE                  NOT NULL COMMENT 'Business day, the partition key',
    txn_ts                             TIMESTAMP             NOT NULL COMMENT 'Transaction time',
    ts_granularity                     STRING                NOT NULL COMMENT 'DAY or MINUTE',
    shard_id                           STRING                NOT NULL COMMENT 'The shard of the transaction, as the source names it (s00, s01, ... for AMLGentex); 0 for IBM, which has no shards',
    source_partition                   STRING                NOT NULL COMMENT 'The sub-universe the row belongs to: the generator shard for AMLGentex, the dataset variant for IBM such as HI-Large. Never join two rows whose values differ',
    from_account_key                   STRING                COMMENT 'The sending account; NULL when outside the system',
    to_account_key                     STRING                COMMENT 'The receiving account; NULL when outside the system',
    from_bank                          STRING                COMMENT 'The sending bank',
    to_bank                            STRING                COMMENT 'The receiving bank',
    is_external                        BOOLEAN               NOT NULL COMMENT 'One side is outside the system',
    is_cross_bank                      BOOLEAN               NOT NULL COMMENT 'The two sides belong to different banks',
    is_self_transfer                   BOOLEAN               NOT NULL COMMENT 'Both sides are the same account. Always true for IBM payment format Reinvestment, and true for about 2 percent of the other formats. The graph edge table drops these rows',
    amount                             DECIMAL(18,4)         NOT NULL COMMENT 'The amount in the original currency of the transaction',
    currency                           STRING                NOT NULL COMMENT 'Base currency',
    amount_base                        DECIMAL(18,4)         NOT NULL COMMENT 'The amount converted into one currency; every rule threshold is applied to this column',
    payment_type                       STRING                NOT NULL COMMENT 'The normalised category',
    payment_type_raw                   STRING                COMMENT 'The original value before normalisation',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_transaction PRIMARY KEY (txn_id)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'The central table. Holds no balance, no KYC and no label. GRAIN: one transaction';

CREATE TABLE IF NOT EXISTS aml_${src}.silver.account_edge_daily (
    business_date                      DATE                  NOT NULL COMMENT 'Business day',
    src_account_key                    STRING                NOT NULL COMMENT 'The sending account',
    dst_account_key                    STRING                NOT NULL COMMENT 'The receiving account',
    n_tx                               INT                   NOT NULL COMMENT 'Transactions of the pair that day (at least one)',
    amount_base_sum                    DECIMAL(18,4)         NOT NULL COMMENT 'Total converted amount',
    first_ts                           TIMESTAMP             NOT NULL COMMENT 'The first transaction',
    last_ts                            TIMESTAMP             NOT NULL COMMENT 'The last transaction; used to check time order when searching for cycles',
    is_cross_bank                      BOOLEAN               NOT NULL COMMENT 'Whether this pair spans two different banks',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account_edge_daily PRIMARY KEY (business_date, src_account_key, dst_account_key)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'Transfers between each pair of accounts totalled per day; the input for the graph algorithms. A transfer from an account to itself (IBM Reinvestment) is kept; a transfer with an end outside the system has no edge. GRAIN: one pair of accounts on one day';

CREATE TABLE IF NOT EXISTS aml_amlgentex.silver.transaction_ext (
    txn_id                             STRING                NOT NULL COMMENT 'The 1-1 join key',
    business_date                      DATE                  NOT NULL COMMENT 'Repeated so the join stays inside one partition',
    from_balance_before                DECIMAL(18,4)         COMMENT 'Balance of the sender before the transaction',
    from_balance_after                 DECIMAL(18,4)         COMMENT 'Balance of the sender after the transaction',
    to_balance_before                  DECIMAL(18,4)         COMMENT 'Balance of the receiver before; use it only for features of the receiving account itself',
    to_balance_after                   DECIMAL(18,4)         COMMENT 'Balance of the receiver after; never use it as a feature for the sender',
    from_days_in_bank                  INT                   COMMENT 'Age of the sending account',
    to_days_in_bank                    INT                   COMMENT 'Age of the receiving account',
    from_phone_changes                 INT                   COMMENT 'How many times the sender changed phone number',
    to_phone_changes                   INT                   COMMENT 'How many times the receiver changed phone number',
    flow_kind                          STRING                NOT NULL COMMENT 'TRANSFER, CASH, INCOME, SPENDING, OPENING_BALANCE',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_transaction_ext PRIMARY KEY (txn_id)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'EXTENSION TABLE, AMLGentex only. Balance columns and account age. GRAIN: one transaction (1-1 with transaction)';

CREATE TABLE IF NOT EXISTS aml_amlgentex.silver.account_ext (
    account_key                        STRING                NOT NULL COMMENT 'The 1-1 join key',
    age                                INT                   COMMENT 'Customer age',
    salary                             DECIMAL(18,4)         COMMENT 'Declared income',
    init_balance                       DECIMAL(18,4)         COMMENT 'Opening balance',
    city                               STRING                COMMENT 'A synthetic city; not a country, so it cannot be used for rule R4',
    customer_name                      STRING                COMMENT 'The generated name, used by UC2',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account_ext PRIMARY KEY (account_key)
)
USING DELTA
COMMENT 'EXTENSION TABLE, AMLGentex only. Customer KYC data. GRAIN: one account (1-1 with account)';

CREATE TABLE IF NOT EXISTS aml_ibm.silver.account_ext (
    account_key                        STRING                NOT NULL COMMENT 'The 1-1 join key',
    entity_name                        STRING                NOT NULL COMMENT 'Entity name as it appears in the file, e.g. Corporation #82502',
    entity_type                        STRING                NOT NULL COMMENT 'Parsed from the entity name. The file uses six: CORPORATION, PARTNERSHIP, SOLE_PROPRIETORSHIP, INDIVIDUAL, DIRECT and COUNTRY. INDIVIDUAL is the only natural person',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account_ext PRIMARY KEY (account_key)
)
USING DELTA
COMMENT 'EXTENSION TABLE, IBM only. The entity that owns the account, read from HI-Large_accounts.csv. GRAIN: one account (1-1 with account)';

CREATE TABLE IF NOT EXISTS aml_ibm.silver.bank (
    variant                            STRING                NOT NULL COMMENT 'Which IBM variant the bank belongs to, such as HI-Large',
    bank_id                            STRING                NOT NULL COMMENT 'Numeric bank id, the value from_bank and to_bank carry',
    bank_name                          STRING                NOT NULL COMMENT 'Bank name, e.g. Portugal Bank #500, Savings Bank of Seattle or Crytpo Bank #228',
    bank_country                       STRING                COMMENT 'The jurisdiction. NULL when none could be established',
    bank_country_source                STRING                NOT NULL COMMENT 'How bank_country was obtained. EXPLICIT: the name names the country, 59.9 percent of accounts. INFERRED_US: a US naming style such as Savings Bank of Seattle or Acme Federal Bank, 37.8 percent. NONE: neither',
    bank_category                      STRING                NOT NULL COMMENT 'BANK, or CRYPTO_EXCHANGE for the 220,335 accounts whose bank is named Crytpo Bank. Note the spelling Crytpo, which is how the source file writes it',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_bank PRIMARY KEY (variant, bank_id)
)
USING DELTA
COMMENT 'IBM only. The bank dimension read from the accounts file: 122,333 banks in HI-Large under 80,180 distinct names, so a name does not identify a bank. GRAIN: one bank';

CREATE TABLE IF NOT EXISTS aml_ibm.silver.transaction_ext (
    txn_id                             STRING                NOT NULL COMMENT 'The 1-1 join key',
    business_date                      DATE                  NOT NULL COMMENT 'Repeated so the join stays inside one partition',
    amount_received                    DECIMAL(18,4)         COMMENT 'The amount the receiving side actually received',
    receiving_currency                 STRING                COMMENT 'Currency on the receiving side',
    is_fx                              BOOLEAN               NOT NULL COMMENT 'The sending currency differs from the receiving currency',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_transaction_ext PRIMARY KEY (txn_id)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'EXTENSION TABLE, IBM only. Currency-exchange columns. GRAIN: one transaction (1-1 with transaction)';

CREATE TABLE IF NOT EXISTS aml_labels.${src}.laundering_pattern (
    pattern_id                         STRING                NOT NULL COMMENT 'Laundering case id',
    account_key                        STRING                NOT NULL COMMENT 'A participating account',
    pattern_type                       STRING                NOT NULL COMMENT 'fan_in, fan_out, cycle, scatter_gather...',
    is_main                            BOOLEAN               COMMENT 'The ringleader of the case; NULL for IBM',
    phase                              INT                   COMMENT 'Laundering phase; NULL for IBM',
    first_date                         DATE                  NOT NULL COMMENT 'The first day of the case',
    last_date                          DATE                  NOT NULL COMMENT 'The last day of the case',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_laundering_pattern PRIMARY KEY (pattern_id, account_key)
)
USING DELTA
COMMENT 'Case-level ground truth, used to measure the recall of UC4. GRAIN: one account inside one laundering case';

CREATE TABLE IF NOT EXISTS aml_labels.${src}.txn_label (
    txn_id                             STRING                NOT NULL COMMENT 'Join key to the transaction',
    business_date                      DATE                  NOT NULL COMMENT 'Business day',
    is_sar                             BOOLEAN               NOT NULL COMMENT 'The transaction belongs to a laundering case',
    typology                           STRING                COMMENT 'The laundering typology; UNKNOWN when IBM cannot attach the row to any case',
    pattern_id                         STRING                COMMENT 'Laundering case id',
    label_semantics                    STRING                NOT NULL COMMENT 'IN_PATTERN (AMLGentex) or TRANSITIVE (IBM)',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_txn_label PRIMARY KEY (txn_id)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'The raw transaction-level label. Only the UC5 simulator and UC6 may read this schema. GRAIN: one transaction and its label';

CREATE TABLE IF NOT EXISTS aml_labels.amlgentex.normal_pattern (
    pattern_id                         STRING                NOT NULL COMMENT 'Legitimate pattern id',
    account_key                        STRING                NOT NULL COMMENT 'A participating account',
    pattern_type                       STRING                NOT NULL COMMENT 'single, fan_out payroll, periodical...',
    is_main                            BOOLEAN               COMMENT 'Ringleader',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_normal_pattern PRIMARY KEY (pattern_id, account_key)
)
USING DELTA
COMMENT 'LEGITIMATE behaviour labels, AMLGentex only. Lets UC6 break false alerts down by kind of normal behaviour. GRAIN: one account inside one legitimate pattern';

CREATE TABLE IF NOT EXISTS aml_labels.${src}.account_label_daily (
    account_key                        STRING                NOT NULL COMMENT 'Account',
    business_date                      DATE                  NOT NULL COMMENT 'Business day',
    is_sar_day                         BOOLEAN               NOT NULL COMMENT 'Took part in at least one labelled transaction that day, as sender or receiver; the table holds only such days, so every row is true',
    typologies                         ARRAY<STRING>         COMMENT 'The typologies that appeared that day',
    n_sar_tx                           INT                   NOT NULL COMMENT 'Labelled transactions of the account that day, a transfer to itself counted once',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account_label_daily PRIMARY KEY (account_key, business_date)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'The label at the grain the account-day model needs. Only the days on which the account took part in a labelled transaction have a row; a day without a row is a day without a label. GRAIN: one account on one day';

CREATE TABLE IF NOT EXISTS aml_labels.${src}.screening_truth (
    account_key                        STRING                NOT NULL COMMENT 'Account',
    planted_entity_id                  STRING                NOT NULL COMMENT 'Id of the planted OpenSanctions entity',
    planted_snapshot_date              DATE                  NOT NULL COMMENT 'The OpenSanctions snapshot the name was taken from (S0); screening is scored against this snapshot',
    perturbation_type                  STRING                NOT NULL COMMENT 'How the planted name was altered, so UC6 can measure recall per alteration type',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_screening_truth PRIMARY KEY (account_key)
)
USING DELTA
COMMENT 'Answer key for UC2, one per source. For IBM the planting is by entity, so every account of a planted entity has a row. GRAIN: one account with a planted sanctions name';

CREATE TABLE IF NOT EXISTS aml_${src}.features.account_daily_agg (
    account_key                        STRING                NOT NULL COMMENT 'Account',
    business_date                      DATE                  NOT NULL COMMENT 'Business day',
    n_in                               INT                   NOT NULL COMMENT 'Incoming transactions',
    n_out                              INT                   NOT NULL COMMENT 'Outgoing transactions',
    amt_in                             DECIMAL(18,4)         NOT NULL COMMENT 'Total money in',
    amt_out                            DECIMAL(18,4)         NOT NULL COMMENT 'Total money out',
    n_cash_in                          INT                   NOT NULL COMMENT 'Incoming cash transactions',
    n_cash_out                         INT                   NOT NULL COMMENT 'Outgoing cash transactions',
    amt_cash_in                        DECIMAL(18,4)         NOT NULL COMMENT 'Total cash in',
    amt_cash_out                       DECIMAL(18,4)         NOT NULL COMMENT 'Total cash out',
    n_cross_bank_in                    INT                   NOT NULL COMMENT 'Incoming cross-bank transactions',
    n_cross_bank_out                   INT                   NOT NULL COMMENT 'Outgoing cross-bank transactions',
    n_cpty_in                          INT                   NOT NULL COMMENT 'Distinct counterparties on the incoming side',
    n_cpty_out                         INT                   NOT NULL COMMENT 'Distinct counterparties on the outgoing side',
    n_new_cpty_in                      INT                   NOT NULL COMMENT 'Counterparties transacted with for the first time, incoming',
    n_new_cpty_out                     INT                   NOT NULL COMMENT 'Counterparties transacted with for the first time, outgoing',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account_daily_agg PRIMARY KEY (account_key, business_date)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'Intermediate table: transactions totalled per account per day. The window features roll up from here. GRAIN: one account on one day';

CREATE TABLE IF NOT EXISTS aml_amlgentex.features.account_daily_agg_ext (
    account_key                        STRING                NOT NULL COMMENT 'Account',
    business_date                      DATE                  NOT NULL COMMENT 'Business day',
    balance_open                       DECIMAL(18,4)         COMMENT 'Opening balance of the day',
    balance_close                      DECIMAL(18,4)         COMMENT 'Closing balance',
    balance_min                        DECIMAL(18,4)         COMMENT 'Lowest balance during the day',
    amt_income                         DECIMAL(18,4)         COMMENT 'Income during the day',
    amt_spending                       DECIMAL(18,4)         COMMENT 'Money spent outside the system that day',
    days_in_bank                       INT                   COMMENT 'Account age as of this day',
    phone_changes                      INT                   COMMENT 'Phone changes up to this day',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account_daily_agg_ext PRIMARY KEY (account_key, business_date)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'EXTENSION TABLE, AMLGentex only. The part of the aggregation that needs balances. GRAIN: one account on one day';

CREATE TABLE IF NOT EXISTS aml_${src}.features.account_counterparty_daily (
    account_key                        STRING                NOT NULL COMMENT 'Account',
    cpty_account_key                   STRING                NOT NULL COMMENT 'Counterparty',
    direction                          STRING                NOT NULL COMMENT 'IN or OUT',
    business_date                      DATE                  NOT NULL COMMENT 'Business day',
    n_tx                               INT                   NOT NULL COMMENT 'Transactions that day',
    amt_base                           DECIMAL(18,4)         NOT NULL COMMENT 'Total converted amount',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account_counterparty_daily PRIMARY KEY (account_key, cpty_account_key, direction, business_date)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'Used to count distinct counterparties over a window, which cannot be summed from account_daily_agg. GRAIN: one pair of accounts and one direction of money on one day';

CREATE TABLE IF NOT EXISTS aml_${src}.features.account_counterparty (
    account_key                        STRING                NOT NULL COMMENT 'Account',
    cpty_account_key                   STRING                NOT NULL COMMENT 'Counterparty',
    direction                          STRING                NOT NULL COMMENT 'IN or OUT',
    first_date                         DATE                  NOT NULL COMMENT 'The first day this counterparty was transacted with',
    last_date                          DATE                  NOT NULL COMMENT 'Most recent day',
    n_tx_total                         INT                   NOT NULL COMMENT 'Total transactions',
    amt_total                          DECIMAL(18,4)         NOT NULL COMMENT 'Total amount',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account_counterparty PRIMARY KEY (account_key, cpty_account_key, direction)
)
USING DELTA
COMMENT 'State table saying which counterparty is new. Re-running an old day must rebuild it from account_counterparty_daily. GRAIN: one pair of accounts and one direction of money (current state)';

CREATE TABLE IF NOT EXISTS aml_${src}.features.account_txn_window_daily (
    account_key                        STRING                NOT NULL COMMENT 'Account',
    business_date                      DATE                  NOT NULL COMMENT 'The day the feature is cut off',
    n_in_1d                            INT                   NOT NULL COMMENT 'Incoming transactions in 1 day',
    n_out_1d                           INT                   NOT NULL COMMENT 'Outgoing transactions in 1 day',
    n_cash_1d                          INT                   NOT NULL COMMENT 'Cash transactions in 1 day; the input for rule R1',
    amt_in_7d                          DECIMAL(18,4)         NOT NULL COMMENT 'Total money in over 7 days',
    amt_out_7d                         DECIMAL(18,4)         NOT NULL COMMENT 'Total money out over 7 days',
    pass_through_7d                    DOUBLE                NOT NULL COMMENT 'Money out over money in; the main signal behind the IBM variant of rule R2',
    uniq_cpty_in_7d                    INT                   NOT NULL COMMENT 'Distinct incoming counterparties, 7 days',
    uniq_cpty_out_7d                   INT                   NOT NULL COMMENT 'Distinct outgoing counterparties, 7 days',
    new_cpty_in_7d                     INT                   NOT NULL COMMENT 'New incoming counterparties, 7 days',
    new_cpty_out_7d                    INT                   NOT NULL COMMENT 'New outgoing counterparties, 7 days',
    cross_bank_share_7d                DOUBLE                NOT NULL COMMENT 'Share of cross-bank transactions, 7 days',
    amt_in_30d                         DECIMAL(18,4)         NOT NULL COMMENT 'Total money in over 30 days',
    amt_out_30d                        DECIMAL(18,4)         NOT NULL COMMENT 'Total money out over 30 days',
    uniq_cpty_out_30d                  INT                   NOT NULL COMMENT 'Distinct outgoing counterparties, 30 days',
    cash_share_30d                     DOUBLE                NOT NULL COMMENT 'Share of cash transactions, 30 days',
    window_complete_30d                BOOLEAN               NOT NULL COMMENT 'false when there is less than 30 days of history; such rows are excluded from the training set',
    feature_version                    STRING                NOT NULL COMMENT 'Version of the feature formulas',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account_txn_window_daily PRIMARY KEY (account_key, business_date)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'The main feature table: 1, 7 and 30-day windows. Uses only data up to the end of business_date (point-in-time). GRAIN: one account on one day';

CREATE TABLE IF NOT EXISTS aml_${src}.features.account_graph_daily (
    account_key                        STRING                NOT NULL COMMENT 'Account',
    business_date                      DATE                  NOT NULL COMMENT 'The day the feature is cut off',
    in_deg_7d                          INT                   NOT NULL COMMENT 'In-degree',
    out_deg_7d                         INT                   NOT NULL COMMENT 'Out-degree',
    two_hop_out_7d                     INT                   NOT NULL COMMENT 'Accounts two hops away along the outgoing direction',
    in_cycle_7d                        BOOLEAN               NOT NULL COMMENT 'Sits on a cycle of at most 5 edges',
    n_pattern_hits_7d                  INT                   NOT NULL COMMENT 'Graph patterns found by UC4 that contain this account',
    feature_version                    STRING                NOT NULL COMMENT 'Formula version',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account_graph_daily PRIMARY KEY (account_key, business_date)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'Graph features over a 7-day window. GRAIN: one account on one day';

CREATE TABLE IF NOT EXISTS aml_amlgentex.features.account_profile (
    account_key                        STRING                NOT NULL COMMENT 'The 1-1 join key',
    age                                INT                   NOT NULL COMMENT 'Customer age, in years',
    salary                             DECIMAL(18,4)         NOT NULL COMMENT 'Declared income, a month',
    init_balance                       DECIMAL(18,4)         NOT NULL COMMENT 'Opening balance',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account_profile PRIMARY KEY (account_key)
)
USING DELTA
COMMENT 'EXTENSION TABLE, AMLGentex only. What the customer declared, without the name, for UC1. GRAIN: one account (1-1 with account)';

CREATE TABLE IF NOT EXISTS aml_amlgentex.features.account_profile_daily_ext (
    account_key                        STRING                NOT NULL COMMENT 'Account',
    business_date                      DATE                  NOT NULL COMMENT 'The day the feature is cut off',
    age                                INT                   COMMENT 'Customer age',
    salary                             DECIMAL(18,4)         COMMENT 'Income',
    days_in_bank                       INT                   COMMENT 'Account age',
    phone_changes_30d                  INT                   COMMENT 'Phone changes within 30 days',
    avg_balance_30d                    DECIMAL(18,4)         COMMENT 'Average balance over 30 days',
    min_balance_7d                     DECIMAL(18,4)         COMMENT 'Lowest balance over 7 days',
    balance_after_ratio_1d             DOUBLE                COMMENT 'Closing balance over money in; the main signal behind the AMLGentex variant of rule R2',
    spend_income_ratio_30d             DOUBLE                COMMENT 'Spending over income, 30 days',
    feature_version                    STRING                NOT NULL COMMENT 'Formula version',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_account_profile_daily_ext PRIMARY KEY (account_key, business_date)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'EXTENSION TABLE, AMLGentex only. Features from KYC and balances; the strongest feature group this source offers. GRAIN: one account on one day';

CREATE TABLE IF NOT EXISTS aml_${src}.features.alert_features (
    alert_id                           STRING                NOT NULL COMMENT 'The alert being scored',
    account_key                        STRING                NOT NULL COMMENT 'The account that was alerted on',
    business_date                      DATE                  NOT NULL COMMENT 'The day the alert was raised',
    rule_id                            STRING                NOT NULL COMMENT 'The rule that raised the alert',
    n_rules_distinct_7d                INT                   NOT NULL COMMENT 'Distinct rules that fired on this account within 7 days',
    n_typology_rules_7d                INT                   NOT NULL COMMENT 'How many different rule groups fired, counted from rule_id and not from the label, so the label does not leak',
    amount_total                       DECIMAL(18,4)         NOT NULL COMMENT 'Total amount of the transactions that triggered the alert',
    risk_tier                          STRING                COMMENT 'Risk tier of the customer; NULL for IBM, which does not run UC1',
    feature_version                    STRING                NOT NULL COMMENT 'Formula version',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_alert_features PRIMARY KEY (alert_id)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'Alert-level features for the ranking model. Does not copy account features but joins them on (account_key, business_date). GRAIN: one alert';

CREATE TABLE IF NOT EXISTS aml_${src}.features.feature_stats_daily (
    feature_name                       STRING                NOT NULL COMMENT 'Feature name',
    business_date                      DATE                  NOT NULL COMMENT 'Date',
    n_rows                             BIGINT                NOT NULL COMMENT 'Row count',
    null_rate                          DOUBLE                NOT NULL COMMENT 'Null rate',
    mean                               DOUBLE                COMMENT 'Mean',
    p01                                DOUBLE                COMMENT '1st percentile',
    p50                                DOUBLE                COMMENT 'Median',
    p99                                DOUBLE                COMMENT '99th percentile',
    histogram                          ARRAY<DOUBLE>         COMMENT 'Histogram used to compute PSI',
    feature_version                    STRING                NOT NULL COMMENT 'Formula version',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_feature_stats_daily PRIMARY KEY (feature_name, business_date)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'The distribution of each feature per day; the input for the PSI calculation. GRAIN: one feature on one day';

CREATE TABLE IF NOT EXISTS aml_amlgentex.gold.customer_risk_daily (
    account_key                        STRING                NOT NULL COMMENT 'Account',
    business_date                      DATE                  NOT NULL COMMENT 'Cut-off date',
    score_profile                      DOUBLE                NOT NULL COMMENT 'Score from the customer profile',
    score_channel                      DOUBLE                NOT NULL COMMENT 'Channel score: cash, cross-bank',
    score_behavior                     DOUBLE                NOT NULL COMMENT 'Behaviour score: counterparty count, volume',
    risk_score                         DOUBLE                NOT NULL COMMENT 'The sum of the three component scores',
    risk_tier                          STRING                NOT NULL COMMENT 'LOW, MEDIUM, HIGH',
    scorecard_version                  STRING                NOT NULL COMMENT 'Scorecard version',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_customer_risk_daily PRIMARY KEY (account_key, business_date)
)
USING DELTA
COMMENT 'UC1, AMLGentex only. Risk tier of the customer plus the component scores that explain it. GRAIN: one account on one day';

CREATE TABLE IF NOT EXISTS aml_${src}.gold.screening_hit (
    hit_id                             STRING                NOT NULL COMMENT 'UUID',
    business_date                      DATE                  NOT NULL COMMENT 'Screening date',
    account_key                        STRING                NOT NULL COMMENT 'Account',
    entity_id                          STRING                NOT NULL COMMENT 'The entity on the list',
    name_matched                       STRING                NOT NULL COMMENT 'The matched name',
    match_score                        DOUBLE                NOT NULL COMMENT 'Similarity score',
    list_snapshot_date                 DATE                  NOT NULL COMMENT 'The list version that was used',
    status                             STRING                NOT NULL COMMENT 'PENDING, CONFIRMED, DISMISSED',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_screening_hit PRIMARY KEY (hit_id)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'UC2, both sources. Fuzzy name matches against OpenSanctions. GRAIN: one match between an account and an entity on a list';

CREATE TABLE IF NOT EXISTS aml_${src}.gold.alert_raw (
    alert_id                           STRING                NOT NULL COMMENT 'UUID',
    business_date                      DATE                  NOT NULL COMMENT 'The day the alert was raised',
    account_key                        STRING                NOT NULL COMMENT 'The account that was alerted on',
    detector                           STRING                NOT NULL COMMENT 'SCREENING, RULE, GRAPH or ML',
    rule_id                            STRING                NOT NULL COMMENT 'Rule or pattern type',
    rule_version                       STRING                NOT NULL COMMENT 'The parameter version in force when the alert was raised',
    variant                            STRING                COMMENT 'Which variant computes it, e.g. balance or flow',
    observed_value                     MAP<STRING,DOUBLE>    NOT NULL COMMENT 'The value actually observed',
    threshold                          MAP<STRING,DOUBLE>    NOT NULL COMMENT 'The threshold applied',
    txn_ids                            ARRAY<STRING>         NOT NULL COMMENT 'The transactions that triggered the alert, as evidence',
    is_shadow                          BOOLEAN               NOT NULL COMMENT 'true when raised by a rule version on trial; such alerts never enter the UC5 queue',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_alert_raw PRIMARY KEY (alert_id)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'Raw alerts, append only. Holds enough to explain an alert to an auditor without re-running the pipeline. GRAIN: one alert: one rule matching one account on one day';

CREATE TABLE IF NOT EXISTS aml_${src}.gold.graph_pattern_hit (
    hit_id                             STRING                NOT NULL COMMENT 'Made from the pattern, its version, the accounts and the day',
    business_date                      DATE                  NOT NULL COMMENT 'The day of the last transfer, when the pattern is complete',
    pattern_type                       STRING                NOT NULL COMMENT 'CYCLE or SCATTER_GATHER',
    pattern_version                    STRING                NOT NULL COMMENT 'The version of its thresholds',
    account_key                        STRING                NOT NULL COMMENT 'The account the money started from',
    account_keys                       ARRAY<STRING>         NOT NULL COMMENT 'All the accounts, in the order of the money',
    first_day                          DATE                  NOT NULL COMMENT 'The day of the first transfer',
    amount_sent                        DECIMAL(18,4)         NOT NULL COMMENT 'What the starting account sent into the pattern',
    amount_arrived                     DECIMAL(18,4)         NOT NULL COMMENT 'What came out at the end',
    txn_ids                            ARRAY<STRING>         NOT NULL COMMENT 'The transactions of the pattern',
    is_shadow                          BOOLEAN               NOT NULL COMMENT 'Found by a version on trial',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_graph_pattern_hit PRIMARY KEY (hit_id)
)
USING DELTA
COMMENT 'UC4. A suspicious network: the accounts and transactions, as evidence for the investigator. GRAIN: one graph pattern on the day of its last transfer';

CREATE TABLE IF NOT EXISTS aml_amlgentex.gold.aml_case (
    case_id                            STRING                NOT NULL COMMENT 'UUID',
    opened_date                        DATE                  NOT NULL COMMENT 'The day the case was opened',
    account_keys                       ARRAY<STRING>         NOT NULL COMMENT 'The accounts in the network',
    n_alerts                           INT                   NOT NULL COMMENT 'Alerts merged in',
    rule_score                         DOUBLE                NOT NULL COMMENT 'Score from a weighted formula over the rules that fired',
    ml_score                           DOUBLE                COMMENT 'The probability that the case is real, scored by model M1',
    model_version                      STRING                COMMENT 'Model version resolved by the champion alias',
    priority_rank                      INT                   NOT NULL COMMENT 'Position in the investigation queue of that day',
    status                             STRING                NOT NULL COMMENT 'NEW, IN_REVIEW, CLOSED, STR_FILED',
    sla_due_date                       DATE                  COMMENT 'Handling deadline',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_aml_case PRIMARY KEY (case_id)
)
USING DELTA
PARTITIONED BY (opened_date)
COMMENT 'UC5, AMLGentex only. Groups several alerts from the same network. GRAIN: one investigation case';

CREATE TABLE IF NOT EXISTS aml_amlgentex.gold.case_alert (
    case_id                            STRING                NOT NULL COMMENT 'Case',
    alert_id                           STRING                NOT NULL COMMENT 'Alert',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_case_alert PRIMARY KEY (case_id, alert_id)
)
USING DELTA
COMMENT 'The link table between cases and alerts. GRAIN: one alert belonging to one case';

CREATE TABLE IF NOT EXISTS aml_amlgentex.gold.case_decision (
    case_id                            STRING                NOT NULL COMMENT 'Case',
    decision                           STRING                NOT NULL COMMENT 'STR_FILED or CLOSED_NO_ACTION',
    reason                             STRING                COMMENT 'The reason for the outcome',
    decided_at                         TIMESTAMP             NOT NULL COMMENT 'When the case was closed',
    decided_by                         STRING                COMMENT 'Who closed the case',
    decision_source                    STRING                NOT NULL COMMENT 'SIMULATOR or HUMAN',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_case_decision PRIMARY KEY (case_id)
)
USING DELTA
COMMENT 'UC5. The outcome and its reason; loaded back from Postgres into the lakehouse. GRAIN: one investigation outcome for one case';

CREATE TABLE IF NOT EXISTS aml_${src}.gold.rule_performance (
    rule_id                            STRING                NOT NULL COMMENT 'Rule',
    rule_version                       STRING                NOT NULL COMMENT 'Parameter version',
    period_start                       DATE                  NOT NULL COMMENT 'Start of the measured period',
    period_end                         DATE                  NOT NULL COMMENT 'End of the measured period',
    level                              STRING                NOT NULL COMMENT 'TXN or ACCOUNT',
    n_alerts                           BIGINT                NOT NULL COMMENT 'Alert count',
    tp                                 BIGINT                NOT NULL COMMENT 'Correctly fired',
    fp                                 BIGINT                NOT NULL COMMENT 'Wrongly fired',
    precision                          DOUBLE                NOT NULL COMMENT 'tp over (tp + fp)',
    unique_tp                          BIGINT                NOT NULL COMMENT 'True positives only this rule caught; a rule near 0 here is a candidate for retirement',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_rule_performance PRIMARY KEY (rule_id, rule_version, period_start, level)
)
USING DELTA
COMMENT 'UC6. The level column separates transaction-level from account-level measurement; without it the two numbers overwrite each other. GRAIN: one rule version in one period, at one level';

CREATE TABLE IF NOT EXISTS aml_${src}.gold.typology_coverage (
    period_start                       DATE                  NOT NULL COMMENT 'Start of the measured period',
    typology                           STRING                NOT NULL COMMENT 'Laundering typology',
    period_end                         DATE                  NOT NULL COMMENT 'End of the measured period',
    n_true                             BIGINT                NOT NULL COMMENT 'True cases in the period',
    n_detected                         BIGINT                NOT NULL COMMENT 'Cases detected',
    recall                             DOUBLE                NOT NULL COMMENT 'n_detected over n_true',
    detected_by                        ARRAY<STRING>         COMMENT 'The rules that caught this typology',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_typology_coverage PRIMARY KEY (period_start, typology)
)
USING DELTA
COMMENT 'UC6. Recall per laundering typology, and which rule caught each one. GRAIN: one typology in one period';

CREATE TABLE IF NOT EXISTS aml_${src}.gold.threshold_experiment (
    experiment_id                      STRING                NOT NULL COMMENT 'Experiment id',
    param_set_id                       STRING                NOT NULL COMMENT 'Id of the parameter set within the grid',
    rule_id                            STRING                NOT NULL COMMENT 'The rule under test',
    variant                            STRING                COMMENT 'Computation variant',
    params                             STRING                NOT NULL COMMENT 'The parameter set, as JSON',
    eval_start                         DATE                  NOT NULL COMMENT 'Start of validation',
    eval_end                           DATE                  NOT NULL COMMENT 'End of validation',
    alerts_per_day                     DOUBLE                NOT NULL COMMENT 'Alerts per day',
    tp                                 BIGINT                NOT NULL COMMENT 'Correctly fired',
    precision                          DOUBLE                NOT NULL COMMENT 'Precision',
    recall                             DOUBLE                NOT NULL COMMENT 'Coverage',
    unique_tp                          BIGINT                NOT NULL COMMENT 'True positives only this rule caught',
    mlflow_run_id                      STRING                COMMENT 'The matching MLflow run',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_threshold_experiment PRIMARY KEY (experiment_id, param_set_id)
)
USING DELTA
COMMENT 'UC6. Backtest results over a parameter grid; the evidence attached to any proposal for a new rule version. GRAIN: one parameter set inside one experiment';

CREATE TABLE IF NOT EXISTS aml_amlgentex.gold.fp_by_normal_pattern (
    period_start                       DATE                  NOT NULL COMMENT 'Start of the measured period',
    rule_id                            STRING                NOT NULL COMMENT 'Rule',
    normal_pattern_type                STRING                NOT NULL COMMENT 'Legitimate behaviour type, e.g. fan_out payroll',
    n_fp                               BIGINT                NOT NULL COMMENT 'False alert count',
    share_of_fp                        DOUBLE                NOT NULL COMMENT 'Share of the total false alerts of this rule',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_fp_by_normal_pattern PRIMARY KEY (period_start, rule_id, normal_pattern_type)
)
USING DELTA
COMMENT 'UC6, AMLGentex only. Which kind of legitimate behaviour the false alerts land on. GRAIN: one rule and one legitimate behaviour type in one period';

CREATE TABLE IF NOT EXISTS aml_${src}.gold.model_monitoring (
    model_name                         STRING                NOT NULL COMMENT 'Model name, e.g. aml_alert_rank',
    model_version                      STRING                NOT NULL COMMENT 'Version in the MLflow registry',
    business_date                      DATE                  NOT NULL COMMENT 'Scoring date',
    n_scored                           BIGINT                NOT NULL COMMENT 'Objects scored',
    psi_score                          DOUBLE                COMMENT 'PSI of the score distribution against training time',
    top_drift_features                 ARRAY<STRING>         COMMENT 'The features that drifted most',
    precision_at_k                     DOUBLE                COMMENT 'Backfilled once the labels arrive',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_model_monitoring PRIMARY KEY (model_name, model_version, business_date)
)
USING DELTA
PARTITIONED BY (business_date)
COMMENT 'UC6. PSI and real performance once the labels arrive. GRAIN: one model version on one day';

CREATE TABLE IF NOT EXISTS aml_${src}.ml.trainset_manifest (
    trainset_name                      STRING                NOT NULL COMMENT 'Dataset name',
    model_name                         STRING                NOT NULL COMMENT 'The model used',
    source_system                      STRING                NOT NULL COMMENT 'Data source',
    feature_set                        STRING                NOT NULL COMMENT 'full or common (the shared feature set for cross-domain work)',
    feature_versions                   STRING                NOT NULL COMMENT 'The version of each feature, as JSON',
    label_table                        STRING                NOT NULL COMMENT 'The label table that was used',
    train_start                        DATE                  NOT NULL COMMENT 'Start of the training period',
    train_end                          DATE                  NOT NULL COMMENT 'End of the training period',
    val_start                          DATE                  NOT NULL COMMENT 'Start of validation',
    val_end                            DATE                  NOT NULL COMMENT 'End of validation',
    test_start                         DATE                  NOT NULL COMMENT 'Start of test',
    test_end                           DATE                  NOT NULL COMMENT 'End of test',
    gap_days                           INT                   NOT NULL COMMENT 'Gap between the splits, so a laundering case is not cut in half',
    input_table_versions               STRING                NOT NULL COMMENT 'The Delta version of each input table, as JSON',
    created_at                         TIMESTAMP             NOT NULL COMMENT 'When the set was frozen',
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that wrote this row',
    loaded_at                          TIMESTAMP             NOT NULL COMMENT 'When the row was written',
    schema_version                     STRING                NOT NULL COMMENT 'Version of the table definition in code',
    CONSTRAINT pk_trainset_manifest PRIMARY KEY (trainset_name)
)
USING DELTA
COMMENT 'Records everything needed to rebuild the exact training set with Delta time travel. GRAIN: one training set that was used';

CREATE TABLE IF NOT EXISTS aml_shared.config.source_registry (
    source_system                      STRING                NOT NULL COMMENT 'AMLGENTEX or IBM',
    catalog_prefix                     STRING                NOT NULL COMMENT 'amlgentex or ibm',
    ts_granularity                     STRING                NOT NULL COMMENT 'DAY or MINUTE',
    has_balance                        BOOLEAN               NOT NULL COMMENT 'Whether the source has account balances',
    has_kyc                            BOOLEAN               NOT NULL COMMENT 'Whether the source has KYC data',
    label_semantics                    STRING                NOT NULL COMMENT 'IN_PATTERN or TRANSITIVE',
    base_currency                      STRING                NOT NULL COMMENT 'The base currency to convert into',
    enabled                            BOOLEAN               NOT NULL COMMENT 'Whether the source is currently active',
    CONSTRAINT pk_source_registry PRIMARY KEY (source_system)
)
USING DELTA
COMMENT 'Source declarations; the tbl() helper and the compatibility check both read this table. GRAIN: one data source';

CREATE TABLE IF NOT EXISTS aml_shared.config.rule_definition (
    rule_id                            STRING                NOT NULL COMMENT 'Rule id, e.g. R2',
    name                               STRING                NOT NULL COMMENT 'Rule name',
    target_typology                    STRING                COMMENT 'The typology it targets',
    variants                           ARRAY<STRING>         NOT NULL COMMENT 'The available variants, e.g. balance and flow',
    required_tables                    ARRAY<STRING>         NOT NULL COMMENT 'Tables the rule requires',
    required_columns                   ARRAY<STRING>         NOT NULL COMMENT 'Columns the rule requires',
    CONSTRAINT pk_rule_definition PRIMARY KEY (rule_id)
)
USING DELTA
COMMENT 'The rule definition and its data requirements; used to block enabling a rule on a source that lacks the data. GRAIN: one rule (the part that does not vary by source)';

CREATE TABLE IF NOT EXISTS aml_shared.config.rule_config (
    rule_id                            STRING                NOT NULL COMMENT 'Rule id',
    source_system                      STRING                NOT NULL COMMENT 'The source it applies to; the same rule has different thresholds on the two sources',
    version                            STRING                NOT NULL COMMENT 'Parameter version',
    variant                            STRING                NOT NULL COMMENT 'Computation variant',
    enabled                            BOOLEAN               NOT NULL COMMENT 'Whether the rule runs on this source',
    params                             STRING                NOT NULL COMMENT 'Parameters, as JSON',
    status                             STRING                NOT NULL COMMENT 'PROPOSED, SHADOW, ACTIVE, RETIRED',
    valid_from                         DATE                  NOT NULL COMMENT 'The date the version takes effect',
    valid_to                           DATE                  COMMENT 'The date it stops applying; NULL means still in force',
    approved_by                        STRING                COMMENT 'Approver',
    approved_at                        TIMESTAMP             COMMENT 'When it was approved',
    evidence_experiment_id             STRING                COMMENT 'The backtest experiment that is the evidence',
    reason                             STRING                COMMENT 'Why the threshold changed',
    CONSTRAINT pk_rule_config PRIMARY KEY (rule_id, source_system, version)
)
USING DELTA
COMMENT 'The hand-off point between UC6 and UC3. UC3 running for day D reads the version in force on day D. GRAIN: one parameter version of one rule, for one source';

CREATE TABLE IF NOT EXISTS aml_shared.config.feature_registry (
    feature_name                       STRING                NOT NULL COMMENT 'Feature name',
    version                            STRING                NOT NULL COMMENT 'Version',
    table_name                         STRING                NOT NULL COMMENT 'The table the feature lives in',
    entity                             STRING                NOT NULL COMMENT 'Entity, e.g. account_key',
    window_days                        INT                   COMMENT 'Window length in days',
    sources                            ARRAY<STRING>         NOT NULL COMMENT 'Which sources have this feature',
    description                        STRING                COMMENT 'Description',
    CONSTRAINT pk_feature_registry PRIMARY KEY (feature_name, version)
)
USING DELTA
COMMENT 'The feature catalogue. The sources column decides which features may be used in cross-domain evaluation. GRAIN: one feature at one version';

CREATE TABLE IF NOT EXISTS aml_shared.reference.fx_rate (
    currency                           STRING                NOT NULL COMMENT 'Currency',
    valid_from                         DATE                  NOT NULL COMMENT 'The date the version takes effect',
    base_currency                      STRING                NOT NULL COMMENT 'Base currency',
    rate                               DECIMAL(18,8)         NOT NULL COMMENT 'Exchange rate',
    CONSTRAINT pk_fx_rate PRIMARY KEY (currency, valid_from)
)
USING DELTA
COMMENT 'Self-declared exchange rates, used to convert IBM amounts into one base currency. GRAIN: one currency from one effective date';

CREATE TABLE IF NOT EXISTS aml_shared.reference.watchlist_entity (
    entity_id                          STRING                NOT NULL COMMENT 'Entity id',
    snapshot_date                      DATE                  NOT NULL COMMENT 'List version',
    entity_type                        STRING                NOT NULL COMMENT 'A person or an organisation',
    name                               STRING                NOT NULL COMMENT 'Original name',
    name_norm                          STRING                NOT NULL COMMENT 'The normalised name: diacritics stripped, lowercased, words sorted',
    aliases                            ARRAY<STRING>         COMMENT 'Alias',
    countries                          ARRAY<STRING>         COMMENT 'Related country',
    topics                             ARRAY<STRING>         COMMENT 'sanction, pep...',
    CONSTRAINT pk_watchlist_entity PRIMARY KEY (entity_id, snapshot_date)
)
USING DELTA
PARTITIONED BY (snapshot_date)
COMMENT 'Normalised sanctions and PEP list, stored per snapshot so you can tell which version produced a match. GRAIN: one normalised entity in one download';

CREATE TABLE IF NOT EXISTS aml_shared.reference.opensanctions_raw (
    entity_id                          STRING                NOT NULL COMMENT 'Entity id',
    snapshot_date                      DATE                  NOT NULL COMMENT 'Download date',
    payload                            STRING                NOT NULL COMMENT 'The original record, as JSON',
    CONSTRAINT pk_opensanctions_raw PRIMARY KEY (entity_id, snapshot_date)
)
USING DELTA
PARTITIONED BY (snapshot_date)
COMMENT 'The OpenSanctions bulk download, kept as-is. GRAIN: one entity in one download';

CREATE TABLE IF NOT EXISTS aml_analysis.evaluation.cross_domain_eval (
    model_name                         STRING                NOT NULL COMMENT 'M1, M2, M3 or M4',
    train_source                       STRING                NOT NULL COMMENT 'The source used for training',
    test_source                        STRING                NOT NULL COMMENT 'The source used for testing',
    feature_set                        STRING                NOT NULL COMMENT 'full or common',
    eval_start                         DATE                  NOT NULL COMMENT 'Start of the test period',
    eval_end                           DATE                  NOT NULL COMMENT 'End of the test period',
    pr_auc                             DOUBLE                NOT NULL COMMENT 'Area under the precision-recall curve',
    k                                  INT                   NOT NULL COMMENT 'Cases handled per day',
    precision_at_k                     DOUBLE                NOT NULL COMMENT 'Precision within the first k cases in the queue',
    mlflow_run_id                      STRING                NOT NULL COMMENT 'MLflow run',
    CONSTRAINT pk_cross_domain_eval PRIMARY KEY (model_name, train_source, test_source, feature_set)
)
USING DELTA
COMMENT 'The 2x2 matrix: M1 and M2 in-domain, M3 and M4 cross-domain. The only table where a single row needs both sources. GRAIN: one model evaluated on one pair of train and test sources';

CREATE TABLE IF NOT EXISTS aml_shared.config.ingest_watermark (
    source_object                      STRING                NOT NULL COMMENT 'The source, e.g. postgres:case_mgmt.aml_case',
    target_table                       STRING                NOT NULL COMMENT 'Target table, catalog.schema.table',
    watermark_column                   STRING                NOT NULL COMMENT 'The column used as the watermark, e.g. updated_at',
    watermark_value                    TIMESTAMP             NOT NULL COMMENT 'The largest value already loaded',
    last_run_id                        STRING                NOT NULL COMMENT 'The Airflow run that last advanced the watermark',
    rows_loaded                        BIGINT                COMMENT 'Rows loaded by that run',
    updated_at                         TIMESTAMP             NOT NULL COMMENT 'When the watermark was advanced',
    CONSTRAINT pk_ingest_watermark PRIMARY KEY (source_object, target_table)
)
USING DELTA
COMMENT 'High-water mark for incremental extracts; the Postgres case_mgmt to gold extract reads it and advances it only after the MERGE succeeds. GRAIN: one incremental extract (one source object into one target table)';

CREATE TABLE IF NOT EXISTS aml_analysis.dq.dq_result (
    table_name                         STRING                NOT NULL COMMENT 'Full name of the checked table, catalog.schema.table',
    business_date                      DATE                  NOT NULL COMMENT 'The business day that was checked',
    run_id                             STRING                NOT NULL COMMENT 'Id of the Airflow run that ran the check',
    rule_id                            STRING                NOT NULL COMMENT 'Id of the quality rule in the ODCS contract',
    source_system                      STRING                COMMENT 'AMLGENTEX or IBM; NULL for shared tables',
    contract_id                        STRING                NOT NULL COMMENT 'Id of the ODCS contract',
    contract_version                   STRING                NOT NULL COMMENT 'The contract version that was used',
    check_type                         STRING                NOT NULL COMMENT 'schema, completeness, uniqueness, validity, referential, reconciliation, volume, freshness or label_leak',
    engine                             STRING                NOT NULL COMMENT 'gx, or aml for a project-specific check',
    level                              STRING                NOT NULL COMMENT 'BLOCK or WARN',
    success                            BOOLEAN               NOT NULL COMMENT 'Whether the check passed',
    observed_value                     STRING                COMMENT 'What was measured, as text',
    expected                           STRING                COMMENT 'The expected value or range, as text',
    unexpected_count                   BIGINT                COMMENT 'Number of failing rows, when the check counts rows',
    published                          BOOLEAN               NOT NULL COMMENT 'Whether the partition was written after the gate',
    checked_at                         TIMESTAMP             NOT NULL COMMENT 'When the check ran',
    CONSTRAINT pk_dq_result PRIMARY KEY (table_name, business_date, run_id, rule_id)
)
USING DELTA
TBLPROPERTIES ('delta.autoOptimize.autoCompact' = 'true', 'delta.logRetentionDuration' = 'interval 7 days')
COMMENT 'Data quality results from the GX gate and the project-specific checks; feeds the quality dashboard and DataHub assertions. GRAIN: one check on one table in one run';

-- CHECK constraints: Databricks accepts them only via ALTER TABLE, not inside CREATE TABLE.
ALTER TABLE aml_amlgentex.bronze.customer_name_seed ADD CONSTRAINT ck_customer_name_seed_1 CHECK (perturbation_type IS NULL OR perturbation_type IN ('EXACT','TYPO','TOKEN_SWAP','INITIAL','TRANSLITERATION','ALIAS'));
ALTER TABLE aml_ibm.bronze.patterns ADD CONSTRAINT ck_patterns_1 CHECK (pattern_type IN ('BIPARTITE','CYCLE','FAN-IN','FAN-OUT','GATHER-SCATTER','SCATTER-GATHER','RANDOM','STACK'));
ALTER TABLE aml_ibm.bronze.entity_name_seed ADD CONSTRAINT ck_entity_name_seed_1 CHECK (perturbation_type IN ('EXACT','TYPO','TOKEN_SWAP','INITIAL','TRANSLITERATION','ALIAS'));
ALTER TABLE aml_${src}.silver.transaction ADD CONSTRAINT ck_transaction_1 CHECK (amount > 0);
ALTER TABLE aml_${src}.silver.transaction ADD CONSTRAINT ck_transaction_2 CHECK (amount_base > 0);
ALTER TABLE aml_${src}.silver.transaction ADD CONSTRAINT ck_transaction_3 CHECK (ts_granularity IN ('DAY','MINUTE'));
ALTER TABLE aml_${src}.silver.transaction ADD CONSTRAINT ck_transaction_4 CHECK (payment_type IN ('TRANSFER','CASH_IN','CASH_OUT','CARD','CHEQUE','ACH','WIRE','CRYPTO','REINVESTMENT','INCOME','SPENDING','OPENING_BALANCE','OTHER'));
ALTER TABLE aml_ibm.silver.account_ext ADD CONSTRAINT ck_account_ext_1 CHECK (entity_type IN ('CORPORATION','PARTNERSHIP','SOLE_PROPRIETORSHIP','INDIVIDUAL','DIRECT','COUNTRY','OTHER'));
ALTER TABLE aml_ibm.silver.bank ADD CONSTRAINT ck_bank_1 CHECK (bank_country_source IN ('EXPLICIT','INFERRED_US','NONE'));
ALTER TABLE aml_ibm.silver.bank ADD CONSTRAINT ck_bank_2 CHECK (bank_category IN ('BANK','CRYPTO_EXCHANGE'));
ALTER TABLE aml_labels.${src}.txn_label ADD CONSTRAINT ck_txn_label_1 CHECK (label_semantics IN ('IN_PATTERN','TRANSITIVE'));
ALTER TABLE aml_labels.${src}.screening_truth ADD CONSTRAINT ck_screening_truth_1 CHECK (perturbation_type IN ('EXACT','TYPO','TOKEN_SWAP','INITIAL','TRANSLITERATION','ALIAS'));
ALTER TABLE aml_${src}.features.account_counterparty_daily ADD CONSTRAINT ck_account_counterparty_daily_1 CHECK (direction IN ('IN','OUT'));
ALTER TABLE aml_amlgentex.gold.customer_risk_daily ADD CONSTRAINT ck_customer_risk_daily_1 CHECK (risk_tier IN ('LOW','MEDIUM','HIGH'));
ALTER TABLE aml_${src}.gold.screening_hit ADD CONSTRAINT ck_screening_hit_1 CHECK (status IN ('PENDING','CONFIRMED','DISMISSED'));
ALTER TABLE aml_${src}.gold.alert_raw ADD CONSTRAINT ck_alert_raw_1 CHECK (detector IN ('SCREENING','RULE','GRAPH','ML'));
ALTER TABLE aml_amlgentex.gold.aml_case ADD CONSTRAINT ck_aml_case_1 CHECK (status IN ('NEW','IN_REVIEW','CLOSED','STR_FILED'));
ALTER TABLE aml_amlgentex.gold.case_decision ADD CONSTRAINT ck_case_decision_1 CHECK (decision IN ('STR_FILED','CLOSED_NO_ACTION'));
ALTER TABLE aml_amlgentex.gold.case_decision ADD CONSTRAINT ck_case_decision_2 CHECK (decision_source IN ('SIMULATOR','HUMAN'));
ALTER TABLE aml_${src}.gold.rule_performance ADD CONSTRAINT ck_rule_performance_1 CHECK (level IN ('TXN','ACCOUNT'));
ALTER TABLE aml_shared.config.rule_config ADD CONSTRAINT ck_rule_config_1 CHECK (status IN ('PROPOSED','SHADOW','ACTIVE','RETIRED'));
ALTER TABLE aml_analysis.dq.dq_result ADD CONSTRAINT ck_dq_result_1 CHECK (level IN ('BLOCK','WARN'));
ALTER TABLE aml_analysis.dq.dq_result ADD CONSTRAINT ck_dq_result_2 CHECK (engine IN ('gx','aml'));

-- Foreign keys (informational). Run after every table exists.
ALTER TABLE aml_${src}.silver.transaction ADD CONSTRAINT fk_transaction_from_account_key FOREIGN KEY (from_account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_${src}.silver.transaction ADD CONSTRAINT fk_transaction_to_account_key FOREIGN KEY (to_account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_${src}.silver.account_edge_daily ADD CONSTRAINT fk_account_edge_daily_src_account_key FOREIGN KEY (src_account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_${src}.silver.account_edge_daily ADD CONSTRAINT fk_account_edge_daily_dst_account_key FOREIGN KEY (dst_account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_amlgentex.silver.transaction_ext ADD CONSTRAINT fk_transaction_ext_txn_id FOREIGN KEY (txn_id) REFERENCES aml_amlgentex.silver.transaction (txn_id);
ALTER TABLE aml_amlgentex.silver.account_ext ADD CONSTRAINT fk_account_ext_account_key FOREIGN KEY (account_key) REFERENCES aml_amlgentex.silver.account (account_key);
ALTER TABLE aml_ibm.silver.account_ext ADD CONSTRAINT fk_account_ext_account_key FOREIGN KEY (account_key) REFERENCES aml_ibm.silver.account (account_key);
ALTER TABLE aml_ibm.silver.transaction_ext ADD CONSTRAINT fk_transaction_ext_txn_id FOREIGN KEY (txn_id) REFERENCES aml_ibm.silver.transaction (txn_id);
ALTER TABLE aml_labels.${src}.laundering_pattern ADD CONSTRAINT fk_laundering_pattern_account_key FOREIGN KEY (account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_labels.${src}.txn_label ADD CONSTRAINT fk_txn_label_txn_id FOREIGN KEY (txn_id) REFERENCES aml_${src}.silver.transaction (txn_id);
ALTER TABLE aml_labels.amlgentex.normal_pattern ADD CONSTRAINT fk_normal_pattern_account_key FOREIGN KEY (account_key) REFERENCES aml_amlgentex.silver.account (account_key);
ALTER TABLE aml_labels.${src}.account_label_daily ADD CONSTRAINT fk_account_label_daily_account_key FOREIGN KEY (account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_labels.${src}.screening_truth ADD CONSTRAINT fk_screening_truth_account_key FOREIGN KEY (account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_${src}.features.account_daily_agg ADD CONSTRAINT fk_account_daily_agg_account_key FOREIGN KEY (account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_amlgentex.features.account_daily_agg_ext ADD CONSTRAINT fk_account_daily_agg_ext_account_key FOREIGN KEY (account_key, business_date) REFERENCES aml_amlgentex.features.account_daily_agg (account_key, business_date);
ALTER TABLE aml_${src}.features.account_counterparty_daily ADD CONSTRAINT fk_account_counterparty_daily_account_key FOREIGN KEY (account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_${src}.features.account_counterparty_daily ADD CONSTRAINT fk_account_counterparty_daily_cpty_account_key FOREIGN KEY (cpty_account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_${src}.features.account_counterparty ADD CONSTRAINT fk_account_counterparty_account_key FOREIGN KEY (account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_${src}.features.account_counterparty ADD CONSTRAINT fk_account_counterparty_cpty_account_key FOREIGN KEY (cpty_account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_${src}.features.account_txn_window_daily ADD CONSTRAINT fk_account_txn_window_daily_account_key FOREIGN KEY (account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_${src}.features.account_graph_daily ADD CONSTRAINT fk_account_graph_daily_account_key FOREIGN KEY (account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_amlgentex.features.account_profile_daily_ext ADD CONSTRAINT fk_account_profile_daily_ext_account_key FOREIGN KEY (account_key) REFERENCES aml_amlgentex.silver.account (account_key);
ALTER TABLE aml_${src}.features.alert_features ADD CONSTRAINT fk_alert_features_alert_id FOREIGN KEY (alert_id) REFERENCES aml_${src}.gold.alert_raw (alert_id);
ALTER TABLE aml_${src}.features.alert_features ADD CONSTRAINT fk_alert_features_account_key FOREIGN KEY (account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_${src}.features.alert_features ADD CONSTRAINT fk_alert_features_rule_id FOREIGN KEY (rule_id) REFERENCES aml_shared.config.rule_definition (rule_id);
ALTER TABLE aml_${src}.features.feature_stats_daily ADD CONSTRAINT fk_feature_stats_daily_feature_name FOREIGN KEY (feature_name, feature_version) REFERENCES aml_shared.config.feature_registry (feature_name, version);
ALTER TABLE aml_amlgentex.gold.customer_risk_daily ADD CONSTRAINT fk_customer_risk_daily_account_key FOREIGN KEY (account_key) REFERENCES aml_amlgentex.silver.account (account_key);
ALTER TABLE aml_${src}.gold.screening_hit ADD CONSTRAINT fk_screening_hit_account_key FOREIGN KEY (account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_${src}.gold.screening_hit ADD CONSTRAINT fk_screening_hit_entity_id FOREIGN KEY (entity_id, list_snapshot_date) REFERENCES aml_shared.reference.watchlist_entity (entity_id, snapshot_date);
ALTER TABLE aml_${src}.gold.alert_raw ADD CONSTRAINT fk_alert_raw_account_key FOREIGN KEY (account_key) REFERENCES aml_${src}.silver.account (account_key);
ALTER TABLE aml_${src}.gold.alert_raw ADD CONSTRAINT fk_alert_raw_rule_id FOREIGN KEY (rule_id) REFERENCES aml_shared.config.rule_definition (rule_id);
ALTER TABLE aml_amlgentex.gold.case_alert ADD CONSTRAINT fk_case_alert_case_id FOREIGN KEY (case_id) REFERENCES aml_amlgentex.gold.aml_case (case_id);
ALTER TABLE aml_amlgentex.gold.case_alert ADD CONSTRAINT fk_case_alert_alert_id FOREIGN KEY (alert_id) REFERENCES aml_amlgentex.gold.alert_raw (alert_id);
ALTER TABLE aml_amlgentex.gold.case_decision ADD CONSTRAINT fk_case_decision_case_id FOREIGN KEY (case_id) REFERENCES aml_amlgentex.gold.aml_case (case_id);
ALTER TABLE aml_${src}.gold.rule_performance ADD CONSTRAINT fk_rule_performance_rule_id FOREIGN KEY (rule_id) REFERENCES aml_shared.config.rule_definition (rule_id);
ALTER TABLE aml_${src}.gold.threshold_experiment ADD CONSTRAINT fk_threshold_experiment_rule_id FOREIGN KEY (rule_id) REFERENCES aml_shared.config.rule_definition (rule_id);
ALTER TABLE aml_amlgentex.gold.fp_by_normal_pattern ADD CONSTRAINT fk_fp_by_normal_pattern_rule_id FOREIGN KEY (rule_id) REFERENCES aml_shared.config.rule_definition (rule_id);
ALTER TABLE aml_shared.config.rule_config ADD CONSTRAINT fk_rule_config_rule_id FOREIGN KEY (rule_id) REFERENCES aml_shared.config.rule_definition (rule_id);
ALTER TABLE aml_shared.config.rule_config ADD CONSTRAINT fk_rule_config_source_system FOREIGN KEY (source_system) REFERENCES aml_shared.config.source_registry (source_system);
