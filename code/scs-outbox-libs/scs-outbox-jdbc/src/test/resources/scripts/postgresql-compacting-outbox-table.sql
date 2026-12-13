CREATE TABLE IF NOT EXISTS
    SCS_OUTBOX
    (
    ID varchar(36) not null,
    BINDING_NAME varchar(256) not null,
    CAPTURED_AT timestamp not null,
    DESTINATION varchar(256) not null,
    HEADERS text not null,
    PAYLOAD bytea not null,
    COMPACTION_KEY varchar(512),
    COMPACTION_SEQ bigint GENERATED ALWAYS AS IDENTITY,
    constraint PK_OUTBOX primary key (ID)
);

CREATE INDEX IF NOT EXISTS scs_outbox_compaction_idx
    ON SCS_OUTBOX (DESTINATION, COMPACTION_KEY, COMPACTION_SEQ DESC)
    WHERE COMPACTION_KEY IS NOT NULL;

CREATE TABLE IF NOT EXISTS
    SCS_OUTBOX_LEGACY
    (
    ID varchar(36) not null,
    BINDING_NAME varchar(256) not null,
    CAPTURED_AT timestamp not null,
    DESTINATION varchar(256) not null,
    HEADERS text not null,
    PAYLOAD bytea not null,
    constraint PK_OUTBOX_LEGACY primary key (ID)
);
