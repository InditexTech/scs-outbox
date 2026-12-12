CREATE TABLE IF NOT EXISTS
    SCS_OUTBOX
    (
    ID varchar(36) not null,
    BINDING_NAME varchar(256) not null,
    CAPTURED_AT timestamp not null,
    DESTINATION varchar(256) not null,
    HEADERS text not null,
    PAYLOAD blob not null,
    COMPACTION_KEY varchar(500),
    COMPACTION_SEQ bigint not null AUTO_INCREMENT,
    constraint PK_OUTBOX primary key (ID),
    UNIQUE KEY scs_outbox_seq_idx (COMPACTION_SEQ),
    KEY scs_outbox_compaction_idx (DESTINATION, COMPACTION_KEY, COMPACTION_SEQ DESC)
);

CREATE TABLE IF NOT EXISTS
    SCS_OUTBOX_LEGACY
    (
    ID varchar(36) not null,
    BINDING_NAME varchar(256) not null,
    CAPTURED_AT timestamp not null,
    DESTINATION varchar(256) not null,
    HEADERS text not null,
    PAYLOAD blob not null,
    constraint PK_OUTBOX_LEGACY primary key (ID)
);
