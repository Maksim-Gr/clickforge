use crate::schema::{
    Column, ColumnType, EngineConfig, InferredSchema, Migration, TableEngine, quote_ident,
    quote_qualified, quote_string_literal,
};

/// The Kafka pipeline migration for `schema`'s table.
pub fn kafka_pipeline(schema: &InferredSchema, cluster: String, kafka: String) -> Migration {
    let generator = Generator::new(schema, cluster, kafka);
    Migration {
        name: schema.table_name.clone(),
        up: generator.generate_up(),
        down: generator.generate_down(),
    }
}

/// The Kafka pipeline's `raw` → `datalake` materialized view for `schema`'s table.
pub fn kafka_raw_mv(schema: &InferredSchema, cluster: String, kafka: String) -> String {
    Generator::new(schema, cluster, kafka).raw_mv()
}

/// A single CREATE TABLE / DROP TABLE migration for `schema`'s table.
pub fn table_migration(
    schema: &InferredSchema,
    config: EngineConfig,
    cluster: Option<String>,
) -> Migration {
    let generator = TableGenerator::new(schema, config, cluster);
    Migration {
        name: schema.table_name.clone(),
        up: generator.generate_up(),
        down: generator.generate_down(),
    }
}

struct Generator<'a> {
    schema: &'a InferredSchema,
    cluster: String,
    kafka: String,
}

impl<'a> Generator<'a> {
    fn new(schema: &'a InferredSchema, cluster: String, kafka: String) -> Self {
        Generator {
            schema,
            cluster,
            kafka,
        }
    }

    fn generate_up(&self) -> String {
        [
            self.streams_table(),
            self.raw_table(),
            self.datalake_table(),
            self.raw_mv(),
            self.streams_mv(),
        ]
        .join("\n\n")
    }

    fn generate_down(&self) -> String {
        let t = &self.schema.table_name;
        let c = &self.cluster;
        let streams_t = quote_qualified("streams", t);
        let streams_mv_name = quote_qualified("streams", &format!("{t}_mv"));
        let raw_t = quote_qualified("raw", t);
        let raw_mv_name = quote_qualified("raw", &format!("{t}_mv"));
        let datalake_t = quote_qualified("datalake", t);
        format!(
            "DROP TABLE IF EXISTS {streams_t} ON CLUSTER {c} SYNC;\n\
             DROP VIEW IF EXISTS {streams_mv_name} ON CLUSTER {c} SYNC;\n\
             DROP TABLE IF EXISTS {raw_t} ON CLUSTER {c} SYNC;\n\
             DROP VIEW IF EXISTS {raw_mv_name} ON CLUSTER {c} SYNC;\n\
             DROP TABLE IF EXISTS {datalake_t} ON CLUSTER {c} SYNC;"
        )
    }

    fn streams_table(&self) -> String {
        let t = &self.schema.table_name;
        let c = &self.cluster;
        let k = &self.kafka;
        let qt = quote_qualified("streams", t);
        let topic = quote_string_literal(t);
        format!(
            "CREATE TABLE IF NOT EXISTS {qt} ON CLUSTER {c}\n\
             (\n\
             \t`message` String\n\
             )\n\
             \tENGINE = Kafka({k}) SETTINGS kafka_topic_list =\n\
             \t'private.{{environment}}.{topic}.v1', kafka_group_name =\n\
             \t'clickhouse-{{environment}}xdcl-{topic}-shard-1', kafka_format = 'RawBLOB';"
        )
    }

    fn raw_table(&self) -> String {
        let t = &self.schema.table_name;
        let c = &self.cluster;
        let qt = quote_qualified("raw", t);
        format!(
            "CREATE TABLE IF NOT EXISTS {qt} ON CLUSTER {c}\n\
             (\n\
             \t`message`       String,\n\
             \t`_key`          String,\n\
             \t`_offset`       UInt64,\n\
             \t`_partition`    UInt64,\n\
             \t`_timestamp_ms` DateTime64(3),\n\
             \t`_topic`        LowCardinality(String),\n\
             \t`_row_created`  DateTime DEFAULT nowInBlock()\n\
             )\n\
             \tENGINE = ReplicatedMergeTree('/clickhouse/{{cluster}}/tables/{{database}}/{{table}}/{{shard}}', '{{replica}}')\n\
             \tPARTITION BY toYYYYMM(_row_created)\n\
             \tORDER BY _row_created\n\
             \tSETTINGS index_granularity = 8192;"
        )
    }

    fn datalake_table(&self) -> String {
        let t = &self.schema.table_name;
        let c = &self.cluster;
        let qt = quote_qualified("datalake", t);
        let cols: String = self
            .schema
            .columns
            .iter()
            .map(|col| format!("\t{} {},\n", quote_ident(&col.name), col.ch_type_str()))
            .collect();
        format!(
            "CREATE TABLE IF NOT EXISTS {qt} ON CLUSTER {c}\n\
             (\n\
             {cols}\
             \t`_timestamp_ms` DateTime64(3),\n\
             \t`_topic`        LowCardinality(String),\n\
             \t`_row_created`  DateTime DEFAULT nowInBlock()\n\
             )\n\
             \tENGINE = ReplicatedMergeTree('/clickhouse/{{cluster}}/tables/{{database}}/{{table}}/{{shard}}', '{{replica}}')\n\
             \tPARTITION BY toYYYYMM(_timestamp_ms)\n\
             \tORDER BY _timestamp_ms\n\
             \tSETTINGS index_granularity = 8192;"
        )
    }

    fn raw_mv(&self) -> String {
        let t = &self.schema.table_name;
        let c = &self.cluster;
        let mv_name = quote_qualified("raw", &format!("{t}_mv"));
        let datalake_t = quote_qualified("datalake", t);
        let raw_t = quote_qualified("raw", t);
        let extracts: String = self
            .schema
            .columns
            .iter()
            .map(|col| format!("\t\t{} AS {},\n", json_extract(col), quote_ident(&col.name)))
            .collect();
        format!(
            "CREATE MATERIALIZED VIEW IF NOT EXISTS {mv_name}\n\
             \tON CLUSTER {c} TO {datalake_t} AS\n\
             SELECT * FROM (\n\
             \tSELECT\n\
             {extracts}\
             \t\t`_timestamp_ms`,\n\
             \t\t`_topic`,\n\
             \t\t`_row_created`\n\
             \tFROM {raw_t} AS source\n\
             ) SETTINGS cast_keep_nullable = 1;"
        )
    }

    fn streams_mv(&self) -> String {
        let t = &self.schema.table_name;
        let c = &self.cluster;
        let mv_name = quote_qualified("streams", &format!("{t}_mv"));
        let raw_t = quote_qualified("raw", t);
        let streams_t = quote_qualified("streams", t);
        format!(
            "CREATE MATERIALIZED VIEW IF NOT EXISTS {mv_name}\n\
             \tON CLUSTER {c}\n\
             \tTO {raw_t} (\n\
             \t\t`message`        String,\n\
             \t\t`_key`           String,\n\
             \t\t`_offset`        UInt64,\n\
             \t\t`_partition`     UInt64,\n\
             \t\t`_timestamp_ms`  DateTime64(3),\n\
             \t\t`_topic`         LowCardinality(String),\n\
             \t\t`_row_created`   DateTime\n\
             \t) AS\n\
             SELECT\n\
             \tmessage,\n\
             \t_key,\n\
             \t_offset,\n\
             \t_partition,\n\
             \tassumeNotNull(_timestamp_ms) AS _timestamp_ms,\n\
             \t_topic,\n\
             \tnowInBlock() AS _row_created\n\
             FROM {streams_t};"
        )
    }
}

// JSONExtract's default datetime reader does not accept ISO timestamps. Extract
// them as strings, including inside collections, then parse explicitly.
fn json_string_type(ch_type: &ColumnType) -> ColumnType {
    match ch_type {
        ColumnType::DateTime64 => ColumnType::String,
        ColumnType::Array(inner) => ColumnType::Array(Box::new(json_string_type(inner))),
        ColumnType::Map(key, value) => {
            ColumnType::Map(key.clone(), Box::new(json_string_type(value)))
        }
        other => other.clone(),
    }
}

fn parse_json_timestamps(
    ch_type: &ColumnType,
    nullable: bool,
    value: String,
    depth: usize,
) -> String {
    match ch_type {
        ColumnType::DateTime64 => {
            let suffix = if nullable { "OrNull" } else { "" };
            format!("parseDateTime64BestEffort{suffix}({value}, 3)")
        }
        ColumnType::Array(inner) => {
            let item = format!("value_{depth}");
            let parsed = parse_json_timestamps(inner, false, item.clone(), depth + 1);
            format!("arrayMap({item} -> {parsed}, {value})")
        }
        ColumnType::Map(_, inner) => {
            let item = format!("value_{depth}");
            let key = format!("key_{depth}");
            let parsed = parse_json_timestamps(inner, false, item.clone(), depth + 1);
            format!("mapApply(({key}, {item}) -> ({key}, {parsed}), {value})")
        }
        _ => value,
    }
}

fn json_extract(col: &Column) -> String {
    let string_type = json_string_type(&col.ch_type);
    let expression = format!(
        "JSONExtract(source.message, '{}', '{}')",
        quote_string_literal(&col.name),
        string_type.as_ch_str_with(col.nullable, col.low_cardinality),
    );
    if string_type == col.ch_type {
        expression
    } else {
        parse_json_timestamps(&col.ch_type, col.nullable, expression, 0)
    }
}

struct TableGenerator<'a> {
    schema: &'a InferredSchema,
    config: EngineConfig,
    cluster: Option<String>,
}

impl<'a> TableGenerator<'a> {
    fn new(schema: &'a InferredSchema, config: EngineConfig, cluster: Option<String>) -> Self {
        TableGenerator {
            schema,
            config,
            cluster,
        }
    }

    fn generate_up(&self) -> String {
        let t = &self.schema.table_name;
        let qt = quote_ident(t);

        let cluster_clause = self
            .cluster
            .as_ref()
            .map(|c| format!(" ON CLUSTER {c}"))
            .unwrap_or_default();

        let cols: String = self
            .schema
            .columns
            .iter()
            .map(|col| format!("\t{} {},\n", quote_ident(&col.name), col.ch_type_str()))
            .collect();
        // strip trailing comma+newline from last column
        let cols = cols.trim_end_matches(",\n").to_string() + "\n";

        let engine_str = self.engine_str();

        let order_str = if self.config.order_by.is_empty() {
            "tuple()".to_string()
        } else {
            let quoted: Vec<String> = self
                .config
                .order_by
                .iter()
                .map(|c| quote_ident(c))
                .collect();
            format!("({})", quoted.join(", "))
        };

        // Add PARTITION BY only when the first ORDER BY field is an actual DateTime
        // column. `toYYYYMM` requires a date/datetime argument, so partitioning by a
        // field that merely looks like a timestamp by name (but inferred as String)
        // would produce SQL that ClickHouse rejects.
        let partition_clause = self
            .config
            .order_by
            .first()
            .filter(|first| {
                self.schema
                    .columns
                    .iter()
                    .any(|c| &c.name == *first && c.ch_type == ColumnType::DateTime64)
            })
            .map(|first| format!("\tPARTITION BY toYYYYMM({})\n", quote_ident(first)))
            .unwrap_or_default();

        format!(
            "CREATE TABLE IF NOT EXISTS {qt}{cluster_clause}\n\
             (\n\
             {cols}\
             )\n\
             \tENGINE = {engine_str}\n\
             {partition_clause}\
             \tORDER BY {order_str}\n\
             \tSETTINGS index_granularity = 8192;"
        )
    }

    fn generate_down(&self) -> String {
        let t = &self.schema.table_name;
        let qt = quote_ident(t);
        match &self.cluster {
            Some(c) => format!("DROP TABLE IF EXISTS {qt} ON CLUSTER {c} SYNC;"),
            None => format!("DROP TABLE IF EXISTS {qt};"),
        }
    }

    fn engine_str(&self) -> String {
        match &self.config.engine {
            TableEngine::MergeTree => "MergeTree()".to_string(),
            TableEngine::ReplicatedMergeTree => "ReplicatedMergeTree('/clickhouse/{cluster}/tables/{database}/{table}/{shard}', '{replica}')".to_string(),
            TableEngine::ReplacingMergeTree => "ReplacingMergeTree()".to_string(),
            TableEngine::SummingMergeTree => {
                if self.config.sum_columns.is_empty() {
                    "SummingMergeTree()".to_string()
                } else {
                    let quoted: Vec<String> = self
                        .config
                        .sum_columns
                        .iter()
                        .map(|c| quote_ident(c))
                        .collect();
                    format!("SummingMergeTree({})", quoted.join(", "))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Column;

    fn schema_with(columns: Vec<Column>) -> InferredSchema {
        InferredSchema {
            table_name: "t".to_string(),
            columns,
            record_count: 1,
        }
    }

    fn col(name: &str, ch_type: ColumnType) -> Column {
        Column {
            name: name.to_string(),
            ch_type,
            nullable: false,
            low_cardinality: false,
            type_observed: true,
        }
    }

    #[test]
    fn kafka_mv_parses_required_iso_timestamps() {
        let schema =
            crate::inference::infer_schema(r#"{"time":"2024-03-01T12:34:56.123Z"}"#, "t").unwrap();
        let sql = kafka_raw_mv(&schema, "c".into(), "k".into());
        assert!(sql.contains(
            "parseDateTime64BestEffort(JSONExtract(source.message, 'time', 'String'), 3) AS `time`"
        ));
    }

    #[test]
    fn kafka_mv_parses_nullable_iso_timestamps() {
        let schema = crate::inference::infer_schema(
            r#"[{"time":"2024-03-01T12:34:56Z"},{"time":null},{}]"#,
            "t",
        )
        .unwrap();
        let sql = kafka_raw_mv(&schema, "c".into(), "k".into());
        assert!(sql.contains("parseDateTime64BestEffortOrNull(JSONExtract(source.message, 'time', 'Nullable(String)'), 3) AS `time`"));
    }

    #[test]
    fn kafka_mv_qualifies_message_to_avoid_alias_shadowing() {
        let schema = crate::inference::infer_schema(
            r#"{"message":"hello","other":42,"source":"value"}"#,
            "t",
        )
        .unwrap();
        let sql = kafka_raw_mv(&schema, "c".into(), "k".into());
        assert!(sql.contains("JSONExtract(source.message, 'other', 'Int64') AS `other`"));
        assert!(sql.contains("JSONExtract(source.message, 'message', 'String') AS `message`"));
        assert!(sql.contains("FROM `raw`.`t` AS source"));
    }

    #[test]
    fn kafka_mv_parses_timestamps_in_collections() {
        let schema = crate::inference::infer_schema(
            r#"{"times":[["2024-03-01T12:34:56Z"]],"by_name":{"start":"2024-03-01T12:34:56Z"}}"#,
            "t",
        )
        .unwrap();
        let sql = kafka_raw_mv(&schema, "c".into(), "k".into());
        assert!(sql.contains("arrayMap(value_0 -> arrayMap(value_1 -> parseDateTime64BestEffort(value_1, 3), value_0), JSONExtract(source.message, 'times', 'Array(Array(String))'))"));
        assert!(sql.contains("mapApply((key_0, value_0) -> (key_0, parseDateTime64BestEffort(value_0, 3)), JSONExtract(source.message, 'by_name', 'Map(String, String)'))"));
    }

    #[test]
    fn partition_by_emitted_for_datetime_order_key() {
        let schema = schema_with(vec![col("event_time", ColumnType::DateTime64)]);
        let config = EngineConfig {
            engine: TableEngine::MergeTree,
            order_by: vec!["event_time".to_string()],
            sum_columns: vec![],
        };
        let sql = table_migration(&schema, config, None).up;
        assert!(sql.contains("PARTITION BY toYYYYMM(`event_time`)"));
    }

    #[test]
    fn no_partition_by_for_string_named_like_timestamp() {
        // `event_date` is a String (date-only strings stay String); toYYYYMM would be invalid.
        let schema = schema_with(vec![col("event_date", ColumnType::String)]);
        let config = EngineConfig {
            engine: TableEngine::MergeTree,
            order_by: vec!["event_date".to_string()],
            sum_columns: vec![],
        };
        let sql = table_migration(&schema, config, None).up;
        assert!(!sql.contains("PARTITION BY"));
    }

    #[test]
    fn column_name_with_backtick_is_escaped_in_table_ddl() {
        let schema = schema_with(vec![col("a`b", ColumnType::String)]);
        let config = EngineConfig {
            engine: TableEngine::MergeTree,
            order_by: vec![],
            sum_columns: vec![],
        };
        let sql = table_migration(&schema, config, None).up;
        assert!(sql.contains("`a``b` String"));
    }

    #[test]
    fn engine_str_replicated_merge_tree() {
        let schema = schema_with(vec![col("a", ColumnType::String)]);
        let config = EngineConfig {
            engine: TableEngine::ReplicatedMergeTree,
            order_by: vec![],
            sum_columns: vec![],
        };
        let sql = table_migration(&schema, config, None).up;
        assert!(sql.contains(
            "ENGINE = ReplicatedMergeTree('/clickhouse/{cluster}/tables/{database}/{table}/{shard}', '{replica}')"
        ));
    }

    #[test]
    fn replication_macros_are_independent_of_table_name() {
        for name in ["events", "renamed_events", "a`b'c"] {
            let mut schema = schema_with(vec![col("a", ColumnType::String)]);
            schema.table_name = name.to_string();
            let pipeline = kafka_pipeline(&schema, "ck".into(), "kafka".into());
            let table = table_migration(
                &schema,
                EngineConfig {
                    engine: TableEngine::ReplicatedMergeTree,
                    order_by: vec![],
                    sum_columns: vec![],
                },
                Some("ck".into()),
            );
            let engine = "ENGINE = ReplicatedMergeTree('/clickhouse/{cluster}/tables/{database}/{table}/{shard}', '{replica}')";
            assert_eq!(pipeline.up.matches(engine).count(), 2);
            assert_eq!(table.up.matches(engine).count(), 1);
            for database in ["raw", "datalake"] {
                let qualified = quote_qualified(database, name);
                assert!(pipeline.up.contains(&format!(
                    "CREATE TABLE IF NOT EXISTS {qualified} ON CLUSTER ck"
                )));
                assert!(pipeline.down.contains(&format!(
                    "DROP TABLE IF EXISTS {qualified} ON CLUSTER ck SYNC;"
                )));
            }
            let quoted = quote_ident(name);
            assert!(table.up.contains(&format!(
                "CREATE TABLE IF NOT EXISTS {quoted} ON CLUSTER ck"
            )));
            assert_eq!(
                table.down,
                format!("DROP TABLE IF EXISTS {quoted} ON CLUSTER ck SYNC;")
            );
        }
    }

    #[test]
    fn engine_str_replacing_merge_tree() {
        let schema = schema_with(vec![col("a", ColumnType::String)]);
        let config = EngineConfig {
            engine: TableEngine::ReplacingMergeTree,
            order_by: vec![],
            sum_columns: vec![],
        };
        let sql = table_migration(&schema, config, None).up;
        assert!(sql.contains("ENGINE = ReplacingMergeTree()"));
    }

    #[test]
    fn engine_str_summing_merge_tree_with_sum_columns() {
        let schema = schema_with(vec![col("amount", ColumnType::Int64)]);
        let config = EngineConfig {
            engine: TableEngine::SummingMergeTree,
            order_by: vec![],
            sum_columns: vec!["amount".to_string()],
        };
        let sql = table_migration(&schema, config, None).up;
        assert!(sql.contains("ENGINE = SummingMergeTree(`amount`)"));
    }

    #[test]
    fn generate_down_with_cluster() {
        let schema = schema_with(vec![col("a", ColumnType::String)]);
        let config = EngineConfig {
            engine: TableEngine::MergeTree,
            order_by: vec![],
            sum_columns: vec![],
        };
        let sql = table_migration(&schema, config, Some("ck".to_string())).down;
        assert_eq!(sql, "DROP TABLE IF EXISTS `t` ON CLUSTER ck SYNC;");
    }

    #[test]
    fn generate_down_without_cluster() {
        let schema = schema_with(vec![col("a", ColumnType::String)]);
        let config = EngineConfig {
            engine: TableEngine::MergeTree,
            order_by: vec![],
            sum_columns: vec![],
        };
        let sql = table_migration(&schema, config, None).down;
        assert_eq!(sql, "DROP TABLE IF EXISTS `t`;");
    }

    #[test]
    fn generate_up_with_cluster_adds_on_cluster_clause() {
        let schema = schema_with(vec![col("a", ColumnType::String)]);
        let config = EngineConfig {
            engine: TableEngine::MergeTree,
            order_by: vec![],
            sum_columns: vec![],
        };
        let sql = table_migration(&schema, config, Some("ck".to_string())).up;
        assert!(sql.contains("`t` ON CLUSTER ck"));
    }

    #[test]
    fn column_name_with_quote_is_escaped_in_kafka_pipeline() {
        let schema = schema_with(vec![col("it's", ColumnType::String)]);
        let sql = kafka_pipeline(&schema, "cluster".to_string(), "kafka".to_string()).up;
        // identifier position: backtick-quoted, unescaped since no backtick in name
        assert!(sql.contains("`it's`"));
        // JSONExtract path argument: single-quote doubled inside the string literal
        assert!(sql.contains("JSONExtract(source.message, 'it''s', 'String') AS `it's`"));
    }

    #[test]
    fn migrations_are_named_after_the_table() {
        let schema = schema_with(vec![col("a", ColumnType::String)]);
        let config = EngineConfig {
            engine: TableEngine::MergeTree,
            order_by: vec![],
            sum_columns: vec![],
        };
        assert_eq!(table_migration(&schema, config, None).name, "t");
        assert_eq!(
            kafka_pipeline(&schema, "c".to_string(), "k".to_string()).name,
            "t"
        );
    }
}
