use duckdb_neo::{
    DuckDBType, Result,
    extension::Extension,
    scalar::MicroScalar,
    signature::{FunctionDocumentationBuilder, SignatureBuilder},
    vector::Vector,
};

pub(super) fn register(extension: &Extension) -> Result<()> {
    MicroScalar::with_signature(
        "milvus_backup_version",
        SignatureBuilder::new()
            .return_type(String::logical_type(extension)?)
            .documentation(
                FunctionDocumentationBuilder::new()
                    .add_category("milvus")
                    .add_example("version", "SELECT milvus_backup_version()")
                    .description("Return the milvus_backup extension version."),
            ),
        |_context, _input, mut output: Vector<'_, String>| {
            let mut writer = output.writer()?;
            for row in 0..writer.len() {
                writer.set(row, concat!("milvus_backup ", env!("CARGO_PKG_VERSION")))?;
            }
            Ok(())
        },
    )
    .register(extension)
}
