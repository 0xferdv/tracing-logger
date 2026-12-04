use std::fs;

use tracing_logger::{Compression, FileSink, FileSinkOptions, Rotation, SizeRotation};

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let dir = std::env::temp_dir().join(format!("tracing-native-example-{}", std::process::id()));
    fs::create_dir_all(&dir)?;

    let sink = FileSink::new(
        dir.join("app.log"),
        FileSinkOptions {
            rotation: Some(Rotation::Size(SizeRotation {
                max_bytes: 4096,
                keep: 4,
            })),
            compression: Some(Compression::Gzip),
            flush_each: false,
            line_break: Some("\n".to_string()),
            ..Default::default()
        },
    )?;

    for index in 0..500 {
        sink.write(&format!("line {index:04} {}", "x".repeat(40)))?;
    }
    sink.flush()?;
    println!(
        "path={} rollovers={} size={} warnings={:?}",
        sink.path().display(),
        sink.rollover_count(),
        sink.current_size(),
        sink.take_warnings()
    );
    sink.close();
    Ok(())
}
