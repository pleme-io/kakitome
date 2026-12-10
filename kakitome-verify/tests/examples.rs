use std::path::PathBuf;

use kakitome_load::config::LoadConfig;
use kakitome_receive::config::ReceiveConfig;
use kakitome_verify::config::VerifyConfig;

fn example(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../examples").join(name)
}

#[test]
fn every_example_config_parses_and_validates() {
    for name in ["load.yaml", "load-http.yaml", "load-stdout.yaml", "load-shape.yaml", "load-backfill.yaml"] {
        kakitome::config::load::<LoadConfig>(&example(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
    }
    kakitome::config::load::<ReceiveConfig>(&example("receive.yaml")).unwrap();
    let v: VerifyConfig = kakitome::config::load(&example("verify.yaml")).unwrap();
    assert_eq!(v.sinks.len(), 5);
}
