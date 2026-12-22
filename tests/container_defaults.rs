use std::fs;

#[test]
fn container_defaults_use_the_direct_asset_engine() {
    let dockerfile = fs::read_to_string("Dockerfile").expect("Dockerfile should be readable");
    let config = fs::read_to_string("haruki-asset-configs.example.yaml")
        .expect("example config should be readable");

    assert!(dockerfile.contains("MALLOC_ARENA_MAX=32 "));
    assert!(config.contains("read_batch_size: 64 # direct unity-rs object-read chunk size"));
}
