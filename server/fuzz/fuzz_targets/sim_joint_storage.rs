#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(err) = s3_server::sim_joint::run_joint_fuzz_input_routed(data, None) {
        panic!("sim_joint_storage invariant failure: {}", err);
    }
});
