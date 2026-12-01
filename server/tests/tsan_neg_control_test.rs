use std::sync::{Arc, Barrier};

static mut UNSYNCHRONIZED_COUNTER: u64 = 0;

#[test]
fn intentional_unsynchronized_static_mut_data_race() {
    let barrier = Arc::new(Barrier::new(2));
    let b2 = Arc::clone(&barrier);
    let t = std::thread::spawn(move || {
        b2.wait();
        for i in 0..1000u64 {
            unsafe {
                UNSYNCHRONIZED_COUNTER = UNSYNCHRONIZED_COUNTER.wrapping_add(i + 1);
            }
        }
    });
    barrier.wait();
    for i in 0..1000u64 {
        unsafe {
            UNSYNCHRONIZED_COUNTER = UNSYNCHRONIZED_COUNTER.wrapping_add(i + 2);
        }
    }
    t.join().unwrap();
}