//! What `Ring.kt` calls, in a crate of its own: exported functions and the hand-over of the
//! Java machine count as unsafe code. It runs in the process `:watch`, without window, account
//! or key.
#![cfg(target_os = "android")]

use std::path::PathBuf;
use std::sync::{Once, OnceLock};
use std::time::Duration;

use jni::JNIEnv;
use jni::objects::{JClass, JObject, JString};
use jni::sys::{jboolean, jint};
use tokio::sync::Notify;

static READY: Once = Once::new();

fn stopped() -> &'static Notify {
    static STOPPED: OnceLock<Notify> = OnceLock::new();
    STOPPED.get_or_init(Notify::new)
}

/// The search for name servers asks Android and needs its context.
fn prepare(env: &JNIEnv, context: &JObject) {
    READY.call_once(|| {
        if let (Ok(vm), Ok(kept)) = (env.get_java_vm(), env.new_global_ref(context)) {
            let (vm, object) = (vm.get_java_vm_pointer(), kept.as_obj().as_raw());
            // The reference must live as long as the process.
            std::mem::forget(kept);
            // SAFETY: both pointers come from the running machine and stay valid; nothing else
            // in this process sets them, and `Once` lets this happen a single time.
            unsafe { ndk_context::initialize_android_context(vm.cast(), object.cast()) };
        }
    });
}

/// `Ring.check`: waits up to `seconds`; true when something new came.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_flink_app_Ring_check(
    mut env: JNIEnv,
    _: JClass,
    context: JObject,
    data: JString,
    seconds: jint,
) -> jboolean {
    prepare(&env, &context);
    let Ok(data) = env.get_string(&data).map(String::from) else {
        return 0;
    };
    let time = Duration::from_secs(seconds.unsigned_abs().into());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    let Ok(runtime) = runtime else { return 0 };
    let rung = runtime.block_on(async {
        tokio::select! {
            rung = flink_desktop::check_for_messages(PathBuf::from(data), time) => rung,
            () = stopped().notified() => false,
        }
    });
    // Connections still say goodbye.
    runtime.shutdown_timeout(Duration::from_secs(1));
    rung.into()
}

/// `Ring.stop`: ends a running `check`.
#[unsafe(no_mangle)]
pub extern "system" fn Java_org_flink_app_Ring_stop(_: JNIEnv, _: JClass) {
    stopped().notify_waiters();
}

/// Keeps the functions above in the library.
pub fn link() {}
